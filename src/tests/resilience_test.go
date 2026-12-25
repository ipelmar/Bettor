package tests

import (
	"bettor/src/internal/chain"
	"bettor/src/internal/node"

	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	mocknet "github.com/libp2p/go-libp2p/p2p/net/mock"
)

type headerPollResult struct {
	anchors []chain.WorkAnchor
	label   string
	err     error
}

func TestSOCKSRetriesWithAnotherExit(t *testing.T) {
	mesh := mocknet.New()
	t.Cleanup(func() { mesh.Close() })
	anchor := easyEpoch()
	client, clientRound := testNode(t, mesh, anchor, "")
	var attempts atomic.Int32
	var tried [2]atomic.Int32
	for index := range tried {
		service := "127.0.0.1:80"
		dialService := servePing(service)
		_, exitRound := testNodeWithDial(t, mesh, anchor, service, testHash, func(ctx context.Context, network, destination string) (net.Conn, error) {
			tried[index].Add(1)
			if attempts.Add(1) == 1 {
				return nil, errors.New("temporary exit failure")
			}
			return dialService(ctx, network, destination)
		})

		if err := clientRound.AdmitVerifiedRelay(exitRound.Ticket()); err != nil {
			t.Fatal(err)
		}
	}
	if err := mesh.LinkAll(); err != nil {
		t.Fatal(err)
	}
	if err := client.SetCircuitHopCount(1); err != nil {
		t.Fatal(err)
	}
	exerciseSOCKS(t, client, true)
	if tried[0].Load() != 1 || tried[1].Load() != 1 {
		t.Fatalf("expected one attempt per exit, got %d and %d", tried[0].Load(), tried[1].Load())
	}
}

func TestSOCKSSurvivesRenewalAndBriefHeaderOutage(t *testing.T) {
	mesh := mocknet.New()
	t.Cleanup(func() { mesh.Close() })
	anchor := easyEpoch()
	anchor.Height = 30
	anchor.Anchor[0] = 30
	client, originalRound := testNode(t, mesh, anchor, "")
	_, exitRound := testNodeWithDial(t, mesh, anchor, "127.0.0.1:80", testHash, func(context.Context, string, string) (net.Conn, error) {
		application, echo := net.Pipe()
		go func() {
			defer echo.Close()
			io.Copy(echo, echo)
		}()
		return application, nil
	})
	if err := mesh.LinkAll(); err != nil {
		t.Fatal(err)
	}
	if err := client.SetCircuitHopCount(1); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	t.Cleanup(func() { cancel(); <-done })
	headerResults := make(chan headerPollResult, 1)
	polls := make(chan time.Time, 1)
	headerResults <- headerPollResult{anchors: []chain.WorkAnchor{anchor}}
	client.PublishIdentity(nil)
	go func() {
		defer close(done)
		client.RunIdentityMaintenance(ctx, originalRound.Ticket(), nil, testHash, func(ctx context.Context) ([]chain.WorkAnchor, string, error) {
			select {
			case result := <-headerResults:
				return result.anchors, result.label, result.err
			case <-ctx.Done():
				return nil, "", ctx.Err()
			}
		}, polls, 750*time.Millisecond)
	}()
	waitForCondition(t, func() bool { return client.ActiveIdentity() != nil }, "initial identity")
	currentRound := client.ActiveIdentity()
	if err := currentRound.AdmitVerifiedRelay(exitRound.Ticket()); err != nil {
		t.Fatal(err)
	}
	conn := openEchoSOCKS(t, client)
	assertEcho(t, conn, "before failure")
	poll := func(result headerPollResult) {
		headerResults <- result
		polls <- time.Now()
	}
	outage := headerPollResult{err: errors.New("RPC offline")}
	poll(outage)
	waitForCondition(t, func() bool {
		phase := client.IdentityPhase()
		return strings.Contains(phase, "cached headers temporarily")
	}, "grace period")
	assertEcho(t, conn, "during outage")

	newAnchor := anchor
	newAnchor.Height += node.RenewAfterBlocks
	newAnchor.Anchor[0]++
	exitRound.RefreshAnchorWindow([]chain.WorkAnchor{anchor, newAnchor})
	poll(headerPollResult{anchors: []chain.WorkAnchor{anchor, newAnchor}})
	waitForCondition(t, func() bool {
		active := client.ActiveIdentity()
		return active != nil && active.Anchor() == newAnchor
	}, "renewal")
	if active := client.ActiveIdentity(); active.VerifiedPeerCount() != 1 {
		t.Fatal("renewal dropped verified peer")
	}
	assertEcho(t, conn, "after renewal")

	poll(outage)
	waitForCondition(t, func() bool { return client.ActiveIdentity() == nil }, "cache expiry")
	if _, err := conn.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("expected stream to close after prolonged outage, got %v", err)
	}
	poll(headerPollResult{anchors: []chain.WorkAnchor{anchor, newAnchor}})
	waitForCondition(t, func() bool { return client.ActiveIdentity() != nil }, "recovery after expiry")
	recoveredRound := client.ActiveIdentity()
	if err := recoveredRound.AdmitVerifiedRelay(exitRound.Ticket()); err != nil {
		t.Fatal(err)
	}
	recoveredConnection := openEchoSOCKS(t, client)
	replacementAnchor := newAnchor
	replacementAnchor.Anchor[0]++
	poll(headerPollResult{anchors: []chain.WorkAnchor{anchor, replacementAnchor}})
	waitForCondition(t, func() bool {
		active := client.ActiveIdentity()
		return active != nil && active.Anchor() == replacementAnchor
	}, "replacement after reorg")
	if _, err := recoveredConnection.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("expected invalidated identity to close established stream, got %v", err)
	}

}

func waitForCondition(t *testing.T, condition func() bool, description string) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", description)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func openEchoSOCKS(t *testing.T, client *node.RelayNode) net.Conn {
	t.Helper()
	application, socks := net.Pipe()
	t.Cleanup(func() { application.Close() })
	go client.ServeSOCKS(context.Background(), socks)
	application.SetDeadline(time.Now().Add(8 * time.Second))
	application.Write([]byte{5, 1, 0})
	var response [10]byte
	if _, err := io.ReadFull(application, response[:2]); err != nil || response[1] != 0 {
		t.Fatalf("SOCKS negotiation failed: %v %v", response[:2], err)
	}
	const destination = "service.bettor"
	request := append([]byte{5, 1, 0, 3, byte(len(destination))}, destination...)
	application.Write(binary.BigEndian.AppendUint16(request, 80))
	if _, err := io.ReadFull(application, response[:]); err != nil || response[1] != 0 {
		t.Fatalf("SOCKS CONNECT failed: %v %v", response, err)
	}
	return application
}

func assertEcho(t *testing.T, conn net.Conn, payload string) {
	t.Helper()
	if _, err := io.WriteString(conn, payload); err != nil {
		t.Fatal(err)
	}
	response := make([]byte, len(payload))
	if _, err := io.ReadFull(conn, response); err != nil || string(response) != payload {
		t.Fatalf("echo = %q, error = %v", response, err)
	}
}
