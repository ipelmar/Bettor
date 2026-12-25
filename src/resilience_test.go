package main

import (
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

func TestSOCKSRetriesWithAnotherExit(t *testing.T) {
	mesh := mocknet.New()
	t.Cleanup(func() { mesh.Close() })
	anchor := easyEpoch()
	client, clientRound := testNode(t, mesh, anchor, "")
	var attempts atomic.Int32
	var tried [2]atomic.Int32
	for index := range tried {
		exit, exitRound := testNode(t, mesh, anchor, "127.0.0.1:80")
		servePing(exit)
		dialService := exit.dial
		exit.dial = func(ctx context.Context, network, destination string) (net.Conn, error) {
			tried[index].Add(1)
			if attempts.Add(1) == 1 {
				return nil, errors.New("temporary exit failure")
			}
			return dialService(ctx, network, destination)
		}
		if err := clientRound.admitVerifiedRelay(exitRound.self); err != nil {
			t.Fatal(err)
		}
	}
	if err := mesh.LinkAll(); err != nil {
		t.Fatal(err)
	}
	if err := client.setCircuitHopCount(1); err != nil {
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
	exit, exitRound := testNode(t, mesh, anchor, "127.0.0.1:80")
	exit.dial = func(context.Context, string, string) (net.Conn, error) {
		application, echo := net.Pipe()
		go func() {
			defer echo.Close()
			io.Copy(echo, echo)
		}()
		return application, nil
	}
	if err := mesh.LinkAll(); err != nil {
		t.Fatal(err)
	}
	if err := client.setCircuitHopCount(1); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	t.Cleanup(func() { cancel(); <-done })
	headerResults := make(chan headerPollResult, 1)
	polls := make(chan time.Time, 1)
	headerResults <- headerPollResult{anchors: []workAnchor{anchor}}
	client.active.Store(nil)
	go func() {
		defer close(done)
		client.runIdentityMaintenance(ctx, originalRound.self, nil, testHash, func(ctx context.Context) ([]workAnchor, string, error) {
			select {
			case result := <-headerResults:
				return result.anchors, result.label, result.err
			case <-ctx.Done():
				return nil, "", ctx.Err()
			}
		}, polls, 750*time.Millisecond)
	}()
	waitForCondition(t, func() bool { return client.active.Load() != nil }, "initial identity")
	currentRound := client.active.Load()
	if err := currentRound.admitVerifiedRelay(exitRound.self); err != nil {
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
		phase, _ := client.phase.Load().(string)
		return strings.Contains(phase, "cached headers temporarily")
	}, "grace period")
	assertEcho(t, conn, "during outage")

	newAnchor := anchor
	newAnchor.Height += renewAfterBlocks
	newAnchor.Anchor[0]++
	exitRound.refreshAnchorWindow([]workAnchor{anchor, newAnchor})
	poll(headerPollResult{anchors: []workAnchor{anchor, newAnchor}})
	waitForCondition(t, func() bool {
		active := client.active.Load()
		return active != nil && active.anchor == newAnchor
	}, "renewal")
	if active := client.active.Load(); active.verifiedPeerCount() != 1 {
		t.Fatal("renewal dropped verified peer")
	}
	assertEcho(t, conn, "after renewal")

	poll(outage)
	waitForCondition(t, func() bool { return client.active.Load() == nil }, "cache expiry")
	if _, err := conn.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("expected stream to close after prolonged outage, got %v", err)
	}
	poll(headerPollResult{anchors: []workAnchor{anchor, newAnchor}})
	waitForCondition(t, func() bool { return client.active.Load() != nil }, "recovery after expiry")
	recoveredRound := client.active.Load()
	if err := recoveredRound.admitVerifiedRelay(exitRound.self); err != nil {
		t.Fatal(err)
	}
	recoveredConnection := openEchoSOCKS(t, client)
	replacementAnchor := newAnchor
	replacementAnchor.Anchor[0]++
	poll(headerPollResult{anchors: []workAnchor{anchor, replacementAnchor}})
	waitForCondition(t, func() bool {
		active := client.active.Load()
		return active != nil && active.anchor == replacementAnchor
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

func openEchoSOCKS(t *testing.T, client *relayNode) net.Conn {
	t.Helper()
	application, socks := net.Pipe()
	t.Cleanup(func() { application.Close() })
	go client.serveSOCKSInBackground(socks)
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
