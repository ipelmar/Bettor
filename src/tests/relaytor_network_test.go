//go:build !nodht

package tests

import (
	"bytes"
	"context"
	"io"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"bettor/src/internal/node"
	"bettor/src/internal/randomx"
	"bettor/src/internal/relaytor"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/routing"
	mocknet "github.com/libp2p/go-libp2p/p2p/net/mock"
)

type observedDirectory struct {
	routing.ValueStore
	writes atomic.Int32
	reads  atomic.Int32
	record atomic.Value
}

func (directory *observedDirectory) PutValue(ctx context.Context, key string, value []byte, options ...routing.Option) error {
	directory.writes.Add(1)
	directory.record.Store(bytes.Clone(value))
	return directory.ValueStore.PutValue(ctx, key, value, options...)
}
func (directory *observedDirectory) GetValue(ctx context.Context, key string, options ...routing.Option) ([]byte, error) {
	directory.reads.Add(1)
	return directory.ValueStore.GetValue(ctx, key, options...)
}

func relaytorTestNetwork(t *testing.T, ctx context.Context) (*node.RelayNode, *node.RelayNode, [2]*dht.IpfsDHT, *[2]observedDirectory) {
	t.Helper()
	mesh := mocknet.New()
	t.Cleanup(func() { mesh.Close() })
	anchor := easyEpoch()
	hash := randomx.HashFunction(testHash)
	if os.Getenv("BETTOR_TEST_RANDOMX") == "1" {
		native, err := randomx.Open()
		if err != nil {
			t.Fatal(err)
		}
		hash = native
		anchor.Target[0] = 7 // Local difficulty 32.
		t.Log("Relaytor tickets use native RandomX")
	}
	alice, aliceRound := testNodeWithWork(t, mesh, anchor, "", hash)
	bob, bobRound := testNodeWithWork(t, mesh, anchor, "", hash)
	relayDirectories := &[2]observedDirectory{}
	var relays [2]*node.RelayNode
	var tables [2]*dht.IpfsDHT
	for index := range relays {
		relay, round := testNodeWithConfig(t, mesh, anchor, hash, func(config *node.Config) {
			config.Directory = &relayDirectories[index]
		})
		relays[index] = relay
		table, err := dht.New(ctx, relay.Host(), dht.ProtocolPrefix("/bettor"), dht.Mode(dht.ModeServer),
			dht.NamespacedValidator(relaytor.Namespace, relaytor.Validator{}),
			dht.NamespacedValidator(relaytor.InboxNamespace, relaytor.InboxValidator{}))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { table.Close() })
		tables[index] = table
		relayDirectories[index].ValueStore = table
		for _, endpoint := range []*node.RelayIdentityRound{aliceRound, bobRound} {
			if err := endpoint.AdmitVerifiedRelay(round.Ticket()); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := mesh.LinkAll(); err != nil {
		t.Fatal(err)
	}
	if _, err := mesh.ConnectPeers(relays[0].Host().ID(), relays[1].Host().ID()); err != nil {
		t.Fatal(err)
	}
	for _, table := range tables {
		if err := table.Bootstrap(ctx); err != nil {
			t.Fatal(err)
		}
	}
	waitForCondition(t, func() bool {
		return tables[0].RoutingTable().Size() > 0 && tables[1].RoutingTable().Size() > 0
	}, "both real Kademlia routing tables")
	for _, endpoint := range []*node.RelayNode{alice, bob} {
		if err := endpoint.SetCircuitHopCount(2); err != nil {
			t.Fatal(err)
		}
	}
	return alice, bob, tables, relayDirectories
}

func TestRelaytorCircuitsPublishAndLookupOverKademlia(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	alice, bob, tables, relayDirectories := relaytorTestNetwork(t, ctx)
	aliceKey, bobKey := newContactKey(t), newContactKey(t)
	invite, err := relaytor.NewInvite(relaytor.ContactForKey(aliceKey), relaytor.ContactForKey(bobKey))
	if err != nil {
		t.Fatal(err)
	}
	bobSession := node.RelaytorSession{Invite: invite, PrivateKey: bobKey}
	if _, err := bob.OpenRelaytorSession(ctx, node.RelaytorSession{Invite: invite, PrivateKey: aliceKey}); err == nil {
		t.Fatal("accepted the wrong role or contact key")
	}
	published := make(chan struct{})
	type result struct {
		connection net.Conn
		err        error
	}
	aliceResult := make(chan result, 1)
	go func() {
		conn, err := alice.OpenRelaytorSession(ctx, node.RelaytorSession{
			Invite: invite, PrivateKey: aliceKey, Listen: true, OnPublished: func() { close(published) },
		})
		aliceResult <- result{conn, err}
	}()
	select {
	case <-published:
	case outcome := <-aliceResult:
		t.Fatalf("publication failed: %v", outcome.err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	writer := -1
	for index := range relayDirectories {
		if relayDirectories[index].writes.Load() > 0 {
			writer = index
		}
	}
	if writer < 0 || relayDirectories[writer].writes.Load() != 1 || relayDirectories[1-writer].writes.Load() != 0 {
		t.Fatal("offer was not published by exactly one terminal relay")
	}
	replicated, err := tables[1-writer].GetValue(ctx, invite.Mailbox(), routing.Offline)
	if err != nil || !bytes.Equal(replicated, relayDirectories[writer].record.Load().([]byte)) {
		t.Fatalf("real Kademlia did not replicate the encrypted offer: %v", err)
	}

	bobConnection, err := bob.OpenRelaytorSession(ctx, bobSession)
	if err != nil {
		t.Fatal(err)
	}
	defer bobConnection.Close()
	outcome := <-aliceResult
	if outcome.err != nil {
		t.Fatal(outcome.err)
	}
	defer outcome.connection.Close()
	if relayDirectories[0].reads.Load()+relayDirectories[1].reads.Load() == 0 {
		t.Fatal("recipient lookup did not go through a terminal relay")
	}
	if len(alice.Host().Network().ConnsToPeer(bob.Host().ID())) != 0 || len(bob.Host().Network().ConnsToPeer(alice.Host().ID())) != 0 {
		t.Fatal("Relaytor opened a direct sender-to-recipient connection")
	}
	for _, direction := range []struct {
		sender, receiver net.Conn
		message          string
	}{
		{outcome.connection, bobConnection, "Alice to Bob"},
		{bobConnection, outcome.connection, "Bob to Alice"},
	} {
		direction.sender.SetWriteDeadline(time.Now().Add(3 * time.Second))
		direction.receiver.SetReadDeadline(time.Now().Add(3 * time.Second))
		if _, err := io.WriteString(direction.sender, direction.message); err != nil {
			t.Fatal(err)
		}
		payload := make([]byte, len(direction.message))
		if _, err := io.ReadFull(direction.receiver, payload); err != nil || string(payload) != direction.message {
			t.Fatalf("end-to-end message = %q, %v", payload, err)
		}
	}
	if _, err := bob.OpenRelaytorSession(ctx, bobSession); err == nil {
		t.Fatal("the meeting relay accepted a previously used nickname")
	}
}
