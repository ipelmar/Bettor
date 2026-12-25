//go:build !nodht

package tests

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"sync/atomic"
	"testing"
	"time"

	"bettor/src/internal/directoryrecords"
	"bettor/src/internal/node"
	"bettor/src/internal/randomx"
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
			dht.NamespacedValidator(directoryrecords.Namespace, directoryrecords.Validator{}),
			dht.NamespacedValidator(directoryrecords.InboxNamespace, directoryrecords.InboxValidator{}),
			dht.NamespacedValidator(directoryrecords.ProviderNamespace, directoryrecords.ProviderValidator{}))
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

func TestRelaytorLibraryPreparedRoutesAndRecovery(t *testing.T) {
	sourceDirectory := os.Getenv("BETTOR_TEST_RELAYTOR_DIR")
	if sourceDirectory == "" {
		t.Skip("set BETTOR_TEST_RELAYTOR_DIR to the Relaytor checkout")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Second)
	defer cancel()
	alice, bob, _, directories := relaytorTestNetwork(t, ctx)
	aliceSocket, bobSocket := startChatTestSocket(t, ctx, alice), startChatTestSocket(t, ctx, bob)
	command := exec.CommandContext(ctx, "./scripts/test.sh", "-run", "^TestBettorPreparedRoutesAndRecovery$", "-count=1", "-v")
	command.Dir = sourceDirectory
	command.Env = append(os.Environ(), "RELAYTOR_TEST_ALICE_SOCKET="+aliceSocket, "RELAYTOR_TEST_BOB_SOCKET="+bobSocket)
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("Relaytor integration: %v\n%s", err, output)
	}
	t.Log(string(output))
	if directories[0].writes.Load()+directories[1].writes.Load() == 0 || directories[0].reads.Load()+directories[1].reads.Load() == 0 {
		t.Fatal("session did not use terminal-relay DHT operations")
	}
}
