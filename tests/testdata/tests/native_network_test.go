//go:build !nodht

package tests

import (
	"bettor/src/internal/node"
	"bettor/src/internal/randomx"

	"os"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	mocknet "github.com/libp2p/go-libp2p/p2p/net/mock"
)

// Only physical links and the chain anchor are simulated. No Bettor routing
// table is prepopulated. Provider announcements supply the discovery candidates.
func TestNativeNetwork(t *testing.T) {
	if os.Getenv("BETTOR_TEST_RANDOMX") != "1" {
		t.Skip("requires native RandomX")
	}
	native, err := randomx.Open()
	if err != nil {
		t.Fatal(err)
	}
	e := easyEpoch()
	e.Target[0] = 7 // floor((2^256-1)/32)
	e.Anchor[0] = 42
	e.Height = 42
	e.Seed[0] = 7
	mesh := mocknet.New()
	t.Cleanup(func() { mesh.Close() })
	var nodes []*node.RelayNode
	var rounds []*node.RelayIdentityRound
	for i := 0; i < 4; i++ {
		service := ""
		if i == 3 {
			service = "127.0.0.1:8080"
		}
		n, r := testNodeWithWork(t, mesh, e, service, native)
		nodes = append(nodes, n)
		rounds = append(rounds, r)
		t.Logf("node %d mined a native ticket at nonce %d", i, r.Ticket().Nonce)
	}
	if err := mesh.LinkAll(); err != nil {
		t.Fatal(err)
	}
	for i, n := range nodes {
		var seeds []peer.AddrInfo
		if i > 0 {
			seeds = []peer.AddrInfo{node.TicketPeerAddress(rounds[0].Ticket())}
		}
		closeDHT, err := node.StartKademlia(rounds[i].Context, n, seeds)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(closeDHT)
		if i > 0 {
			if _, err := mesh.ConnectPeers(n.Host().ID(), nodes[0].Host().ID()); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Observe a real DHT result before enabling Bettor discovery on any node.
	select {
	case p := <-nodes[0].Candidates():
		t.Logf("Kademlia returned provider %s", p.ID)
		nodes[0].HandlePeerFound(p)
	case <-time.After(100 * time.Second):
		t.Fatal("no DHT rendezvous provider")
	}
	for i, n := range nodes {
		done := make(chan struct{})
		r := rounds[i]
		go func() { defer close(done); n.DiscoverRelayPeers(r, nil) }()
		t.Cleanup(func() { r.Cancel(); <-done })
	}
	deadline := time.Now().Add(100 * time.Second)
	for i, r := range rounds {
		for r.VerifiedPeerCount() != 3 && time.Now().Before(deadline) {
			time.Sleep(100 * time.Millisecond)
		}
		if r.VerifiedPeerCount() != 3 {
			t.Fatalf("node %d admitted %d of 3 peers", i, r.VerifiedPeerCount())
		}
	}
	t.Log("all four nodes admitted the other three using native verification")
	for hops := 1; hops <= 3; hops++ {
		if err := nodes[0].SetCircuitHopCount(hops); err != nil {
			t.Fatal(err)
		}
		exerciseSOCKS(t, nodes[0], true)
		t.Logf("SOCKS ping/pong passed at %d hops", hops)
	}
	if err := nodes[0].SetCircuitHopCount(4); err != nil {
		t.Fatal(err)
	}
	exerciseSOCKS(t, nodes[0], false)
}
