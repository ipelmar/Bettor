//go:build !nodht

package main

import (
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
	native, err := openRandomX()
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
	var nodes []*relayNode
	var rounds []*relayIdentityRound
	for i := 0; i < 4; i++ {
		service := ""
		if i == 3 {
			service = "127.0.0.1:8080"
		}
		n, r := testNodeWithWork(t, mesh, e, service, native)
		n.candidates = make(chan peer.AddrInfo, 64)
		nodes = append(nodes, n)
		rounds = append(rounds, r)
		t.Logf("node %d mined a native ticket at nonce %d", i, r.self.Nonce)
	}
	servePing(nodes[3])
	if err := mesh.LinkAll(); err != nil {
		t.Fatal(err)
	}
	for i, n := range nodes {
		var seeds []peer.AddrInfo
		if i > 0 {
			seeds = []peer.AddrInfo{ticketPeerAddress(rounds[0].self)}
		}
		closeDHT, err := startKademlia(rounds[i].Context, n, seeds)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(closeDHT)
		if i > 0 {
			if _, err := mesh.ConnectPeers(n.host.ID(), nodes[0].host.ID()); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Observe a real DHT result before enabling Bettor discovery on any node.
	select {
	case p := <-nodes[0].candidates:
		t.Logf("Kademlia returned provider %s", p.ID)
		nodes[0].candidates <- p
	case <-time.After(100 * time.Second):
		t.Fatal("no DHT rendezvous provider")
	}
	for i, n := range nodes {
		done := make(chan struct{})
		r := rounds[i]
		go func() { defer close(done); n.discoverRelayPeers(r, nil) }()
		t.Cleanup(func() { r.cancel(); <-done })
	}
	deadline := time.Now().Add(100 * time.Second)
	for i, r := range rounds {
		for r.verifiedPeerCount() != 3 && time.Now().Before(deadline) {
			time.Sleep(100 * time.Millisecond)
		}
		if r.verifiedPeerCount() != 3 {
			t.Fatalf("node %d admitted %d of 3 peers", i, r.verifiedPeerCount())
		}
	}
	t.Log("all four nodes admitted the other three using native verification")
	for hops := 1; hops <= 3; hops++ {
		if err := nodes[0].setCircuitHopCount(hops); err != nil {
			t.Fatal(err)
		}
		exerciseSOCKS(t, nodes[0], true)
		t.Logf("SOCKS ping/pong passed at %d hops", hops)
	}
	if err := nodes[0].setCircuitHopCount(4); err != nil {
		t.Fatal(err)
	}
	exerciseSOCKS(t, nodes[0], false)
}
