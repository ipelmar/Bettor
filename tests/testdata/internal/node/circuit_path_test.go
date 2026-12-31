package node

import (
	"fmt"
	"testing"

	"github.com/libp2p/go-libp2p/core/peer"
)

func TestCircuitPathCannotUseSamePeerTwice(t *testing.T) {
	near := []WorkTicket{{Peer: "relay", Exit: true}, {Peer: "relay", Exit: true}, {Peer: "other"}}
	if _, err := SelectCircuitPath(near, false, 3); err == nil {
		t.Fatal("duplicate peer counted as an independent hop")
	}
}

func BenchmarkSelectCircuitPath(b *testing.B) {
	peers := make([]WorkTicket, 50)
	for index := range peers {
		peers[index] = WorkTicket{Peer: peer.ID(fmt.Sprint(index)), Exit: index%5 == 0}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := SelectCircuitPath(peers, false, 3); err != nil {
			b.Fatal(err)
		}
	}
}
