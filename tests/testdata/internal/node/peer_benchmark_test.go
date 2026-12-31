package node

import (
	"bettor/src/internal/chain"
	"encoding/hex"
	"fmt"
	"github.com/libp2p/go-libp2p/core/peer"
	"math/rand/v2"
	"strconv"
	"testing"
)

func BenchmarkNearestRelayTickets(b *testing.B) {
	source := rand.New(rand.NewPCG(1, 2))
	original := make([]WorkTicket, 4096)
	for index := range original {
		proof := make([]byte, 96)
		for offset := range proof {
			proof[offset] = byte(source.Uint32())
		}
		original[index].Proof = hex.EncodeToString(proof)
	}
	working := make([]WorkTicket, len(original))
	b.ResetTimer()
	for range b.N {
		copy(working, original)
		NearestRelayTickets(working, [32]byte{42})
	}
}

func BenchmarkCachedLocalRelayLookup(b *testing.B) {
	round := NewIdentityRound(b.Context(), chain.WorkAnchor{}, nil, WorkTicket{})
	defer round.Cancel()
	for index := range 4096 {
		identifier := peer.ID(strconv.Itoa(index))
		round.peers[identifier] = WorkTicket{Peer: identifier, Proof: fmt.Sprintf("%0192x", index)}
	}
	target := round.Ticket().RoutingID()
	round.ClosestRelayTickets(target)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		round.ClosestRelayTickets(target)
	}
}
