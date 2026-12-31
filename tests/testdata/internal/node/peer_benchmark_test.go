package node

import (
	"encoding/hex"
	"math/rand/v2"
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
