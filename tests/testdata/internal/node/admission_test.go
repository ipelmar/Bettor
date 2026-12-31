package node

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"bettor/src/internal/chain"
	lc "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
)

func TestAdmissionRechecksRoundAndPeerAfterWorkVerification(t *testing.T) {
	for _, cancelRound := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel=%v", cancelRound), func(t *testing.T) {
			transport, _, err := lc.GenerateEd25519Key(nil)
			if err != nil {
				t.Fatal(err)
			}
			id, err := peer.IDFromPrivateKey(transport)
			if err != nil {
				t.Fatal(err)
			}
			anchor := chain.WorkAnchor{}
			work := func([]byte, []byte) ([32]byte, error) { return [32]byte{}, nil }
			ticket, err := MineRelayTicket(context.Background(), anchor, WorkTicket{Peer: id, Addr: "/ip4/127.0.0.1/tcp/4001"}, transport, work)
			if err != nil {
				t.Fatal(err)
			}
			entered, release := make(chan struct{}, 2), make(chan struct{})
			defer close(release)
			round := NewIdentityRound(context.Background(), anchor, func([]byte, []byte) ([32]byte, error) { entered <- struct{}{}; <-release; return [32]byte{}, nil }, WorkTicket{})
			defer round.Cancel()
			for index := range 4095 {
				round.peers[peer.ID(fmt.Sprint(index))] = WorkTicket{}
			}
			results := make(chan error, 2)
			for range 2 {
				go func() { results <- round.AdmitVerifiedRelay(ticket) }()
			}
			for range 2 {
				select {
				case <-entered:
				case err := <-results:
					t.Fatalf("verification did not start: %v", err)
				case <-time.After(2 * time.Second):
					t.Fatal("verification did not start")
				}
			}
			if cancelRound {
				round.Cancel()
			}
			for range 2 {
				release <- struct{}{}
			}
			for range 2 {
				err := <-results
				if cancelRound && !errors.Is(err, context.Canceled) {
					t.Fatalf("canceled admission returned %v", err)
				}
				if !cancelRound && err != nil {
					t.Fatalf("duplicate admission failed at capacity: %v", err)
				}
			}
		})
	}
}
