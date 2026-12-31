package node

import (
	"testing"

	"bettor/src/internal/chain"
)

func TestLocalRelayLookupRefreshesAfterAnchorExpiry(t *testing.T) {
	active := chain.WorkAnchor{Anchor: [32]byte{1}}
	expiring := chain.WorkAnchor{Anchor: [32]byte{2}}
	round := NewIdentityRound(t.Context(), active, nil, WorkTicket{Peer: "local"})
	defer round.Cancel()
	round.RefreshAnchorWindow([]chain.WorkAnchor{active, expiring})
	round.peers["expires"] = WorkTicket{Peer: "expires", Anchor: expiring.Anchor, Proof: "00"}
	retained := WorkTicket{Peer: "retained", Anchor: active.Anchor, Proof: "01"}
	round.peers[retained.Peer] = retained
	target := round.Ticket().RoutingID()
	results := round.ClosestRelayTickets(target)
	if len(results) != 2 {
		t.Fatalf("initial peers: %v", results)
	}
	results[0] = WorkTicket{}
	for _, ticket := range round.ClosestRelayTickets(target) {
		if ticket.Peer == "" {
			t.Fatal("caller modified cached relay entries")
		}
	}
	round.RefreshAnchorWindow([]chain.WorkAnchor{active})
	results = round.ClosestRelayTickets(target)
	if len(results) != 1 || results[0] != retained {
		t.Fatalf("expired relay remained cached: %v", results)
	}
}
