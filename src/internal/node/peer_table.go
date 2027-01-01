package node

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"

	"bettor/src/internal/chain"
	"bettor/src/internal/randomx"

	"github.com/libp2p/go-libp2p/core/peer"
)

const maxLookupPeers = 50

type RelayIdentityRound struct {
	context.Context
	cancel           context.CancelFunc
	trafficContext   context.Context
	anchor           chain.WorkAnchor
	self             WorkTicket
	hash             randomx.HashFunction
	verification     ticketVerificationCache
	mu               sync.Mutex
	window           map[[32]byte]chain.WorkAnchor
	peers            map[peer.ID]WorkTicket
	selfTarget       [32]byte
	peerRevision     uint64
	selfNearest      []WorkTicket
	selfNearestValid bool
}

func (identityRound *RelayIdentityRound) circuitContext() context.Context {
	if identityRound.trafficContext != nil {
		return identityRound.trafficContext
	}
	return identityRound.Context
}

func XorDistance(firstDistance, secondDistance [32]byte) (distance [32]byte) {
	for index := range distance {
		distance[index] = firstDistance[index] ^ secondDistance[index]
	}
	return
}
func NearestRelayTickets(peers []WorkTicket, target [32]byte) []WorkTicket {
	type rankedTicket struct {
		index    int
		distance [32]byte
	}
	var slots [maxLookupPeers]rankedTicket
	ranked := slots[:0]
	for index := range peers {
		distance := XorDistance(peers[index].RoutingID(), target)
		if len(ranked) == cap(ranked) && bytes.Compare(distance[:], ranked[len(ranked)-1].distance[:]) >= 0 {
			continue
		}
		position, _ := slices.BinarySearchFunc(ranked, distance, func(ticket rankedTicket, target [32]byte) int {
			return bytes.Compare(ticket.distance[:], target[:])
		})
		if len(ranked) < cap(ranked) {
			ranked = ranked[:len(ranked)+1]
		}
		copy(ranked[position+1:], ranked[position:])
		ranked[position] = rankedTicket{index: index, distance: distance}
	}
	if len(peers) > maxLookupPeers {
		nearest := make([]WorkTicket, len(ranked))
		for index, entry := range ranked {
			nearest[index] = peers[entry.index]
		}
		return nearest
	}
	var nearest [maxLookupPeers]WorkTicket
	for index, entry := range ranked {
		nearest[index] = peers[entry.index]
	}
	copy(peers, nearest[:len(ranked)])
	return peers[:len(ranked)]
}
func (identityRound *RelayIdentityRound) VerifiedPeerCount() int {
	identityRound.mu.Lock()
	defer identityRound.mu.Unlock()
	return len(identityRound.peers)
}
func (identityRound *RelayIdentityRound) ClosestRelayTickets(target [32]byte) []WorkTicket {
	localTarget := target == identityRound.selfTarget
	identityRound.mu.Lock()
	if localTarget && identityRound.selfNearestValid {
		nearest := slices.Clone(identityRound.selfNearest)
		identityRound.mu.Unlock()
		return nearest
	}
	revision := identityRound.peerRevision
	relayTickets := make([]WorkTicket, 0, len(identityRound.peers))
	for _, candidateTicket := range identityRound.peers {
		relayTickets = append(relayTickets, candidateTicket)
	}
	identityRound.mu.Unlock()
	nearest := NearestRelayTickets(relayTickets, target)
	if localTarget {
		identityRound.mu.Lock()
		if revision == identityRound.peerRevision {
			identityRound.selfNearest = slices.Clone(nearest)
			identityRound.selfNearestValid = true
		}
		identityRound.mu.Unlock()
	}
	return nearest
}
func (identityRound *RelayIdentityRound) AdmitVerifiedRelay(candidateTicket WorkTicket) error {
	if err := identityRound.Err(); err != nil {
		return err
	}
	if candidateTicket.Peer == identityRound.self.Peer {
		return errors.New("self reference")
	}
	identityRound.mu.Lock()
	anchor, valid := identityRound.findWorkAnchor(candidateTicket.Anchor)
	cached, ok := identityRound.peers[candidateTicket.Peer]
	identityRound.mu.Unlock()
	if !valid {
		return errors.New("expired anchor")
	}
	if ok && cached == candidateTicket {
		return nil
	}
	if err := identityRound.verification.verify(identityRound.Context, ticketVerificationKey{anchor, candidateTicket}, func() error { return verifyRelayTicket(anchor, candidateTicket, identityRound.hash) }); err != nil {
		return err
	}
	identityRound.mu.Lock()
	defer identityRound.mu.Unlock()
	if err := identityRound.Err(); err != nil {
		return err
	}
	if current, ok := identityRound.findWorkAnchor(candidateTicket.Anchor); !ok || current != anchor {
		return errors.New("expired or changed anchor")
	}
	if _, present := identityRound.peers[candidateTicket.Peer]; len(identityRound.peers) >= 4096 && !present {
		return errors.New("epoch routing table full")
	}
	if identityRound.peers[candidateTicket.Peer] != candidateTicket {
		identityRound.peers[candidateTicket.Peer] = candidateTicket
		identityRound.invalidateNearest()
	}
	return nil
}

// Caller holds identityRound.mu.
func (identityRound *RelayIdentityRound) invalidateNearest() {
	identityRound.peerRevision++
	identityRound.selfNearestValid = false
	identityRound.selfNearest = nil
}

// Caller holds identityRound.mu.
func (identityRound *RelayIdentityRound) findWorkAnchor(hash [32]byte) (chain.WorkAnchor, bool) {
	if identityRound.window == nil {
		return identityRound.anchor, identityRound.anchor.Anchor == hash
	}
	anchor, ok := identityRound.window[hash]
	return anchor, ok
}
func (identityRound *RelayIdentityRound) RefreshAnchorWindow(headers []chain.WorkAnchor) bool {
	identityRound.mu.Lock()
	defer identityRound.mu.Unlock()
	previousWindow := identityRound.window
	identityRound.window = make(map[[32]byte]chain.WorkAnchor, len(headers))
	for _, anchor := range headers {
		identityRound.window[anchor.Anchor] = anchor
	}
	identityRound.verification.prune(identityRound.window)
	countBefore := len(identityRound.peers)
	for id, candidateTicket := range identityRound.peers {
		current, ok := identityRound.findWorkAnchor(candidateTicket.Anchor)
		previous := identityRound.anchor
		if previousWindow != nil {
			previous = previousWindow[candidateTicket.Anchor]
		}
		if !ok || current != previous {
			delete(identityRound.peers, id)
		}
	}
	if len(identityRound.peers) != countBefore {
		identityRound.invalidateNearest()
	}
	_, ok := identityRound.findWorkAnchor(identityRound.anchor.Anchor)
	return ok
}

// NewIdentityRound creates an admission window with its own verified peer table.
func NewIdentityRound(parent context.Context, anchor chain.WorkAnchor, hash randomx.HashFunction, ticket WorkTicket) *RelayIdentityRound {
	ctx, cancel := context.WithCancel(parent)
	return &RelayIdentityRound{Context: ctx, cancel: cancel, anchor: anchor, self: ticket, selfTarget: ticket.RoutingID(), hash: hash, peers: make(map[peer.ID]WorkTicket)}
}

func (identityRound *RelayIdentityRound) Ticket() WorkTicket       { return identityRound.self }
func (identityRound *RelayIdentityRound) Anchor() chain.WorkAnchor { return identityRound.anchor }
func (identityRound *RelayIdentityRound) Cancel()                  { identityRound.cancel() }
