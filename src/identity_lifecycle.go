package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

const (
	headerPollInterval = 15 * time.Second
	headerOutageGrace  = 90 * time.Second
	renewAfterBlocks   = 15
)

type readHeaderWindow func(context.Context) ([]workAnchor, string, error)

type headerPollResult struct {
	anchors []workAnchor
	label   string
	err     error
}

type minedIdentity struct {
	round  *relayIdentityRound
	ticket workTicket
	err    error
}

func (localNode *relayNode) maintainRelayIdentity(ctx context.Context, endpoint string, base workTicket, seeds []peer.AddrInfo, hash workHashFunction) {
	source := newHeaderSource(endpoint)
	defer source.client.CloseIdleConnections()
	polls := time.NewTicker(headerPollInterval)
	defer polls.Stop()
	localNode.runIdentityMaintenance(ctx, base, seeds, hash, source.window, polls.C, headerOutageGrace)
}

func (localNode *relayNode) runIdentityMaintenance(ctx context.Context, base workTicket, seeds []peer.AddrInfo, hash workHashFunction, readWindow readHeaderWindow, polls <-chan time.Time, outageGrace time.Duration) {
	var active, mining, retired *relayIdentityRound
	var trafficContext context.Context
	var stopTraffic context.CancelFunc
	var headers []workAnchor
	var staleTimer *time.Timer
	var staleDeadline <-chan time.Time
	stopIdentity := func() {
		localNode.active.Store(nil)
		retired = nil
		if active != nil {
			active.cancel()
			active = nil
		}
		if mining != nil {
			mining.cancel()
			mining = nil
		}
		if stopTraffic != nil {
			stopTraffic()
			stopTraffic = nil
		}
	}
	defer stopIdentity()
	defer func() {
		if staleTimer != nil {
			staleTimer.Stop()
		}
	}()

	results := make(chan minedIdentity)
	pollResults := make(chan headerPollResult, 1)
	polling := false
	startPoll := func() {
		if polling {
			return
		}
		polling = true
		go func() {
			pollContext, cancel := context.WithTimeout(ctx, headerPollInterval)
			defer cancel()
			anchors, label, err := readWindow(pollContext)
			pollResults <- headerPollResult{anchors, label, err}
		}()
	}
	startMining := func(anchor workAnchor) {
		if stopTraffic == nil {
			trafficContext, stopTraffic = context.WithCancel(ctx)
		}
		roundContext, cancelRound := context.WithCancel(trafficContext)
		mining = &relayIdentityRound{
			Context: roundContext, cancel: cancelRound, trafficContext: trafficContext,
			anchor: anchor, hash: hash, peers: make(map[peer.ID]workTicket),
		}
		if active == nil {
			localNode.phase.Store(fmt.Sprintf("Mining block %d", anchor.Height))
		} else {
			localNode.phase.Store(fmt.Sprintf("Identity ready · renewing at block %d", anchor.Height))
		}
		go func(round *relayIdentityRound) {
			ticket, err := mineRelayTicket(round.Context, round.anchor, base, localNode.host.Peerstore().PrivKey(localNode.host.ID()), hash)
			select {
			case results <- minedIdentity{round, ticket, err}:
			case <-round.Done():
			}
		}(mining)
	}

	startPoll()
	for {
		select {
		case <-ctx.Done():
			return
		case <-polls:
			startPoll()
		case <-staleDeadline:
			staleDeadline = nil
			headers = nil
			stopIdentity()
			localNode.phase.Store("Chain unavailable: cached headers expired")
		case poll := <-pollResults:
			polling = false
			localNode.chainSource.Store(poll.label)
			if poll.err == nil && len(poll.anchors) == 0 {
				poll.err = errors.New("empty header window")
			}
			if poll.err != nil {
				log.Printf("chain unavailable: %v", poll.err)
				if staleDeadline == nil && len(headers) != 0 {
					staleTimer = time.NewTimer(outageGrace)
					staleDeadline = staleTimer.C
				}
				if len(headers) != 0 {
					localNode.phase.Store("Chain unavailable: using cached headers temporarily")
				} else {
					localNode.phase.Store("Chain unavailable: " + poll.err.Error())
				}
				continue
			}
			if staleDeadline != nil {
				staleTimer.Stop()
				staleDeadline = nil
			}
			headers = poll.anchors
			newest := headers[len(headers)-1]
			if active != nil && !active.refreshAnchorWindow(headers) {
				if active.anchor.Height >= headers[0].Height {
					// The anchor should still be in this window. Treat its removal as a reorg.
					stopIdentity()
				} else {
					// Stop admitting new streams with the expired ticket. Existing
					// traffic uses the separate session context.
					localNode.active.Store(nil)
					active.cancel()
					retired = active
					active = nil
				}
			}
			if mining != nil && !windowContainsAnchor(headers, mining.anchor) {
				mining.cancel()
				mining = nil
			}
			if mining == nil && (active == nil || newest.Height >= active.anchor.Height+renewAfterBlocks) {
				startMining(newest)
			} else if mining == nil {
				localNode.phase.Store("Identity ready")
			}
		case result := <-results:
			if result.round != mining {
				continue
			}
			mining = nil
			if result.err != nil {
				result.round.cancel()
				log.Printf("ticket mining failed: %v", result.err)
				if active == nil {
					localNode.phase.Store("Mining failed: " + result.err.Error())
				} else {
					localNode.phase.Store("Identity ready · renewal failed, retrying")
				}
				continue
			}
			result.round.self = result.ticket
			previousActive := active
			if previousActive != nil {
				retired = previousActive
			}
			if retired != nil {
				retired.mu.Lock()
				maps.Copy(result.round.peers, retired.peers)
				retired.mu.Unlock()
				retired = nil
			}
			result.round.refreshAnchorWindow(headers)
			active = result.round
			localNode.active.Store(active)
			if previousActive != nil {
				previousActive.cancel()
			}
			if staleDeadline == nil {
				localNode.phase.Store("Identity ready")
			}
			log.Printf("epoch identity %x ready", result.ticket.routingID())
			go localNode.discoverRelayPeers(active, seeds)
		}
	}
}

func windowContainsAnchor(headers []workAnchor, anchor workAnchor) bool {
	for _, candidate := range headers {
		if candidate == anchor {
			return true
		}
	}
	return false
}
