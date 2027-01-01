package node

import (
	"bettor/src/internal/chain"
	"bettor/src/internal/randomx"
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
	RenewAfterBlocks   = 15
)

type readHeaderWindow func(context.Context) ([]chain.WorkAnchor, string, error)

type headerPollResult struct {
	anchors []chain.WorkAnchor
	label   string
	err     error
}

type minedIdentity struct {
	round  *RelayIdentityRound
	ticket WorkTicket
	err    error
}

func (localNode *RelayNode) maintainRelayIdentity(ctx context.Context, endpoint string, base WorkTicket, seeds []peer.AddrInfo, hash randomx.HashFunction) {
	source := chain.NewHeaderSource(endpoint, nil)
	defer source.CloseIdleConnections()
	polls := time.NewTicker(headerPollInterval)
	defer polls.Stop()
	miningHash, err := randomx.OpenMining()
	if err != nil {
		localNode.phase.Store("Mining unavailable: " + err.Error())
		return
	}
	localNode.runIdentityMaintenance(ctx, base, seeds, hash, miningHash, source.Window, polls.C, headerOutageGrace)
}

func (localNode *RelayNode) RunIdentityMaintenance(ctx context.Context, base WorkTicket, seeds []peer.AddrInfo, hash randomx.HashFunction, readWindow readHeaderWindow, polls <-chan time.Time, outageGrace time.Duration) {
	localNode.runIdentityMaintenance(ctx, base, seeds, hash, hash, readWindow, polls, outageGrace)
}

func (localNode *RelayNode) runIdentityMaintenance(ctx context.Context, base WorkTicket, seeds []peer.AddrInfo, hash, miningHash randomx.HashFunction, readWindow readHeaderWindow, polls <-chan time.Time, outageGrace time.Duration) {
	var active, mining, retired *RelayIdentityRound
	var trafficContext context.Context
	var stopTraffic context.CancelFunc
	var headers []chain.WorkAnchor
	var staleTimer *time.Timer
	var staleDeadline <-chan time.Time
	stopIdentity := func() {
		localNode.PublishIdentity(nil)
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
	startMining := func(anchor chain.WorkAnchor) {
		if stopTraffic == nil {
			trafficContext, stopTraffic = context.WithCancel(ctx)
		}
		mining = NewIdentityRound(trafficContext, anchor, hash, WorkTicket{})
		mining.trafficContext = trafficContext
		if active == nil {
			localNode.phase.Store(fmt.Sprintf("Mining block %d", anchor.Height))
		} else {
			localNode.phase.Store(fmt.Sprintf("Identity ready · renewing at block %d", anchor.Height))
		}
		go func(round *RelayIdentityRound) {
			ticket, err := MineRelayTicket(round.Context, round.anchor, base, localNode.host.Peerstore().PrivKey(localNode.host.ID()), miningHash)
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
			if active != nil && !active.RefreshAnchorWindow(headers) {
				if active.anchor.Height >= headers[0].Height {
					// The anchor should still be in this window. Treat its removal as a reorg.
					stopIdentity()
				} else {
					// Stop admitting new streams with the expired ticket. Existing
					// traffic uses the separate session context.
					localNode.PublishIdentity(nil)
					active.cancel()
					retired = active
					active = nil
				}
			}
			if mining != nil && !windowContainsAnchor(headers, mining.anchor) {
				mining.cancel()
				mining = nil
			}
			if mining == nil && (active == nil || newest.Height >= active.anchor.Height+RenewAfterBlocks) {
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
				result.round.window = maps.Clone(retired.window)
				if result.round.window == nil {
					result.round.window = map[[32]byte]chain.WorkAnchor{retired.anchor.Anchor: retired.anchor}
				}
				retired.mu.Unlock()
				retired = nil
			}
			result.round.RefreshAnchorWindow(headers)
			active = result.round
			localNode.PublishIdentity(active)
			if previousActive != nil {
				previousActive.cancel()
			}
			if staleDeadline == nil {
				localNode.phase.Store("Identity ready")
			}
			log.Printf("epoch identity %x ready", result.ticket.RoutingID())
			go localNode.DiscoverRelayPeers(active, seeds)
		}
	}
}

func windowContainsAnchor(headers []chain.WorkAnchor, anchor chain.WorkAnchor) bool {
	for _, candidate := range headers {
		if candidate == anchor {
			return true
		}
	}
	return false
}
