package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

func (localNode *relayNode) maintainRelayIdentity(ctx context.Context, endpoint string, base workTicket, seeds []peer.AddrInfo, hash workHashFunction) {
	var running *relayIdentityRound
	stop := func() {
		localNode.active.Store(nil)
		if running != nil {
			running.cancel()
			running = nil
		}
	}
	defer stop()
	type mined struct {
		miningRound *relayIdentityRound
		relayTicket workTicket
		err         error
	}
	results := make(chan mined)
	source := newHeaderSource(endpoint)
	defer source.client.CloseIdleConnections()
	poll := func() {
		deadline, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		headers, label, err := source.window(deadline)
		localNode.chainSource.Store(label)
		if err != nil {
			stop()
			localNode.phase.Store("Chain unavailable: " + err.Error())
			log.Printf("chain unavailable: %v", err)
			return
		}
		if running != nil && running.refreshAnchorWindow(headers) {
			return
		}
		stop()
		anchor := headers[len(headers)-1]
		roundContext, cancelRound := context.WithCancel(ctx)
		running = &relayIdentityRound{Context: roundContext, cancel: cancelRound, anchor: anchor, hash: hash, peers: make(map[peer.ID]workTicket)}
		running.refreshAnchorWindow(headers)
		localNode.phase.Store(fmt.Sprintf("Mining block %d", anchor.Height))
		log.Printf("mining anchor %d %x", anchor.Height, anchor.Anchor)
		go func(miningRound *relayIdentityRound) {
			relayTicket, err := mineRelayTicket(miningRound.Context, miningRound.anchor, base, localNode.host.Peerstore().PrivKey(localNode.host.ID()), hash)
			select {
			case results <- mined{miningRound, relayTicket, err}:
			case <-miningRound.Done():
			}
		}(running)
	}
	poll()
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			poll()
		case result := <-results:
			if result.miningRound != running {
				continue
			}
			if result.err != nil {
				localNode.phase.Store(result.err.Error())
				log.Print(result.err)
				stop()
				continue
			}
			localNode.phase.Store("Identity ready")
			running.self = result.relayTicket
			localNode.active.Store(running)
			log.Printf("epoch identity %x ready", result.relayTicket.routingID())
			go localNode.discoverRelayPeers(running, seeds)
		}
	}
}
