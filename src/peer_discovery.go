package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"bettor/src/internal/wire"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

const lookupProtocol = "/bettor/find/2"

type peerLookupRequest struct {
	Caller workTicket
	Target [32]byte
}
type peerLookupResponse struct {
	Owner workTicket
	Near  []workTicket
}

func (localNode *relayNode) handleAuthenticatedStream(stream network.Stream, handler func(*relayIdentityRound, network.Stream) error) {
	select {
	case localNode.slots <- struct{}{}:
		defer func() { <-localNode.slots }()
	default:
		stream.Reset()
		return
	}
	identityRound := localNode.active.Load()
	if identityRound == nil {
		stream.Reset()
		return
	}
	stop := context.AfterFunc(identityRound.circuitContext(), func() { stream.Reset() })
	defer stop()
	stream.SetDeadline(time.Now().Add(20 * time.Second))
	if err := handler(identityRound, stream); err != nil {
		stream.Reset()
	} else {
		stream.Close()
	}
}
func (localNode *relayNode) handlePeerLookup(identityRound *relayIdentityRound, stream network.Stream) error {
	var request peerLookupRequest
	if err := wire.ReadFrame(stream, &request); err != nil {
		return err
	}
	if request.Caller.Peer != stream.Conn().RemotePeer() {
		return errors.New("caller mismatch")
	}
	if err := identityRound.admitVerifiedRelay(request.Caller); err != nil {
		return err
	}
	return wire.WriteFrame(stream, peerLookupResponse{identityRound.self, identityRound.closestRelayTickets(request.Target)})
}
func ticketPeerAddress(relayTicket workTicket) peer.AddrInfo {
	return peer.AddrInfo{ID: relayTicket.Peer, Addrs: []ma.Multiaddr{ma.StringCast(relayTicket.Addr)}}
}
func (localNode *relayNode) queryRelayPeers(identityRound *relayIdentityRound, remotePeer peer.AddrInfo, target [32]byte) error {
	ctx, cancel := context.WithTimeout(identityRound.Context, 12*time.Second)
	defer cancel()
	if err := localNode.host.Connect(ctx, remotePeer); err != nil {
		return err
	}
	stream, err := localNode.host.NewStream(ctx, remotePeer.ID, lookupProtocol)
	if err != nil {
		return err
	}
	defer stream.Close()
	deadline, _ := ctx.Deadline()
	stream.SetDeadline(deadline)
	if err = wire.WriteFrame(stream, peerLookupRequest{identityRound.self, target}); err != nil {
		return err
	}
	var response peerLookupResponse
	if err = wire.ReadFrame(stream, &response); err != nil {
		return err
	}
	if response.Owner.Peer != remotePeer.ID || len(response.Near) > maxLookupPeers {
		return fmt.Errorf("invalid FIND response from %s", remotePeer.ID)
	}
	if err = identityRound.admitVerifiedRelay(response.Owner); err != nil {
		return err
	}
	for _, relayTicket := range response.Near {
		if relayTicket.Peer != identityRound.self.Peer {
			if err = identityRound.admitVerifiedRelay(relayTicket); err != nil {
				return err
			}
		}
	}
	return nil
}
func (localNode *relayNode) discoverRelayPeers(identityRound *relayIdentityRound, seeds []peer.AddrInfo) {
	for identityRound.Err() == nil {
		target := identityRound.self.routingID()
		seen := map[peer.ID]bool{}
		for _, remotePeer := range seeds {
			if remotePeer.ID != identityRound.self.Peer {
				if err := localNode.queryRelayPeers(identityRound, remotePeer, target); err != nil && identityRound.Err() == nil {
					log.Printf("bootstrap %s: %v", remotePeer.ID, err)
				}
				seen[remotePeer.ID] = true
			}
		}
		for queries := 0; queries < 100 && identityRound.Err() == nil; queries++ {
			var next *workTicket
			for _, relayTicket := range identityRound.closestRelayTickets(target) {
				if !seen[relayTicket.Peer] {
					next = &relayTicket
					break
				}
			}
			if next == nil {
				break
			}
			seen[next.Peer] = true
			_ = localNode.queryRelayPeers(identityRound, ticketPeerAddress(*next), target)
		}
		select {
		case <-identityRound.Done():
			return
		case remotePeer := <-localNode.candidates:
			_ = localNode.queryRelayPeers(identityRound, remotePeer, target)
		case <-time.After(30 * time.Second):
		}
	}
}
