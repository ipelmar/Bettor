package node

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"bettor/src/internal/wire"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

const lookupProtocol = "/bettor/find/2"

type peerLookupRequest struct {
	Caller WorkTicket
	Target [32]byte
}
type peerLookupResponse struct {
	Owner WorkTicket
	Near  []WorkTicket
}

func (localNode *RelayNode) handleAuthenticatedStream(stream network.Stream, handler func(*RelayIdentityRound, network.Stream) error) {
	select {
	case localNode.slots <- struct{}{}:
		defer func() { <-localNode.slots }()
	default:
		stream.Reset()
		return
	}
	remote := stream.Conn().RemotePeer()
	if !localNode.peerStreams.acquire(remote) {
		stream.Reset()
		return
	}
	defer localNode.peerStreams.release(remote)
	identityRound := localNode.active.Load()
	if identityRound == nil {
		stream.Reset()
		return
	}
	writeContext, stopWrites := context.WithCancel(identityRound.circuitContext())
	defer stopWrites()
	stream = &scheduledRelayStream{Stream: stream, context: writeContext, writers: localNode.peerStreams.writerQueue(remote)}
	stop := context.AfterFunc(identityRound.circuitContext(), func() { stream.Reset() })
	defer stop()
	stream.SetDeadline(time.Now().Add(20 * time.Second))
	if err := handler(identityRound, stream); err != nil {
		stream.Reset()
	} else {
		stream.Close()
	}
}
func (localNode *RelayNode) handlePeerLookup(identityRound *RelayIdentityRound, stream network.Stream) error {
	var request peerLookupRequest
	if err := wire.ReadFrame(stream, &request); err != nil {
		return err
	}
	if request.Caller.Peer != stream.Conn().RemotePeer() {
		return errors.New("caller mismatch")
	}
	if err := identityRound.AdmitVerifiedRelay(request.Caller); err != nil {
		return err
	}
	return wire.WriteFrame(stream, peerLookupResponse{identityRound.self, identityRound.ClosestRelayTickets(request.Target)})
}
func TicketPeerAddress(relayTicket WorkTicket) peer.AddrInfo {
	return peer.AddrInfo{ID: relayTicket.Peer, Addrs: []ma.Multiaddr{ma.StringCast(relayTicket.Addr)}}
}
func (localNode *RelayNode) QueryRelayPeers(identityRound *RelayIdentityRound, remotePeer peer.AddrInfo, target [32]byte) error {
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
	if err = identityRound.AdmitVerifiedRelay(response.Owner); err != nil {
		return err
	}
	for _, relayTicket := range response.Near {
		if relayTicket.Peer != identityRound.self.Peer {
			if err = identityRound.AdmitVerifiedRelay(relayTicket); err != nil {
				return err
			}
		}
	}
	return nil
}
func (localNode *RelayNode) DiscoverRelayPeers(identityRound *RelayIdentityRound, seeds []peer.AddrInfo) {
	for identityRound.Err() == nil {
		target := identityRound.self.RoutingID()
		seen := map[peer.ID]bool{}
		queryBatch := func(peers []peer.AddrInfo) {
			var workers sync.WaitGroup
			for _, remotePeer := range peers {
				workers.Go(func() {
					if identityRound.Err() == nil {
						if err := localNode.QueryRelayPeers(identityRound, remotePeer, target); err != nil && identityRound.Err() == nil {
							log.Printf("discovery %s: %v", remotePeer.ID, err)
						}
					}
				})
			}
			workers.Wait()
		}
		queued := make([]peer.AddrInfo, 0, 3)
		queries := 0
		for _, remotePeer := range seeds {
			if queries >= 100 || identityRound.Err() != nil {
				break
			}
			if remotePeer.ID == identityRound.self.Peer || seen[remotePeer.ID] {
				continue
			}
			seen[remotePeer.ID] = true
			queries++
			queued = append(queued, remotePeer)
			if len(queued) == 3 {
				queryBatch(queued)
				queued = queued[:0]
			}
		}
		if len(queued) > 0 {
			queryBatch(queued)
		}
		for queries < 100 && identityRound.Err() == nil {
			queued = queued[:0]
			for _, ticket := range identityRound.ClosestRelayTickets(target) {
				if seen[ticket.Peer] || ticket.Peer == identityRound.self.Peer {
					continue
				}
				seen[ticket.Peer] = true
				queries++
				queued = append(queued, TicketPeerAddress(ticket))
				if len(queued) == 3 || queries == 100 {
					break
				}
			}
			if len(queued) == 0 {
				break
			}
			queryBatch(queued)
		}
		select {
		case <-identityRound.Done():
			return
		case remotePeer := <-localNode.candidates:
			_ = localNode.QueryRelayPeers(identityRound, remotePeer, target)
		case <-time.After(30 * time.Second):
		}
	}
}
