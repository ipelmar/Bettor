//go:build !nodht

package main

import (
	"context"
	"log"
	"time"

	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/peer"
	routing "github.com/libp2p/go-libp2p/p2p/discovery/routing"
)

func init() { startDHT = startKademlia }
func startKademlia(parent context.Context, n *relayNode, seeds []peer.AddrInfo) (func(), error) {
	ctx, cancel := context.WithCancel(parent)
	kad, err := dht.New(ctx, n.host, dht.ProtocolPrefix("/bettor"), dht.Mode(dht.ModeServer), dht.BootstrapPeers(seeds...))
	if err != nil {
		cancel()
		return nil, err
	}
	closeDHT := func() { cancel(); kad.Close() }
	if err := kad.Bootstrap(ctx); err != nil {
		closeDHT()
		return nil, err
	}
	rendezvous := routing.NewRoutingDiscovery(kad)
	go func() {
		const group = "bettor/relays/v1"
		var renew time.Time
		for ctx.Err() == nil {
			work, done := context.WithTimeout(ctx, 25*time.Second)
			if time.Now().After(renew) {
				ttl, err := rendezvous.Advertise(work, group)
				if err == nil {
					renew = time.Now().Add(ttl / 2)
				} else if ctx.Err() == nil {
					log.Printf("DHT advertisement: %v", err)
				}
			}
			peers, err := rendezvous.FindPeers(work, group)
			if err == nil {
				for p := range peers {
					n.HandlePeerFound(p)
				}
			}
			done()
			select {
			case <-ctx.Done():
				return
			case <-time.After(30 * time.Second):
			}
		}
	}()
	return closeDHT, nil
}
