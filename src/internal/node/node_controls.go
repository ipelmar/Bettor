package node

import (
	"bettor/src/internal/randomx"
	"context"
	"errors"
	"fmt"
	"log"
	"net"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/p2p/discovery/mdns"
)

type NodeControls struct {
	node       *RelayNode
	ctx        context.Context
	startWatch func(context.Context, randomx.HashFunction)
	loadWork   func() (randomx.HashFunction, error)
	hash       randomx.HashFunction
	stopMining context.CancelFunc
	minerDone  chan struct{}
	proxyAddr  string
	listener   net.Listener
	stopProxy  context.CancelFunc
	lan        mdns.Service
	advertised bool
	seeds      []peer.AddrInfo
	stopDHT    func()
}

func (n *RelayNode) HandlePeerFound(p peer.AddrInfo) {
	if p.ID == n.host.ID() {
		return
	}
	select {
	case n.candidates <- p:
	default:
	}
}
func (p *NodeControls) setMiningEnabled(on bool) error {
	if on == (p.stopMining != nil) {
		return nil
	}
	if !on {
		p.stopMining()
		<-p.minerDone
		p.stopMining = nil
		return nil
	}
	if p.hash == nil {
		hash, err := p.loadWork()
		if err != nil {
			return fmt.Errorf("RandomX: %w", err)
		}
		p.hash = hash
	}
	ctx, cancel := context.WithCancel(p.ctx)
	p.stopMining = cancel
	p.minerDone = make(chan struct{})
	p.node.phase.Store("Reading Monero headers")
	go func() { defer close(p.minerDone); p.startWatch(ctx, p.hash) }()
	return nil
}
func (p *NodeControls) setVisibilityEnabled(on bool) {
	if on == p.advertised {
		return
	}
	n := p.node
	p.advertised = on
	if !on {
		n.SetStreamHandlers(false)
		if p.stopDHT != nil {
			p.stopDHT()
			p.stopDHT = nil
		}
		if p.lan != nil {
			p.lan.Close()
			p.lan = nil
		}
		return
	}
	n.SetStreamHandlers(true)
	lan := mdns.NewMdnsService(n.host, "_bettor._udp", n)
	if err := lan.Start(); err != nil {
		lan.Close()
		log.Printf("LAN discovery unavailable: %v", err)
	} else {
		p.lan = lan
	}
	if startDHT != nil {
		stop, err := startDHT(p.ctx, n, p.seeds)
		if err != nil {
			log.Printf("DHT unavailable: %v", err)
		} else {
			p.stopDHT = stop
		}
	}
}

var startDHT func(context.Context, *RelayNode, []peer.AddrInfo) (func(), error)

func (p *NodeControls) setProxyEnabled(on bool) error {
	if on == (p.listener != nil) {
		return nil
	}
	if !on {
		p.stopProxy()
		p.listener.Close()
		p.listener = nil
		return nil
	}
	addr := p.proxyAddr
	if addr == "" {
		addr = "127.0.0.1:1080"
	}
	ip, _, err := net.SplitHostPort(addr)
	if err != nil || !net.ParseIP(ip).IsLoopback() {
		return errors.New("SOCKS requires a loopback IP")
	}
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(p.ctx)
	p.stopProxy = cancel
	p.listener = l
	go func() {
		slots := make(chan struct{}, 64)
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			select {
			case slots <- struct{}{}:
				go func() {
					defer func() { <-slots }()
					stop := context.AfterFunc(ctx, func() { c.Close() })
					defer stop()
					p.node.ServeSOCKS(ctx, c)
				}()
			default:
				c.Close()
			}
		}
	}()
	return nil
}
func (p *NodeControls) Close() {
	p.setProxyEnabled(false)
	p.setVisibilityEnabled(false)
	p.setMiningEnabled(false)
}

// SetStreamHandlers toggles the relay and lookup protocols on the local host.
func (n *RelayNode) SetStreamHandlers(enabled bool) {
	if !enabled {
		n.host.RemoveStreamHandler(lookupProtocol)
		n.host.RemoveStreamHandler(relayProtocol)
		return
	}
	n.host.SetStreamHandler(lookupProtocol, func(s network.Stream) { n.handleAuthenticatedStream(s, n.handlePeerLookup) })
	n.host.SetStreamHandler(relayProtocol, func(s network.Stream) { n.handleAuthenticatedStream(s, n.handleRelayStream) })
}

type ControlConfig struct {
	Seeds         []peer.AddrInfo
	ProxyAddress  string
	WatchIdentity func(context.Context, randomx.HashFunction)
	LoadWork      func() (randomx.HashFunction, error)
}

func NewControls(ctx context.Context, node *RelayNode, config ControlConfig) *NodeControls {
	if config.LoadWork == nil {
		config.LoadWork = randomx.Open
	}
	return &NodeControls{ctx: ctx, node: node, seeds: config.Seeds, proxyAddr: config.ProxyAddress, startWatch: config.WatchIdentity, loadWork: config.LoadWork}
}
