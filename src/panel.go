package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/p2p/discovery/mdns"
	socksproxy "golang.org/x/net/proxy"
)

type panel struct {
	node       *node
	ctx        context.Context
	startWatch func(context.Context, workHash)
	hash       workHash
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

func (n *node) HandlePeerFound(p peer.AddrInfo) {
	if p.ID == n.host.ID() {
		return
	}
	select {
	case n.candidates <- p:
	default:
	}
}
func (p *panel) mining(on bool) error {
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
		hash, err := openRandomX()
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
func (p *panel) visibility(on bool) {
	if on == p.advertised {
		return
	}
	n := p.node
	p.advertised = on
	if !on {
		n.host.RemoveStreamHandler(lookupProtocol)
		n.host.RemoveStreamHandler(relayProtocol)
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
	n.host.SetStreamHandler(lookupProtocol, func(s network.Stream) { n.handle(s, n.lookup) })
	n.host.SetStreamHandler(relayProtocol, func(s network.Stream) { n.handle(s, n.relay) })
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

var startDHT func(context.Context, *node, []peer.AddrInfo) (func(), error)

func (p *panel) proxy(on bool) error {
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
					p.node.serveSOCKS(ctx, c)
				}()
			default:
				c.Close()
			}
		}
	}()
	return nil
}
func (p *panel) close() { p.proxy(false); p.visibility(false); p.mining(false) }
func probeSOCKS(parent context.Context, proxyAddr, target string) error {
	if _, _, err := net.SplitHostPort(target); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, 35*time.Second)
	defer cancel()
	d, err := socksproxy.SOCKS5("tcp", proxyAddr, nil, &net.Dialer{})
	if err != nil {
		return err
	}
	c, err := d.(socksproxy.ContextDialer).DialContext(ctx, "tcp", target)
	if err == nil {
		c.Close()
	}
	return err
}
func (p *console) runLines() error {
	fmt.Println("BETTOR  /  NETWORK CONSOLE\n[m] Mining & identity   [v] Network visibility   [p] SOCKS port\n[check HOST:PORT] Open a circuit   [h N] Circuit hops   [s] Status   [q] Detach\nEnter a command and press Return.")
	commands := make(chan string)
	go func() {
		defer close(commands)
		scanner := bufio.NewScanner(os.Stdin)
		for scanner.Scan() {
			select {
			case commands <- scanner.Text():
			case <-p.ctx.Done():
				return
			}
		}
	}()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	previous := ""
	for {
		if err := p.request("status", 0); err != nil {
			return err
		}
		if status := fmt.Sprintf("Identity %s | Visible %t | Verified peers %d | Web exits %d | SOCKS %s | Last circuit %s | Hops %d", p.state.Phase, p.state.Visible, p.state.Peers, p.state.Exits, p.state.Proxy, p.state.Traffic, p.state.Hops); status != previous {
			fmt.Println(status)
			previous = status
		}
		select {
		case <-p.ctx.Done():
			return nil
		case <-ticker.C:
		case line, ok := <-commands:
			if !ok {
				return nil
			}
			args := strings.Fields(line)
			if len(args) == 0 {
				continue
			}
			var err error
			switch args[0] {
			case "h":
				if len(args) != 2 {
					err = errors.New("use h NUMBER")
				} else {
					var hops int
					hops, err = strconv.Atoi(args[1])
					if err == nil {
						err = p.request("h", hops)
					}
				}
			case "m":
				err = p.request("m", 0)
			case "v":
				err = p.request("v", 0)
			case "p":
				err = p.request("p", 0)
			case "s":
				previous = ""
			case "q":
				return nil
			case "check":
				if len(args) != 2 {
					err = errors.New("use check HOST:PORT")
				} else {
					if p.state.Proxy == "" {
						err = errors.New("turn on SOCKS first")
					} else {
						err = probeSOCKS(p.ctx, p.state.Proxy, args[1])
					}
					if err == nil {
						fmt.Println("Circuit connected")
					}
				}
			default:
				err = errors.New("use m, v, p, s, check HOST:PORT or q")
			}
			if err != nil {
				fmt.Println("Unavailable:", err)
			}
		}
	}
}
