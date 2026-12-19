package main

import (
	"context"
	"crypto/ed25519"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"

	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/libp2p/go-libp2p"
	lc "github.com/libp2p/go-libp2p/core/crypto"

	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

func loadKey(dir string) (ed25519.PrivateKey, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, "transport.seed")
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		b = randBytes(ed25519.SeedSize)
		f, err := os.CreateTemp(dir, ".seed-")
		if err != nil {
			return nil, err
		}
		defer os.Remove(f.Name())
		_, err = f.Write(b)
		closeErr := f.Close()
		if err != nil {
			return nil, err
		}
		if closeErr != nil {
			return nil, closeErr
		}
		if err = os.Link(f.Name(), path); errors.Is(err, os.ErrExist) {
			return loadKey(dir)
		} else if err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	if len(b) != ed25519.SeedSize {
		return nil, errors.New("invalid transport.seed")
	}
	return ed25519.NewKeyFromSeed(b), nil
}

func (n *node) watch(ctx context.Context, endpoint string, base ticket, seeds []peer.AddrInfo, hash workHash) {
	var running *round
	stop := func() {
		n.active.Store(nil)
		if running != nil {
			running.cancel()
			running = nil
		}
	}
	defer stop()
	type mined struct {
		r   *round
		t   ticket
		err error
	}
	results := make(chan mined)
	source := newHeaderSource(endpoint)
	defer source.client.CloseIdleConnections()
	poll := func() {
		deadline, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		w, label, err := source.window(deadline)
		n.chainSource.Store(label)
		if err != nil {
			stop()
			n.phase.Store("Chain unavailable: " + err.Error())
			log.Printf("chain unavailable: %v", err)
			return
		}
		if running != nil && running.refresh(w) {
			return
		}
		stop()
		e := w[len(w)-1]
		c, cancelRound := context.WithCancel(ctx)
		running = &round{Context: c, cancel: cancelRound, e: e, hash: hash, peers: make(map[peer.ID]ticket)}
		running.refresh(w)
		n.phase.Store(fmt.Sprintf("Mining block %d", e.Height))
		log.Printf("mining anchor %d %x", e.Height, e.Anchor)
		go func(r *round) {
			t, err := mine(r.Context, r.e, base, n.host.Peerstore().PrivKey(n.host.ID()), hash)
			select {
			case results <- mined{r, t, err}:
			case <-r.Done():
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
		case m := <-results:
			if m.r != running {
				continue
			}
			if m.err != nil {
				n.phase.Store(m.err.Error())
				log.Print(m.err)
				stop()
				continue
			}
			n.phase.Store("Identity ready")
			running.self = m.t
			n.active.Store(running)
			log.Printf("epoch identity %x ready", m.t.id())
			go n.discover(running, seeds)
		}
	}
}

func run() error {
	listen := flag.String("listen", "/ip4/127.0.0.1/tcp/4001", "libp2p TCP listening multiaddress")
	advertise := flag.String("advertise", "", "reachable IP/TCP multiaddress committed to the ticket (defaults to listen)")
	rpcURL := flag.String("monerod", "", "override automatic public Monero RPC with a trusted mainnet RPC URL")
	data := flag.String("data", "", "private node directory (defaults to the Bettor user data directory)")
	bootstrap := flag.String("bootstrap", "", "comma-separated /ip.../tcp/.../p2p/... bootstrap addresses")
	proxy := flag.String("socks", "", "loopback SOCKS5 listen address, e.g. 127.0.0.1:1080")
	service := flag.String("service", "", "TCP endpoint exposed at service.bettor:80 through this relay")
	internet := flag.Bool("exit", false, "accept public Internet exit traffic on TCP ports 80 and 443")
	interactive := flag.Bool("interactive", false, "open the network control panel")
	checkRX := flag.Bool("check-randomx", false, "check the installed mining library and exit")
	hops := flag.Int("hops", defaultHops, "circuit hops including the exit (1-8)")
	follow := flag.Bool("follow-headers", false, "follow Monero headers without mining or starting a relay")
	bench := flag.Bool("benchmark-mining", false, "measure local RandomX speed and expected ticket time")
	worker := flag.Bool("background-worker", false, "run the background node controller")
	shutdown := flag.Bool("stop", false, "stop the background node")
	flag.Parse()
	if *follow {
		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancel()
		followHeaders(ctx, *rpcURL)
		return nil
	}
	if *bench {
		return benchmarkMining()
	}
	if *checkRX {
		_, err := openRandomX()
		return err
	}
	if len(os.Args) == 1 {
		*interactive = true
	}
	if *data == "" {
		root := os.Getenv("XDG_DATA_HOME")
		if !filepath.IsAbs(root) {
			home, err := os.UserHomeDir()
			if err != nil {
				return err
			}
			root = filepath.Join(home, ".local", "share")
		}
		*data = filepath.Join(root, "bettor")
	}
	if !*worker && (*interactive || *shutdown) {
		return attach(*data, *shutdown)
	}
	var seeds []peer.AddrInfo
	for _, s := range strings.Split(*bootstrap, ",") {
		if s != "" {
			p, err := peer.AddrInfoFromString(s)
			if err != nil {
				return err
			}
			seeds = append(seeds, *p)
		}
	}
	if *advertise == "" {
		*advertise = *listen
	}
	addr, err := ma.NewMultiaddr(*advertise)
	if err != nil {
		return err
	}
	ps := addr.Protocols()
	if len(ps) != 2 || (ps[0].Code != ma.P_IP4 && ps[0].Code != ma.P_IP6) || ps[1].Code != ma.P_TCP {
		return errors.New("advertise a single IP/TCP address")
	}
	ip, _ := addr.ValueForProtocol(ps[0].Code)
	port, _ := addr.ValueForProtocol(ma.P_TCP)
	if net.ParseIP(ip).IsUnspecified() || port == "0" {
		return errors.New("set -advertise to a reachable IP and port")
	}
	key, err := loadKey(*data)
	if err != nil {
		return err
	}
	priv, _, err := lc.KeyPairFromStdKey(&key)
	if err != nil {
		return err
	}
	cert, err := certificate(key)
	if err != nil {
		return err
	}
	h, err := libp2p.New(libp2p.Identity(priv), libp2p.ListenAddrStrings(*listen), libp2p.DisableRelay())
	if err != nil {
		return err
	}
	defer h.Close()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	n := &node{dial: (&net.Dialer{}).DialContext, host: h, cert: cert, slots: make(chan struct{}, 64), service: *service, internet: *internet}
	if err := n.setHops(*hops); err != nil {
		return err
	}
	n.candidates = make(chan peer.AddrInfo, 64)
	control := panel{node: n, seeds: seeds, proxyAddr: *proxy, ctx: ctx, startWatch: func(ctx context.Context, hash workHash) {
		n.watch(ctx, *rpcURL, ticket{Peer: h.ID(), Addr: addr.String(), Exit: *internet, Service: *service != ""}, seeds, hash)
	}}
	defer control.close()
	log.Printf("bootstrap address %s/p2p/%s", addr, h.ID())
	if *worker {
		return control.serve(filepath.Join(*data, "control", "node.sock"))
	}
	if err := control.mining(true); err != nil {
		return err
	}
	control.visibility(true)
	if *proxy != "" {
		if err := control.proxy(true); err != nil {
			return err
		}
	}
	<-ctx.Done()
	return nil
}
func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
