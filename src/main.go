package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/libp2p/go-libp2p"
	lc "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

func runBettor() error {
	listen := flag.String("listen", "/ip4/127.0.0.1/tcp/4001", "libp2p TCP listening multiaddress")
	advertise := flag.String("advertise", "", "reachable IP/TCP multiaddress committed to the ticket (defaults to listen)")
	rpcURL := flag.String("monerod", "", "override automatic public Monero RPC with a trusted mainnet RPC URL")
	data := flag.String("data", "", "private node directory (defaults to the Bettor user data directory)")
	bootstrap := flag.String("bootstrap", "", "comma-separated /ip.../tcp/.../p2p/... bootstrap addresses")
	proxy := flag.String("socks", "", "loopback SOCKS5 listen address, e.g. 127.0.0.1:1080")
	service := flag.String("service", "", "TCP endpoint exposed at service.bettor:80 through this relay")
	internet := flag.Bool("exit", false, "accept public Internet exit traffic on TCP ports 80 and 443")
	interactive := flag.Bool("interactive", false, "open the network control panel")
	checkRandomX := flag.Bool("check-randomx", false, "check the installed mining library and exit")
	hops := flag.Int("hops", defaultHops, "circuit hops including the exit (1-8)")
	headersOnly := flag.Bool("follow-headers", false, "follow Monero headers without mining or starting a relay")
	benchmark := flag.Bool("benchmark-mining", false, "measure local RandomX speed and expected ticket time")
	backgroundWorker := flag.Bool("background-worker", false, "run the background node controller")
	stopBackgroundNode := flag.Bool("stop", false, "stop the background node")
	flag.Parse()
	if *headersOnly {
		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancel()
		followHeaders(ctx, *rpcURL)
		return nil
	}
	if *benchmark {
		return benchmarkMining()
	}
	if *checkRandomX {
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
	if !*backgroundWorker && (*interactive || *stopBackgroundNode) {
		return attachToBackgroundNode(*data, *stopBackgroundNode)
	}
	var seeds []peer.AddrInfo
	for _, seedAddress := range strings.Split(*bootstrap, ",") {
		if seedAddress != "" {
			seedPeer, err := peer.AddrInfoFromString(seedAddress)
			if err != nil {
				return err
			}
			seeds = append(seeds, *seedPeer)
		}
	}
	if *advertise == "" {
		*advertise = *listen
	}
	advertisedAddress, err := ma.NewMultiaddr(*advertise)
	if err != nil {
		return err
	}
	advertisedProtocols := advertisedAddress.Protocols()
	if len(advertisedProtocols) != 2 || (advertisedProtocols[0].Code != ma.P_IP4 && advertisedProtocols[0].Code != ma.P_IP6) || advertisedProtocols[1].Code != ma.P_TCP {
		return errors.New("advertise a single IP/TCP address")
	}
	ip, _ := advertisedAddress.ValueForProtocol(advertisedProtocols[0].Code)
	port, _ := advertisedAddress.ValueForProtocol(ma.P_TCP)
	if net.ParseIP(ip).IsUnspecified() || port == "0" {
		return errors.New("set -advertise to a reachable IP and port")
	}
	key, err := loadOrCreateTransportKey(*data)
	if err != nil {
		return err
	}
	transportPrivateKey, _, err := lc.KeyPairFromStdKey(&key)
	if err != nil {
		return err
	}
	transportCertificate, err := createTransportCertificate(key)
	if err != nil {
		return err
	}
	libp2pHost, err := libp2p.New(libp2p.Identity(transportPrivateKey), libp2p.ListenAddrStrings(*listen), libp2p.DisableRelay())
	if err != nil {
		return err
	}
	defer libp2pHost.Close()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	localNode := &relayNode{dial: (&net.Dialer{}).DialContext, host: libp2pHost, cert: transportCertificate, slots: make(chan struct{}, 64), service: *service, internet: *internet}
	if err := localNode.setCircuitHopCount(*hops); err != nil {
		return err
	}
	localNode.candidates = make(chan peer.AddrInfo, 64)
	control := nodeControls{node: localNode, seeds: seeds, proxyAddr: *proxy, ctx: ctx, startWatch: func(ctx context.Context, hash workHashFunction) {
		localNode.maintainRelayIdentity(ctx, *rpcURL, workTicket{Peer: libp2pHost.ID(), Addr: advertisedAddress.String(), Exit: *internet, Service: *service != ""}, seeds, hash)
	}}
	defer control.close()
	log.Printf("bootstrap address %s/p2p/%s", advertisedAddress, libp2pHost.ID())
	if *backgroundWorker {
		return control.serve(filepath.Join(*data, "control", "node.sock"))
	}
	if err := control.setMiningEnabled(true); err != nil {
		return err
	}
	control.setVisibilityEnabled(true)
	if *proxy != "" {
		if err := control.setProxyEnabled(true); err != nil {
			return err
		}
	}
	<-ctx.Done()
	return nil
}
func main() {
	if err := runBettor(); err != nil {
		log.Fatal(err)
	}
}
