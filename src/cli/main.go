package cli

import (
	"bettor/src/internal/chain"
	"bettor/src/internal/circuitapi"
	"bettor/src/internal/node"
	"bettor/src/internal/randomx"

	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
)

func Run() error {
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
	circuitLimit := flag.Int("max-circuits", circuitapi.DefaultCircuitLimit, "maximum concurrent local circuit API streams (1–512)")
	hops := flag.Int("hops", node.DefaultHops, "circuit hops including the exit (1-8)")
	headersOnly := flag.Bool("follow-headers", false, "follow Monero headers without mining or starting a relay")
	benchmark := flag.Bool("benchmark-mining", false, "measure local RandomX speed and expected ticket time")
	backgroundWorker := flag.Bool("background-worker", false, "run the background node controller")
	stopBackgroundNode := flag.Bool("stop", false, "stop the background node")
	relaytorID := flag.Bool("relaytor-id", false, "print this node's Relaytor contact ID")
	relaytorInvite := flag.String("relaytor-invite", "", "create a private invite for a contact ID")
	relaytorListen := flag.String("relaytor-listen", "", "publish a live offer using an invite file")
	relaytorJoin := flag.String("relaytor-join", "", "watch for and join an offer using an invite file")
	flag.Parse()
	if *circuitLimit < 1 || *circuitLimit > circuitapi.MaxCircuitLimit {
		return fmt.Errorf("-max-circuits must be between 1 and %d", circuitapi.MaxCircuitLimit)
	}
	if *headersOnly {
		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancel()
		followHeaders(ctx, *rpcURL)
		return nil
	}
	if *benchmark {
		hashRate, err := randomx.BenchmarkHashRate()
		if err != nil {
			return err
		}
		fmt.Printf("%.1f H/s; expected time per ticket %.1f minutes (difficulty %d)\n", hashRate, float64(chain.TicketDifficulty)/hashRate/60, chain.TicketDifficulty)
		return nil
	}
	if *checkRandomX {
		_, err := randomx.Open()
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
	runRelaytor, handled, err := configureRelaytor(*data, *relaytorID, *relaytorInvite, *relaytorListen, *relaytorJoin)
	if err != nil || handled {
		return err
	}
	if runRelaytor != nil && (*interactive || *backgroundWorker || *stopBackgroundNode) {
		return fmt.Errorf("Relaytor chat requires a foreground worker")
	}
	if !*backgroundWorker && (*interactive || *stopBackgroundNode) {
		return attachToBackgroundNode(*data, *stopBackgroundNode)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	return node.RunWorker(ctx, node.WorkerConfig{
		Listen: *listen, Advertise: *advertise, DataDirectory: *data,
		Bootstrap: *bootstrap, Proxy: *proxy, RPCURL: *rpcURL, Service: *service,
		CircuitLimit: *circuitLimit, InternetExit: *internet, Background: *backgroundWorker, Hops: *hops, RunRelaytor: runRelaytor,
	})
}
