package node

import (
	"bettor/src/internal/randomx"
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"path/filepath"
	"strings"

	"github.com/libp2p/go-libp2p"
	lc "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

type WorkerConfig struct {
	CircuitLimit                                                        int
	Listen, Advertise, DataDirectory, Bootstrap, Proxy, RPCURL, Service string
	InternetExit, Background                                            bool
	Hops                                                                int
	RunRelaytor                                                         func(context.Context, *RelayNode) error
}

// RunWorker hosts the overlay and, in background mode, its local control socket.
func RunWorker(ctx context.Context, config WorkerConfig) error {
	var seeds []peer.AddrInfo
	for _, seedAddress := range strings.Split(config.Bootstrap, ",") {
		if seedAddress != "" {
			seedPeer, err := peer.AddrInfoFromString(seedAddress)
			if err != nil {
				return err
			}
			seeds = append(seeds, *seedPeer)
		}
	}
	if config.Advertise == "" {
		config.Advertise = config.Listen
	}
	advertisedAddress, err := ma.NewMultiaddr(config.Advertise)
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
	key, err := loadOrCreateTransportKey(config.DataDirectory)
	if err != nil {
		return err
	}
	transportPrivateKey, _, err := lc.KeyPairFromStdKey(&key)
	if err != nil {
		return err
	}
	transportCertificate, err := CreateTransportCertificate(key)
	if err != nil {
		return err
	}
	libp2pHost, err := libp2p.New(libp2p.Identity(transportPrivateKey), libp2p.ListenAddrStrings(config.Listen), libp2p.DisableRelay())
	if err != nil {
		return err
	}
	defer libp2pHost.Close()
	localNode := New(Config{Host: libp2pHost, Certificate: transportCertificate, Service: config.Service, InternetExit: config.InternetExit})
	if err := localNode.SetCircuitHopCount(config.Hops); err != nil {
		return err
	}
	control := NewControls(ctx, localNode, ControlConfig{Seeds: seeds, ProxyAddress: config.Proxy, WatchIdentity: func(ctx context.Context, hash randomx.HashFunction) {
		localNode.maintainRelayIdentity(ctx, config.RPCURL, WorkTicket{Peer: libp2pHost.ID(), Addr: advertisedAddress.String(), Exit: config.InternetExit, Service: config.Service != ""}, seeds, hash)
	}})
	defer control.Close()
	stopCircuitAPI, err := localNode.startCircuitAPI(ctx, config.DataDirectory, config.CircuitLimit)
	if err != nil {
		return fmt.Errorf("start Bettor circuit API: %w", err)
	}
	defer stopCircuitAPI()
	log.Printf("bootstrap address %s/p2p/%s", advertisedAddress, libp2pHost.ID())
	if config.Background {
		return control.serve(filepath.Join(config.DataDirectory, "control", "node.sock"))
	}
	if err := control.setMiningEnabled(true); err != nil {
		return err
	}
	control.setVisibilityEnabled(true)
	if config.Proxy != "" {
		if err := control.setProxyEnabled(true); err != nil {
			return err
		}
	}
	if config.RunRelaytor != nil {
		return config.RunRelaytor(ctx, localNode)
	}
	<-ctx.Done()
	return nil
}
