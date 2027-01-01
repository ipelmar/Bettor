package node

import (
	"context"
	"crypto/tls"
	"net"
	"sync/atomic"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/routing"
)

type RelayNode struct {
	chainSource     atomic.Value
	directory       atomic.Pointer[directoryStore]
	receiveCircuits receiveRouteTable
	hops            atomic.Int32
	traffic         atomic.Value
	dial            func(context.Context, string, string) (net.Conn, error)
	host            host.Host
	phase           atomic.Value
	candidates      chan peer.AddrInfo
	active          atomic.Pointer[RelayIdentityRound]
	cert            tls.Certificate
	slots           chan struct{}
	peerStreams     peerStreamLimits
	service         string
	internet        bool
}

// Config binds a relay to its transport and local service. A nil Dial uses TCP.
type Config struct {
	Host         host.Host
	Certificate  tls.Certificate
	Dial         func(context.Context, string, string) (net.Conn, error)
	Service      string
	InternetExit bool
	Directory    routing.ValueStore
}

func New(config Config) *RelayNode {
	if config.Dial == nil {
		config.Dial = (&net.Dialer{}).DialContext
	}
	localNode := &RelayNode{
		host: config.Host, cert: config.Certificate, dial: config.Dial,
		service: config.Service, internet: config.InternetExit,
		slots: make(chan struct{}, 64), candidates: make(chan peer.AddrInfo, 64),
	}
	if config.Directory != nil {
		localNode.directory.Store(&directoryStore{config.Directory})
	}
	return localNode
}

func (localNode *RelayNode) Host() host.Host                  { return localNode.host }
func (localNode *RelayNode) Candidates() <-chan peer.AddrInfo { return localNode.candidates }

func (localNode *RelayNode) ActiveIdentity() *RelayIdentityRound { return localNode.active.Load() }

// PublishIdentity swaps in an already mined ticket. Pass nil to suspend admission.
func (localNode *RelayNode) PublishIdentity(identity *RelayIdentityRound) {
	localNode.active.Store(identity)
}

func (localNode *RelayNode) IdentityPhase() string {
	phase, _ := localNode.phase.Load().(string)
	return phase
}
