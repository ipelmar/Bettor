package main

import (
	"context"
	"crypto/tls"
	"net"
	"sync/atomic"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
)

type relayNode struct {
	chainSource atomic.Value
	hops        atomic.Int32
	traffic     atomic.Value
	dial        func(context.Context, string, string) (net.Conn, error)
	host        host.Host
	phase       atomic.Value
	candidates  chan peer.AddrInfo
	active      atomic.Pointer[relayIdentityRound]
	cert        tls.Certificate
	slots       chan struct{}
	service     string
	internet    bool
}
