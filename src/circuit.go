package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/netip"
	"strconv"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
)

// Adapt the authenticated multiplexed stream to the net.Conn used by TLS.
type streamConn struct{ network.Stream }

func (s streamConn) LocalAddr() net.Addr  { return overlayAddr(s.Conn().LocalPeer().String()) }
func (s streamConn) RemoteAddr() net.Addr { return overlayAddr(s.Conn().RemotePeer().String()) }

type overlayAddr string

func (overlayAddr) Network() string  { return "libp2p" }
func (a overlayAddr) String() string { return string(a) }

func certificate(key ed25519.PrivateKey) (tls.Certificate, error) {
	tmpl := x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().AddDate(1, 0, 0), KeyUsage: x509.KeyUsageDigitalSignature}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, key.Public(), key)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, err
}
func clientLayer(ctx context.Context, conn net.Conn, t ticket) (*tls.Conn, error) {
	pk, err := t.Peer.ExtractPublicKey()
	if err != nil {
		return nil, err
	}
	pin, err := pk.Raw()
	if err != nil {
		return nil, err
	}
	// TLS CertificateVerify authenticates the handshake with this pinned peer key.
	cfg := &tls.Config{MinVersion: tls.VersionTLS13, InsecureSkipVerify: true, VerifyConnection: func(cs tls.ConnectionState) error {
		if len(cs.PeerCertificates) != 1 {
			return errors.New("expected one pinned certificate")
		}
		key, ok := cs.PeerCertificates[0].PublicKey.(ed25519.PublicKey)
		if !ok || !bytes.Equal(key, pin) {
			return errors.New("relay certificate pin mismatch")
		}
		return nil
	}}
	c := tls.Client(conn, cfg)
	return c, c.HandshakeContext(ctx)
}

type hopCommand struct {
	Next        *ticket
	Destination string
}

func (n *node) link(ctx context.Context, r *round, t ticket) (net.Conn, error) {
	if err := n.host.Connect(ctx, address(t)); err != nil {
		return nil, err
	}
	s, err := n.host.NewStream(ctx, t.Peer, relayProtocol)
	if err != nil {
		return nil, err
	}
	s.SetDeadline(time.Now().Add(20 * time.Second))
	if err := send(s, r.self); err != nil {
		s.Reset()
		return nil, err
	}
	return streamConn{s}, nil
}
func pipe(a, b net.Conn) {
	done := make(chan struct{}, 2)
	pump := func(dst, src net.Conn) {
		_, err := io.Copy(dst, src)
		if err != nil {
			a.SetDeadline(time.Now())
			b.SetDeadline(time.Now())
		} else if cw, ok := dst.(interface{ CloseWrite() error }); ok {
			cw.CloseWrite()
		} else {
			dst.Close()
		}
		done <- struct{}{}
	}
	go pump(a, b)
	go pump(b, a)
	<-done
	<-done
}

func (n *node) relay(r *round, s network.Stream) error {
	var caller ticket
	if err := recv(s, &caller); err != nil {
		return err
	}
	if caller.Peer != s.Conn().RemotePeer() {
		return errors.New("relay caller mismatch")
	}
	if err := r.admit(caller); err != nil {
		return err
	}
	layer := tls.Server(streamConn{s}, &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{n.cert}, SessionTicketsDisabled: true})
	defer layer.Close()
	var cmd hopCommand
	if err := recv(layer, &cmd); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(r.Context, 12*time.Second)
	defer cancel()
	var next net.Conn
	var err error
	switch {
	case cmd.Next != nil && cmd.Destination == "":
		if cmd.Next.Peer == caller.Peer {
			return errors.New("adjacent relay repeated")
		}
		if err = r.admit(*cmd.Next); err == nil {
			next, err = n.link(ctx, r, *cmd.Next)
		}
	case cmd.Next == nil && cmd.Destination != "":
		next, err = n.exitDial(ctx, cmd.Destination)
	default:
		return errors.New("invalid hop command")
	}
	if err != nil {
		return err
	}
	defer next.Close()
	stop := context.AfterFunc(r.Context, func() { next.Close() })
	defer stop()
	if err = send(layer, true); err != nil {
		return err
	}
	layer.SetDeadline(time.Time{})
	next.SetDeadline(time.Time{})
	if cmd.Next == nil {
		pipe(&cellConn{Conn: layer}, next)
	} else {
		pipe(layer, next)
	}
	return nil
}

const defaultHops = 3
const maxHops = 8

func (n *node) hopCount() int {
	if hops := n.hops.Load(); hops != 0 {
		return int(hops)
	}
	return defaultHops
}
func (n *node) setHops(hops int) error {
	if hops < 1 || hops > maxHops {
		return fmt.Errorf("choose between 1 and %d hops", maxHops)
	}
	n.hops.Store(int32(hops))
	return nil
}
func choose(near []ticket, service bool, hops int) ([]ticket, error) {
	if hops < 1 || hops > maxHops {
		return nil, errors.New("invalid circuit length")
	}
	if len(near) < hops {
		return nil, fmt.Errorf("need %d verified peers, found %d", hops, len(near))
	}

	// Shuffle without replacement, then reserve one exit-capable identity.
	pool := append([]ticket(nil), near...)
	for i := len(pool) - 1; i > 0; i-- {
		j, err := rand.Int(rand.Reader, big.NewInt(int64(i+1)))
		if err != nil {
			return nil, err
		}
		pool[i], pool[j.Int64()] = pool[j.Int64()], pool[i]
	}
	for i, t := range pool {
		if (service && t.Service) || (!service && t.Exit) {
			path := make([]ticket, hops)
			path[hops-1] = t
			pool = append(pool[:i], pool[i+1:]...)
			copy(path[:hops-1], pool)
			return path, nil
		}
	}
	return nil, errors.New("no verified exit supports this destination")
}
func (n *node) circuit(r *round, dest string) (net.Conn, error) {
	path, err := choose(r.closest(r.self.id()), dest == "service.bettor:80", n.hopCount())
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(r.Context, 30*time.Second)
	defer cancel()
	first, err := n.link(ctx, r, path[0])
	if err != nil {
		return nil, err
	}
	good := false
	defer func() {
		if !good {
			first.Close()
		}
	}()
	deadline, _ := ctx.Deadline()
	first.SetDeadline(deadline)
	conn := first
	for i, t := range path {
		conn, err = clientLayer(ctx, conn, t)
		if err != nil {
			return nil, err
		}
		cmd := hopCommand{Destination: dest}
		if i+1 < len(path) {
			cmd = hopCommand{Next: &path[i+1]}
		}
		if err = send(conn, cmd); err != nil {
			return nil, err
		}
		var ready bool
		if err = recv(conn, &ready); err != nil {
			return nil, err
		}
		if !ready {
			return nil, errors.New("relay refused")
		}
	}
	first.SetDeadline(time.Time{})
	good = true
	return &cellConn{Conn: conn}, nil
}

var special = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"), netip.MustParsePrefix("192.0.0.0/24"), netip.MustParsePrefix("192.0.2.0/24"), netip.MustParsePrefix("192.88.99.0/24"), netip.MustParsePrefix("198.18.0.0/15"), netip.MustParsePrefix("198.51.100.0/24"), netip.MustParsePrefix("203.0.113.0/24"), netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("2001::/23"), netip.MustParsePrefix("2001:db8::/32"), netip.MustParsePrefix("2002::/16"), netip.MustParsePrefix("3fff::/20"),
}

func publicIP(ip netip.Addr) bool {
	ip = ip.Unmap()
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.Is6() && ip.As16()[0]>>5 != 1 {
		return false
	}
	for _, prefix := range special {
		if prefix.Contains(ip) {
			return false
		}
	}
	return true
}
func (n *node) exitDial(ctx context.Context, dest string) (net.Conn, error) {
	dial := n.dial
	if n.service != "" && dest == "service.bettor:80" {
		return dial(ctx, "tcp", n.service)
	}
	host, port, err := net.SplitHostPort(dest)
	if err != nil || !n.internet || len(host) > 253 || (port != "80" && port != "443") {
		return nil, errors.New("destination denied")
	}
	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		return nil, err
	}
	for _, ip := range ips {
		if publicIP(ip) {
			c, err := dial(ctx, "tcp", net.JoinHostPort(ip.String(), port))
			if err == nil {
				return c, nil
			}
		}
	}
	return nil, errors.New("no reachable public address")
}

func socksTarget(c net.Conn) (string, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(c, hdr[:2]); err != nil {
		return "", err
	}
	if hdr[0] != 5 {
		return "", errors.New("expected SOCKS5")
	}
	methods := make([]byte, hdr[1])
	if _, err := io.ReadFull(c, methods); err != nil {
		return "", err
	}
	if !bytes.Contains(methods, []byte{0}) {
		c.Write([]byte{5, 255})
		return "", errors.New("no supported auth method")
	}
	if _, err := c.Write([]byte{5, 0}); err != nil {
		return "", err
	}
	if _, err := io.ReadFull(c, hdr[:]); err != nil {
		return "", err
	}
	if hdr[0] != 5 || hdr[1] != 1 || hdr[2] != 0 {
		return "", errors.New("expected CONNECT")
	}
	var host string
	var size int
	switch hdr[3] {
	case 1:
		size = 4
	case 4:
		size = 16
	case 3:
		if _, err := io.ReadFull(c, hdr[:1]); err != nil {
			return "", err
		}
		size = int(hdr[0])
	default:
		return "", errors.New("unknown address type")
	}
	b := make([]byte, size)
	if _, err := io.ReadFull(c, b); err != nil {
		return "", err
	}
	if hdr[3] == 3 {
		host = string(b)
	} else {
		host = net.IP(b).String()
	}
	if _, err := io.ReadFull(c, hdr[:2]); err != nil {
		return "", err
	}
	return net.JoinHostPort(host, strconv.Itoa(int(hdr[0])*256+int(hdr[1]))), nil
}
func (n *node) socks(c net.Conn) { n.serveSOCKS(context.Background(), c) }
func (n *node) serveSOCKS(ctx context.Context, c net.Conn) {
	defer c.Close()
	c.SetDeadline(time.Now().Add(40 * time.Second))
	dest, err := socksTarget(c)
	if err != nil {
		return
	}
	response := []byte{5, 1, 0, 1, 0, 0, 0, 0, 0, 0}
	r := n.active.Load()
	if r == nil {
		n.traffic.Store("Waiting for identity")
		c.Write(response)
		return
	}
	conn, err := n.circuit(r, dest)
	if err != nil {
		n.traffic.Store(err.Error())
		c.Write(response)
		return
	}
	defer conn.Close()
	stopProxy := context.AfterFunc(ctx, func() { conn.Close() })
	defer stopProxy()
	n.traffic.Store("Circuit connected")
	stop := context.AfterFunc(r.Context, func() { c.Close(); conn.Close() })
	defer stop()
	response[1] = 0
	if _, err = c.Write(response); err != nil {
		return
	}
	c.SetDeadline(time.Time{})
	pipe(c, conn)
}
