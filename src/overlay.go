package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"

	ma "github.com/multiformats/go-multiaddr"
)

const lookupProtocol = "/bettor/find/2"
const relayProtocol = "/bettor/onion/2"
const k = 50

type round struct {
	context.Context
	cancel context.CancelFunc
	e      epoch
	self   ticket
	hash   workHash
	mu     sync.Mutex
	window map[[32]byte]epoch
	peers  map[peer.ID]ticket
}
type node struct {
	chainSource atomic.Value
	hops        atomic.Int32
	traffic     atomic.Value
	dial        func(context.Context, string, string) (net.Conn, error)
	host        host.Host
	phase       atomic.Value
	candidates  chan peer.AddrInfo
	active      atomic.Pointer[round]
	cert        tls.Certificate
	slots       chan struct{}
	service     string
	internet    bool
}

func distance(a, b [32]byte) (d [32]byte) {
	for i := range d {
		d[i] = a[i] ^ b[i]
	}
	return
}
func nearest(peers []ticket, target [32]byte) []ticket {
	sort.Slice(peers, func(i, j int) bool {
		a := distance(peers[i].id(), target)
		b := distance(peers[j].id(), target)
		return bytes.Compare(a[:], b[:]) < 0
	})
	if len(peers) > k {
		return peers[:k]
	}
	return peers
}
func (r *round) count() int { r.mu.Lock(); defer r.mu.Unlock(); return len(r.peers) }
func (r *round) closest(target [32]byte) []ticket {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]ticket, 0, len(r.peers))
	for _, t := range r.peers {
		out = append(out, t)
	}
	return nearest(out, target)
}
func (r *round) admit(t ticket) error {
	if err := r.Err(); err != nil {
		return err
	}
	if t.Peer == r.self.Peer {
		return errors.New("self reference")
	}
	r.mu.Lock()
	e, valid := r.anchor(t.Anchor)
	cached, ok := r.peers[t.Peer]
	r.mu.Unlock()
	if !valid {
		return errors.New("expired anchor")
	}
	if ok && cached == t {
		return nil
	}
	if err := verify(e, t, r.hash); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.anchor(t.Anchor); !ok {
		return errors.New("expired anchor")
	}
	if len(r.peers) >= 4096 && !ok {
		return errors.New("epoch routing table full")
	}
	r.peers[t.Peer] = t
	return nil
}
func send(w io.Writer, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if len(b) > 128<<10 {
		return errors.New("frame too large")
	}
	_, err = w.Write(binary.BigEndian.AppendUint32(nil, uint32(len(b))))
	if err != nil {
		return err
	}
	_, err = w.Write(b)
	return err
}
func recv(r io.Reader, v any) error {
	var size [4]byte
	if _, err := io.ReadFull(r, size[:]); err != nil {
		return err
	}
	n := binary.BigEndian.Uint32(size[:])
	if n > 128<<10 {
		return errors.New("oversized frame")
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r, b); err != nil {
		return err
	}
	return json.Unmarshal(b, v)
}

type lookup struct {
	Caller ticket
	Target [32]byte
}
type reply struct {
	Owner ticket
	Near  []ticket
}

func (n *node) handle(s network.Stream, fn func(*round, network.Stream) error) {
	select {
	case n.slots <- struct{}{}:
		defer func() { <-n.slots }()
	default:
		s.Reset()
		return
	}
	r := n.active.Load()
	if r == nil {
		s.Reset()
		return
	}
	stop := context.AfterFunc(r.Context, func() { s.Reset() })
	defer stop()
	s.SetDeadline(time.Now().Add(20 * time.Second))
	if err := fn(r, s); err != nil {
		s.Reset()
	} else {
		s.Close()
	}
}
func (n *node) lookup(r *round, s network.Stream) error {
	var q lookup
	if err := recv(s, &q); err != nil {
		return err
	}
	if q.Caller.Peer != s.Conn().RemotePeer() {
		return errors.New("caller mismatch")
	}
	if err := r.admit(q.Caller); err != nil {
		return err
	}
	return send(s, reply{r.self, r.closest(q.Target)})
}
func address(t ticket) peer.AddrInfo {
	return peer.AddrInfo{ID: t.Peer, Addrs: []ma.Multiaddr{ma.StringCast(t.Addr)}}
}
func (n *node) query(r *round, p peer.AddrInfo, target [32]byte) error {
	ctx, cancel := context.WithTimeout(r.Context, 12*time.Second)
	defer cancel()
	if err := n.host.Connect(ctx, p); err != nil {
		return err
	}
	s, err := n.host.NewStream(ctx, p.ID, lookupProtocol)
	if err != nil {
		return err
	}
	defer s.Close()
	deadline, _ := ctx.Deadline()
	s.SetDeadline(deadline)
	if err = send(s, lookup{r.self, target}); err != nil {
		return err
	}
	var ans reply
	if err = recv(s, &ans); err != nil {
		return err
	}
	if ans.Owner.Peer != p.ID || len(ans.Near) > k {
		return fmt.Errorf("invalid FIND response from %s", p.ID)
	}
	if err = r.admit(ans.Owner); err != nil {
		return err
	}
	for _, t := range ans.Near {
		if t.Peer != r.self.Peer {
			if err = r.admit(t); err != nil {
				return err
			}
		}
	}
	return nil
}
func (n *node) discover(r *round, seeds []peer.AddrInfo) {
	for r.Err() == nil {
		target := r.self.id()
		seen := map[peer.ID]bool{}
		for _, p := range seeds {
			if p.ID != r.self.Peer {
				if err := n.query(r, p, target); err != nil && r.Err() == nil {
					log.Printf("bootstrap %s: %v", p.ID, err)
				}
				seen[p.ID] = true
			}
		}
		for queries := 0; queries < 100 && r.Err() == nil; queries++ {
			var next *ticket
			for _, t := range r.closest(target) {
				if !seen[t.Peer] {
					next = &t
					break
				}
			}
			if next == nil {
				break
			}
			seen[next.Peer] = true
			_ = n.query(r, address(*next), target)
		}
		select {
		case <-r.Done():
			return
		case p := <-n.candidates:
			_ = n.query(r, p, target)
		case <-time.After(30 * time.Second):
		}
	}
}

// Caller holds r.mu.
func (r *round) anchor(hash [32]byte) (epoch, bool) {
	if r.window == nil {
		return r.e, r.e.Anchor == hash
	}
	e, ok := r.window[hash]
	return e, ok
}
func (r *round) refresh(w []epoch) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.window = make(map[[32]byte]epoch, len(w))
	for _, e := range w {
		r.window[e.Anchor] = e
	}
	for id, t := range r.peers {
		if _, ok := r.anchor(t.Anchor); !ok {
			delete(r.peers, id)
		}
	}
	_, ok := r.anchor(r.e.Anchor)
	return ok
}
