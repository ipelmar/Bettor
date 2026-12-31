package node

import (
	"bettor/src/internal/control"

	"context"
	"encoding/json"
	"errors"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

type eventLog struct{ latest atomic.Value }

func (e *eventLog) Write(b []byte) (int, error) { e.latest.Store(string(b)); return len(b), nil }
func (p *NodeControls) readSessionState() control.State {
	s := control.State{Mining: p.stopMining != nil, Visible: p.advertised, Hops: p.node.circuitHopCount(), Phase: "Idle", Traffic: "No connections yet"}
	if p.listener != nil {
		s.Proxy = p.listener.Addr().String()
	}
	if s.Mining {
		s.Phase, _ = p.node.phase.Load().(string)
		s.Headers, _ = p.node.chainSource.Load().(string)
	}
	if traffic, ok := p.node.traffic.Load().(string); ok {
		s.Traffic = traffic
	}
	if r := p.node.active.Load(); r != nil {
		s.Peers = r.VerifiedPeerCount()
		for _, t := range r.ClosestRelayTickets(r.self.RoutingID()) {
			if t.Exit {
				s.Exits++
			}
		}
	}
	return s
}

func (p *NodeControls) serve(socket string) error {
	l, err := net.Listen("unix", socket)
	if err != nil {
		return err
	}
	return p.ServeControlSessions(l)
}
func (p *NodeControls) ServeControlSessions(l net.Listener) error {
	ctx, cancel := context.WithCancel(p.ctx)
	defer cancel()
	var mu sync.Mutex
	var clients sync.WaitGroup
	var attached int
	defer clients.Wait()
	stop := context.AfterFunc(ctx, func() { l.Close() })
	defer stop()
	defer l.Close()
	events := new(eventLog)
	previous := log.Writer()
	log.SetOutput(events)
	defer log.SetOutput(previous)
	for {
		conn, err := l.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			cancel()
			return err
		}
		mu.Lock()
		attached++
		mu.Unlock()
		clients.Add(1)
		go func() {
			defer clients.Done()
			defer conn.Close()
			interrupt := context.AfterFunc(ctx, func() { conn.Close() })
			defer interrupt()
			defer func() {
				mu.Lock()
				defer mu.Unlock()
				attached--
				if attached == 0 && !p.readSessionState().Active() {
					cancel()
				}
			}()
			dec, enc := json.NewDecoder(conn), json.NewEncoder(conn)
			for {
				var req control.Request
				if dec.Decode(&req) != nil {
					return
				}
				mu.Lock()
				var err error
				switch req.Action {
				case "status", "detach", "stop":
				case "m":
					err = p.setMiningEnabled(p.stopMining == nil)
				case "p":
					err = p.setProxyEnabled(p.listener == nil)
				case "v":
					p.setVisibilityEnabled(!p.advertised)
				case "h":
					err = p.node.SetCircuitHopCount(req.Hops)
				default:
					err = errors.New("unknown node action")
				}
				reply := control.Reply{State: p.readSessionState()}
				reply.State.Event, _ = events.latest.Load().(string)
				if err != nil {
					reply.Error = err.Error()
				}
				mu.Unlock()
				if req.Action == "stop" {
					// A client closing before reading the reply still requested shutdown.
					_ = conn.SetWriteDeadline(time.Now().Add(time.Second))
					_ = enc.Encode(reply)
					cancel()
					return
				}
				if enc.Encode(reply) != nil {
					return
				}
				if req.Action == "detach" {
					return
				}
			}
		}()
	}
}
