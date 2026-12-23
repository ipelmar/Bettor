package main

import (
	"context"
	"encoding/json"
	"net"
	"sync"
	"testing"
	"time"
)

type sessionListener struct {
	incoming chan net.Conn
	closed   chan struct{}
	once     sync.Once
}

func (l *sessionListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.incoming:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}
func (l *sessionListener) Close() error   { l.once.Do(func() { close(l.closed) }); return nil }
func (l *sessionListener) Addr() net.Addr { return &net.UnixAddr{Name: "test", Net: "unix"} }
func TestBackgroundSession(t *testing.T) {
	for _, stop := range []bool{false, true} {
		name := "last idle detach"
		if stop {
			name = "explicit stop"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			work := make(chan struct{})
			p := nodeControls{ctx: ctx, node: &relayNode{}, hash: testHash, startWatch: func(ctx context.Context, _ workHashFunction) { <-ctx.Done(); close(work) }}
			listener := &sessionListener{incoming: make(chan net.Conn), closed: make(chan struct{})}
			done := make(chan error, 1)
			go func() { err := p.serveControlSessions(listener); p.close(); done <- err }()
			dial := func() (*console, net.Conn) {
				c, server := net.Pipe()
				select {
				case listener.incoming <- server:
				case <-time.After(time.Second):
					t.Fatal("node unavailable")
				}
				c.SetDeadline(time.Now().Add(3 * time.Second))
				return &console{ctx: ctx, enc: json.NewEncoder(c), dec: json.NewDecoder(c)}, c
			}
			request := func(c *console, action string, hops int) {
				t.Helper()
				if err := c.request(action, hops); err != nil {
					t.Fatal(err)
				}
			}
			first, c := dial()
			request(first, "m", 0)
			request(first, "h", 5)
			request(first, "detach", 0)
			c.Close()
			second, c := dial()
			defer c.Close()
			request(second, "status", 0)
			if !second.state.Mining || second.state.Hops != 5 {
				t.Fatalf("lost state on reattach: %+v", second.state)
			}
			select {
			case <-work:
				t.Fatal("detaching canceled mining")
			default:
			}
			if stop {
				request(second, "stop", 0)
			} else {
				request(second, "m", 0)
				request(second, "detach", 0)
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("worker did not exit")
			}
			select {
			case <-work:
			default:
				t.Fatal("mining still running after shutdown")
			}
		})
	}
}
