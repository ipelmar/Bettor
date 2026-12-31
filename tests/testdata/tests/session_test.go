package tests

import (
	"bettor/src/internal/node"
	"bettor/src/internal/randomx"

	"bettor/src/internal/control"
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
	for _, shutdown := range []string{"detach", "stop", "stop without reading reply"} {
		name := "last idle detach"
		if shutdown != "detach" {
			name = shutdown
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			work := make(chan struct{})
			p := node.NewControls(ctx, node.New(node.Config{}), node.ControlConfig{
				LoadWork:      func() (randomx.HashFunction, error) { return testHash, nil },
				WatchIdentity: func(ctx context.Context, _ randomx.HashFunction) { <-ctx.Done(); close(work) },
			})
			listener := &sessionListener{incoming: make(chan net.Conn), closed: make(chan struct{})}
			done := make(chan error, 1)
			go func() { err := p.ServeControlSessions(listener); p.Close(); done <- err }()
			dial := func() (*control.Client, net.Conn) {
				c, server := net.Pipe()
				select {
				case listener.incoming <- server:
				case <-time.After(time.Second):
					t.Fatal("node unavailable")
				}
				c.SetDeadline(time.Now().Add(3 * time.Second))
				return control.NewClient(c), c
			}
			request := func(c *control.Client, action string, hops int) control.State {
				t.Helper()
				state, err := c.Send(action, hops)
				if err != nil {
					t.Fatal(err)
				}
				return state
			}
			first, c := dial()
			request(first, "m", 0)
			request(first, "h", 5)
			request(first, "detach", 0)
			c.Close()
			second, c := dial()
			defer c.Close()
			state := request(second, "status", 0)
			if !state.Mining || state.Hops != 5 {
				t.Fatalf("lost state on reattach: %+v", state)
			}
			select {
			case <-work:
				t.Fatal("detaching canceled mining")
			default:
			}
			if shutdown == "stop without reading reply" {
				if err := json.NewEncoder(c).Encode(control.Request{Action: "stop"}); err != nil {
					t.Fatal(err)
				}
				c.Close()
			} else if shutdown == "stop" {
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
