package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

type sessionState struct {
	Mining, Visible                       bool
	Proxy, Phase, Headers, Traffic, Event string
	Hops, Peers, Exits                    int
}

func (s sessionState) active() bool { return s.Mining || s.Visible || s.Proxy != "" }

type sessionRequest struct {
	Action string
	Hops   int
}
type sessionReply struct {
	State sessionState
	Error string
}

type eventLog struct{ latest atomic.Value }

func (e *eventLog) Write(b []byte) (int, error) { e.latest.Store(string(b)); return len(b), nil }
func (p *nodeControls) readSessionState() sessionState {
	s := sessionState{Mining: p.stopMining != nil, Visible: p.advertised, Hops: p.node.circuitHopCount(), Phase: "Idle", Traffic: "No connections yet"}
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
		s.Peers = r.verifiedPeerCount()
		for _, t := range r.closestRelayTickets(r.self.routingID()) {
			if t.Exit {
				s.Exits++
			}
		}
	}
	return s
}

func (p *nodeControls) serve(socket string) error {
	l, err := net.Listen("unix", socket)
	if err != nil {
		return err
	}
	return p.serveControlSessions(l)
}
func (p *nodeControls) serveControlSessions(l net.Listener) error {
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
				if attached == 0 && !p.readSessionState().active() {
					cancel()
				}
			}()
			dec, enc := json.NewDecoder(conn), json.NewEncoder(conn)
			for {
				var req sessionRequest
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
					err = p.node.setCircuitHopCount(req.Hops)
				default:
					err = errors.New("unknown node action")
				}
				reply := sessionReply{State: p.readSessionState()}
				reply.State.Event, _ = events.latest.Load().(string)
				if err != nil {
					reply.Error = err.Error()
				}
				mu.Unlock()
				if enc.Encode(reply) != nil {
					return
				}
				if req.Action == "stop" {
					cancel()
					return
				}
				if req.Action == "detach" {
					return
				}
			}
		}()
	}
}

type console struct {
	ctx context.Context

	enc   *json.Encoder
	dec   *json.Decoder
	state sessionState
}

func (c *console) request(action string, hops int) error {
	if err := c.enc.Encode(sessionRequest{action, hops}); err != nil {
		return err
	}
	var reply sessionReply
	if err := c.dec.Decode(&reply); err != nil {
		return err
	}
	c.state = reply.State
	if reply.Error != "" {
		return errors.New(reply.Error)
	}
	return nil
}

func attachToBackgroundNode(data string, shutdown bool) error {
	dir := filepath.Join(data, "control")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	if err := os.Chmod(dir, 0700); err != nil {
		return err
	}
	lock, err := os.OpenFile(filepath.Join(dir, "launch.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX); err != nil {
		return err
	}
	socket := filepath.Join(dir, "node.sock")
	conn, err := net.Dial("unix", socket)
	if err != nil {
		if !errors.Is(err, syscall.ECONNREFUSED) && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if shutdown {
			fmt.Println("Node is already stopped.")
			return nil
		}
		if err := os.Remove(socket); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		exe, err := os.Executable()
		if err != nil {
			return err
		}
		file, err := os.OpenFile(filepath.Join(dir, "node.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
		if err != nil {
			return err
		}
		cmd := exec.Command(exe, append(os.Args[1:], "-background-worker")...)
		cmd.Stdout = file
		cmd.Stderr = file
		cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
		err = cmd.Start()
		file.Close()
		if err != nil {
			return err
		}
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		deadline := time.NewTimer(15 * time.Second)
		defer deadline.Stop()
		for conn == nil {
			select {
			case err := <-done:
				return fmt.Errorf("node exited during startup (%v), see %s", err, file.Name())
			case <-deadline.C:
				cmd.Process.Kill()
				<-done
				return errors.New("node startup timed out")
			case <-time.After(50 * time.Millisecond):
				conn, _ = net.Dial("unix", socket)
			}
		}
	}
	defer conn.Close()
	unix.Flock(int(lock.Fd()), unix.LOCK_UN)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	c := console{ctx: ctx, enc: json.NewEncoder(conn), dec: json.NewDecoder(conn)}
	if shutdown {
		if err := c.request("stop", 0); err != nil {
			return err
		}
		fmt.Println("Stopping node.")
		return nil
	}
	if err := c.request("status", 0); err != nil {
		return err
	}
	if err := c.run(); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	if err := c.request("detach", 0); err != nil {
		return err
	}
	if c.state.active() {
		fmt.Println("Node running in background. Open bettor to reconnect.")
	} else {
		fmt.Println("Detached. No node services enabled.")
	}
	return nil
}
