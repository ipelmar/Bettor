// Package chatapi serves local Signalator clients over the Relaytor socket.
package chatapi

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"
)

const Version = 1
const MaxMessage = 4096
const maxClients = 16

type Request struct {
	Version int    `json:"version"`
	Action  string `json:"action"`
	Contact string `json:"contact,omitempty"`
	Invite  string `json:"invite,omitempty"`
	Text    string `json:"text,omitempty"`
}

type Event struct {
	Version int    `json:"version"`
	Type    string `json:"type"`
	Contact string `json:"contact,omitempty"`
	Invite  string `json:"invite,omitempty"`
	Peer    string `json:"peer,omitempty"`
	Text    string `json:"text,omitempty"`
	Ready   bool   `json:"ready,omitempty"`
}

type Backend struct {
	Contact  string
	Ready    func() bool
	Invite   func(contact string) (string, error)
	Open     func(ctx context.Context, action, invite string, notify func(string)) (net.Conn, string, error)
	Ring     func(ctx context.Context, contact string, notify func(string)) (net.Conn, string, error)
	Incoming func(ctx context.Context) (invite, peer string, found bool, err error)
}

// Serve takes ownership of the listener and closes clients upon cancellation.
func Serve(ctx context.Context, listener net.Listener, backend Backend) error {
	ctx, cancel := context.WithCancel(ctx)
	var clients sync.WaitGroup
	defer func() { cancel(); listener.Close(); clients.Wait() }()
	stop := context.AfterFunc(ctx, func() { listener.Close() })
	defer stop()
	slots := make(chan struct{}, maxClients)
	for {
		connection, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		select {
		case slots <- struct{}{}:
			clients.Add(1)
			go func() {
				defer clients.Done()
				defer func() { <-slots }()
				serveClient(ctx, connection, backend)
			}()
		default:
			connection.Close()
		}
	}
}

func serveClient(parent context.Context, local net.Conn, backend Backend) {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	defer local.Close()
	stop := context.AfterFunc(ctx, func() { local.Close() })
	defer stop()

	decoder := bufio.NewScanner(local)
	decoder.Buffer(make([]byte, 4096), 32<<10)
	encoder := json.NewEncoder(local)
	emit := func(event Event) error {
		event.Version = Version
		local.SetWriteDeadline(time.Now().Add(10 * time.Second))
		err := encoder.Encode(event)
		if err != nil {
			cancel()
		}
		return err
	}
	fail := func(err error) { _ = emit(Event{Type: "error", Text: err.Error()}) }
	local.SetReadDeadline(time.Now().Add(10 * time.Second))
	if !decoder.Scan() {
		return
	}
	local.SetReadDeadline(time.Time{})
	var request Request
	if json.Unmarshal(decoder.Bytes(), &request) != nil || request.Version != Version {
		fail(errors.New("invalid Relaytor API request or unsupported version"))
		return
	}
	switch request.Action {
	case "status":
		_ = emit(Event{Type: "status", Contact: backend.Contact, Ready: backend.Ready()})
	case "invite":
		invite, err := backend.Invite(request.Contact)
		if err != nil {
			fail(err)
			return
		}
		_ = emit(Event{Type: "invite", Invite: invite})
	case "incoming":
		if !backend.Ready() {
			fail(errors.New("Bettor needs a ready identity and enough verified relay peers"))
			return
		}
		if backend.Incoming == nil {
			fail(errors.New("Bettor incoming-call lookup is unavailable"))
			return
		}
		lookupContext, stop := context.WithTimeout(ctx, 30*time.Second)
		invite, peer, found, err := backend.Incoming(lookupContext)
		stop()
		if err != nil {
			fail(err)
			return
		}
		if found {
			_ = emit(Event{Type: "incoming", Invite: invite, Peer: peer})
		} else {
			_ = emit(Event{Type: "waiting", Text: "No incoming calls found"})
		}
	case "listen", "join", "ring":
		if !backend.Ready() {
			fail(errors.New("Bettor needs a ready identity and enough verified relay peers"))
			return
		}
		serveChat(ctx, cancel, decoder, emit, fail, request, backend)
	default:
		fail(errors.New("unknown Relaytor API action"))
	}
}

func validMessage(text string) bool {
	if text == "" || len(text) > MaxMessage || !utf8.ValidString(text) {
		return false
	}
	for _, character := range text {
		if character != '\t' && (unicode.IsControl(character) || unicode.Is(unicode.Cf, character)) {
			return false
		}
	}
	return true
}

func serveChat(ctx context.Context, cancel context.CancelFunc, decoder *bufio.Scanner, emit func(Event) error, fail func(error), request Request, backend Backend) {
	messages := make(chan string, 16)
	go func() {
		defer cancel()
		sentEOF := false
		for decoder.Scan() {
			var message Request
			if json.Unmarshal(decoder.Bytes(), &message) != nil || message.Version != Version || sentEOF {
				return
			}
			switch message.Action {
			case "send":
				if !validMessage(message.Text) {
					return
				}
			case "eof":
				message.Text = ""
				sentEOF = true
			default:
				return
			}
			select {
			case messages <- message.Text:
			case <-ctx.Done():
				return
			}
		}
	}()

	if err := emit(Event{Type: "waiting", Text: "Building Relaytor circuit"}); err != nil {
		return
	}
	setup, stopSetup := context.WithTimeout(ctx, 3*time.Minute)
	var remote net.Conn
	var peer string
	notify := func(status string) { _ = emit(Event{Type: "waiting", Text: status}) }
	var err error
	if request.Action == "ring" {
		if backend.Ring == nil {
			err = errors.New("Bettor outgoing call support is unavailable")
		} else {
			remote, peer, err = backend.Ring(setup, request.Contact, notify)
		}
	} else {
		remote, peer, err = backend.Open(setup, request.Action, request.Invite, notify)
	}
	stopSetup()
	if err != nil {
		fail(err)
		return
	}
	defer remote.Close()
	stopRemote := context.AfterFunc(ctx, func() { remote.Close() })
	defer stopRemote()
	if err := emit(Event{Type: "connected", Peer: peer}); err != nil {
		return
	}

	go func() {
		for {
			select {
			case message := <-messages:
				if message == "" {
					if writer, ok := remote.(interface{ CloseWrite() error }); ok {
						_ = writer.CloseWrite()
					}
					return
				}
				remote.SetWriteDeadline(time.Now().Add(10 * time.Second))
				if _, err := io.WriteString(remote, message+"\n"); err != nil {
					cancel()
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}()
	incoming := bufio.NewScanner(remote)
	incoming.Buffer(make([]byte, MaxMessage+2), MaxMessage+2)
	for incoming.Scan() {
		message := strings.TrimSuffix(incoming.Text(), "\r")
		if !validMessage(message) {
			fail(errors.New("contact sent an invalid message"))
			return
		}
		if err := emit(Event{Type: "message", Text: message}); err != nil {
			return
		}
	}
	if ctx.Err() == nil {
		if err := incoming.Err(); err != nil {
			fail(err)
			return
		}
		_ = emit(Event{Type: "closed"})
	}
}
