// Package chatapi serves local Relaytor SDK clients over the Bettor socket.
package chatapi

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"sync"
	"time"
)

const Version = 3
const RawStreamVersion = Version
const MaxMessage = 4096
const MaxDataFrame = 24 << 10
const maxRequestLine = 64 << 10
const maxClients = 16

type Request struct {
	Primitive json.RawMessage `json:"primitive,omitempty"`
	Version   int             `json:"version"`
	Action    string          `json:"action"`
	Contact   string          `json:"contact,omitempty"`
	Invite    string          `json:"invite,omitempty"`
	Text      string          `json:"text,omitempty"`
	Data      string          `json:"data,omitempty"`
}

type Event struct {
	Metadata json.RawMessage `json:"metadata,omitempty"`
	Version  int             `json:"version"`
	Type     string          `json:"type"`
	Contact  string          `json:"contact,omitempty"`
	Invite   string          `json:"invite,omitempty"`
	Peer     string          `json:"peer,omitempty"`
	Text     string          `json:"text,omitempty"`
	Data     string          `json:"data,omitempty"`
	Ready    bool            `json:"ready,omitempty"`
}

type Backend struct {
	Ready     func() bool
	Primitive func(context.Context, json.RawMessage) (net.Conn, json.RawMessage, error)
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
	decoder.Buffer(make([]byte, 4096), maxRequestLine)
	encoder := json.NewEncoder(local)
	version := Version
	emit := func(event Event) error {
		event.Version = version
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
	if json.Unmarshal(decoder.Bytes(), &request) != nil || request.Version != RawStreamVersion {
		fail(errors.New("invalid Relaytor API request or unsupported version"))
		return
	}
	version = request.Version

	switch request.Action {
	case "status":
		_ = emit(Event{Type: "status", Ready: backend.Ready()})
	case "primitive":
		if !backend.Ready() {
			fail(errors.New("Bettor needs a ready identity and enough verified relay peers"))
			return
		}
		if backend.Primitive == nil {
			fail(errors.New("Bettor circuit primitives unavailable"))
			return
		}
		serveRawSession(ctx, cancel, decoder, emit, fail, request, backend)
	default:
		fail(errors.New("contact sessions are managed by the Relaytor library; update your application"))
	}
}

func serveRawSession(ctx context.Context, cancel context.CancelFunc, decoder *bufio.Scanner, emit func(Event) error, fail func(error), request Request, backend Backend) {
	messages := make(chan []byte, 16)
	go func() {
		defer cancel()
		for decoder.Scan() {
			var frame Request
			if json.Unmarshal(decoder.Bytes(), &frame) != nil || frame.Version != RawStreamVersion || frame.Action != "data" {
				return
			}
			data, err := base64.RawURLEncoding.Strict().DecodeString(frame.Data)
			if err != nil || len(data) == 0 || len(data) > MaxDataFrame {
				return
			}
			select {
			case messages <- data:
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
	var metadata json.RawMessage
	var err error
	remote, metadata, err = backend.Primitive(setup, request.Primitive)
	stopSetup()
	if err != nil {
		fail(err)
		return
	}
	defer remote.Close()
	stopRemote := context.AfterFunc(ctx, func() { remote.Close() })
	defer stopRemote()
	if err := emit(Event{Type: "connected", Metadata: metadata}); err != nil {
		return
	}

	writeDone := make(chan struct{})
	go func() {
		defer close(writeDone)
		for {
			select {
			case data := <-messages:
				if err := remote.SetWriteDeadline(time.Now().Add(10 * time.Second)); err != nil {
					cancel()
					return
				}
				for len(data) > 0 {
					n, err := remote.Write(data)
					if err != nil || n == 0 {
						cancel()
						return
					}
					data = data[n:]
				}
			case <-ctx.Done():
				return
			}
		}
	}()
	defer func() {
		cancel()
		_ = remote.Close()
		<-writeDone
	}()

	buffer := make([]byte, MaxDataFrame)
	for {
		n, readError := remote.Read(buffer)
		if n > 0 {
			frame := base64.RawURLEncoding.EncodeToString(buffer[:n])
			if err := emit(Event{Type: "data", Data: frame}); err != nil {
				return
			}
		}
		if readError != nil {
			if ctx.Err() == nil {
				if !errors.Is(readError, io.EOF) {
					fail(readError)
				} else {
					_ = emit(Event{Type: "closed"})
				}
			}
			return
		}
		if n == 0 {
			fail(io.ErrNoProgress)
			return
		}
	}
}
