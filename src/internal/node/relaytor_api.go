package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"bettor/src/internal/chatapi"
)

func (localNode *RelayNode) relaytorBackend(dataDirectory string) (chatapi.Backend, error) {
	return chatapi.Backend{
		Ready: func() bool {
			round := localNode.ActiveIdentity()
			return round != nil && round.Err() == nil && localNode.circuitHopCount() >= 2 && round.VerifiedPeerCount() >= localNode.circuitHopCount()
		},
		Primitive: func(ctx context.Context, encoded json.RawMessage) (net.Conn, json.RawMessage, error) {
			var request circuitPrimitiveRequest
			if err := json.Unmarshal(encoded, &request); err != nil {
				return nil, nil, err
			}
			return localNode.openCircuitPrimitive(ctx, request)
		},
	}, nil
}

// ServeRelaytorAPI serves an already bound local listener until ctx is canceled.
func (localNode *RelayNode) ServeRelaytorAPI(ctx context.Context, listener net.Listener, dataDirectory string) error {
	backend, err := localNode.relaytorBackend(dataDirectory)
	if err != nil {
		listener.Close()
		return err
	}
	return chatapi.Serve(ctx, listener, backend)
}

func (localNode *RelayNode) startRelaytorAPI(ctx context.Context, dataDirectory string) (func(), error) {
	directory := filepath.Join(dataDirectory, "control")
	if err := os.MkdirAll(directory, 0700); err != nil {
		return nil, err
	}
	if err := os.Chmod(directory, 0700); err != nil {
		return nil, err
	}
	socketPath := filepath.Join(directory, "relaytor.sock")
	if info, err := os.Lstat(socketPath); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return nil, errors.New("Relaytor socket path is occupied")
		}
		connection, err := net.DialTimeout("unix", socketPath, time.Second)
		if err == nil {
			connection.Close()
			return nil, errors.New("Relaytor API is already running for this node")
		}
		if !errors.Is(err, syscall.ECONNREFUSED) && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		if err := os.Remove(socketPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(socketPath, 0600); err != nil {
		listener.Close()
		return nil, err
	}
	backend, err := localNode.relaytorBackend(dataDirectory)
	if err != nil {
		listener.Close()
		return nil, err
	}
	apiContext, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := chatapi.Serve(apiContext, listener, backend); err != nil {
			fmt.Fprintf(os.Stderr, "Relaytor API: %v\n", err)
		}
	}()
	return func() { cancel(); <-done }, nil
}
