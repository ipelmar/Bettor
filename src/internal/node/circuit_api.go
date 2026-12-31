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

	"bettor/src/internal/circuitapi"
)

func (localNode *RelayNode) circuitBackend() circuitapi.Backend {
	return circuitapi.Backend{
		PeerID: localNode.Host().ID().String(),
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
	}
}

// ServeCircuitAPI serves an already bound local listener until ctx is canceled.
func (localNode *RelayNode) ServeCircuitAPI(ctx context.Context, listener net.Listener) error {
	return circuitapi.Serve(ctx, listener, localNode.circuitBackend())
}

func (localNode *RelayNode) startCircuitAPI(ctx context.Context, dataDirectory string, circuitLimit int) (func(), error) {
	directory := filepath.Join(dataDirectory, "control")
	if err := os.MkdirAll(directory, 0700); err != nil {
		return nil, err
	}
	if err := os.Chmod(directory, 0700); err != nil {
		return nil, err
	}
	socketPath := filepath.Join(directory, "circuits.sock")
	if info, err := os.Lstat(socketPath); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return nil, errors.New("Bettor circuit socket path is occupied")
		}
		connection, err := net.DialTimeout("unix", socketPath, time.Second)
		if err == nil {
			connection.Close()
			return nil, errors.New("Bettor circuit API is already running for this node")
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
	backend := localNode.circuitBackend()
	backend.CircuitLimit = circuitLimit
	apiContext, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := circuitapi.Serve(apiContext, listener, backend); err != nil {
			fmt.Fprintf(os.Stderr, "Bettor circuit API: %v\n", err)
		}
	}()
	return func() { cancel(); <-done }, nil
}
