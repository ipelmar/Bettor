package node

import (
	"context"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"io"
	"sync"
)

// Refuse excess streams immediately rather than retain unbounded waiting goroutines.
type peerStreamLimits struct {
	writers map[peer.ID]chan struct{}
	mutex   sync.Mutex
	active  map[peer.ID]int
}

func (limits *peerStreamLimits) acquire(remote peer.ID) bool {
	limits.mutex.Lock()
	defer limits.mutex.Unlock()
	if limits.active[remote] >= 16 {
		return false
	}
	if limits.active == nil {
		limits.active = make(map[peer.ID]int)
		limits.writers = make(map[peer.ID]chan struct{})
	}
	if limits.active[remote] == 0 {
		limits.writers[remote] = make(chan struct{}, 2)
	}
	limits.active[remote]++
	return true
}
func (limits *peerStreamLimits) release(remote peer.ID) {
	limits.mutex.Lock()
	defer limits.mutex.Unlock()
	limits.active[remote]--
	if limits.active[remote] <= 0 {
		delete(limits.active, remote)
		delete(limits.writers, remote)
	}
}

func (limits *peerStreamLimits) writerQueue(remote peer.ID) chan struct{} {
	limits.mutex.Lock()
	defer limits.mutex.Unlock()
	return limits.writers[remote]
}

// Each write yields after a bounded chunk. Congested peers consume only their
// own permits; their blocked writes never hold a node-wide scheduler lock.
type scheduledRelayStream struct {
	network.Stream
	context context.Context
	writers chan struct{}
}

func (stream *scheduledRelayStream) Write(data []byte) (int, error) {
	written := 0
	for len(data) > 0 {
		select {
		case <-stream.context.Done():
			return written, stream.context.Err()
		case stream.writers <- struct{}{}:
		}
		chunk := data[:min(len(data), 32<<10)]
		count, err := stream.Stream.Write(chunk)
		<-stream.writers
		if count < 0 || count > len(chunk) {
			return written, io.ErrShortWrite
		}
		written += count
		data = data[count:]
		if err != nil {
			return written, err
		}
		if count == 0 {
			return written, io.ErrNoProgress
		}
	}
	return written, nil
}
