package node

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"bettor/src/internal/chain"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
)

func TestTicketVerificationCoalescesAndInvalidates(t *testing.T) {
	var cache ticketVerificationCache
	key := ticketVerificationKey{Anchor: chain.WorkAnchor{Height: 1}}
	var calls atomic.Int32
	verify := func() error { calls.Add(1); return nil }
	var tasks sync.WaitGroup
	for range 100 {
		tasks.Go(func() {
			if err := cache.verify(context.Background(), key, verify); err != nil {
				t.Error(err)
			}
		})
	}
	tasks.Wait()
	if calls.Load() != 1 {
		t.Fatalf("verified %d times", calls.Load())
	}
	cache.prune(map[[32]byte]chain.WorkAnchor{})
	if err := cache.verify(context.Background(), key, verify); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 2 {
		t.Fatal("expired entry retained")
	}
	key.Anchor.Seed[0] = 1
	cache.verify(context.Background(), key, verify)
	if calls.Load() != 3 {
		t.Fatal("changed seed reused verification")
	}
}
func TestVerificationFailureIsNotCachedAndWaitersCancel(t *testing.T) {
	var cache ticketVerificationCache
	key := ticketVerificationKey{}
	failure := errors.New("invalid work")
	for range 2 {
		if err := cache.verify(context.Background(), key, func() error { return failure }); !errors.Is(err, failure) {
			t.Fatal(err)
		}
	}
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		cache.verify(context.Background(), key, func() error { close(entered); <-release; return nil })
	}()
	<-entered
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := cache.verify(ctx, key, func() error { t.Error("duplicate verification"); return nil }); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	close(release)
	<-done
}
func TestPeerStreamLimitLeavesCapacityForOthers(t *testing.T) {
	var limits peerStreamLimits
	for range 16 {
		if !limits.acquire(peer.ID("busy")) {
			t.Fatal("early rejection")
		}
	}
	if limits.acquire(peer.ID("busy")) {
		t.Fatal("unbounded admission")
	}
	if !limits.acquire(peer.ID("other")) {
		t.Fatal("other peer blocked")
	}
	for range 16 {
		limits.release(peer.ID("busy"))
	}
	limits.release(peer.ID("other"))
	if len(limits.active) != 0 {
		t.Fatal("peer counters leaked")
	}
}
func BenchmarkCachedTicketVerification(b *testing.B) {
	var cache ticketVerificationCache
	key := ticketVerificationKey{}
	verify := func() error { return nil }
	cache.verify(context.Background(), key, verify)
	b.ReportAllocs()
	b.RunParallel(func(loop *testing.PB) {
		for loop.Next() {
			if err := cache.verify(context.Background(), key, verify); err != nil {
				b.Error(err)
			}
		}
	})
}

func TestVerificationCacheCapacityAndAnchorChange(t *testing.T) {
	var cache ticketVerificationCache
	for index := range 700 {
		key := ticketVerificationKey{Anchor: chain.WorkAnchor{Height: uint64(index)}}
		if err := cache.verify(context.Background(), key, func() error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	if len(cache.successful) > 512 {
		t.Fatal("cache unbounded")
	}
	anchor := chain.WorkAnchor{Height: 1}
	round := NewIdentityRound(context.Background(), anchor, nil, WorkTicket{})
	defer round.Cancel()
	round.peers[peer.ID("cached")] = WorkTicket{Anchor: anchor.Anchor}
	changed := anchor
	changed.Seed[0] = 1
	round.RefreshAnchorWindow([]chain.WorkAnchor{changed})
	if round.VerifiedPeerCount() != 0 {
		t.Fatal("changed anchor retained verified ticket")
	}
}

type boundedWriteStream struct {
	network.Stream
	writes int
	bytes  int
}

func (stream *boundedWriteStream) Write(data []byte) (int, error) {
	if len(data) > 32<<10 {
		return 0, errors.New("write chunk exceeded budget")
	}
	stream.writes++
	stream.bytes += len(data)
	return len(data), nil
}
func TestScheduledWritesYieldAndCancel(t *testing.T) {
	underlying := new(boundedWriteStream)
	queue := make(chan struct{}, 2)
	stream := &scheduledRelayStream{Stream: underlying, context: context.Background(), writers: queue}
	if count, err := stream.Write(make([]byte, 100<<10)); err != nil || count != 100<<10 {
		t.Fatalf("write: %d %v", count, err)
	}
	if underlying.writes != 4 || len(queue) != 0 {
		t.Fatal("write did not yield permits")
	}
	queue <- struct{}{}
	queue <- struct{}{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	stream.context = ctx
	if _, err := stream.Write([]byte{1}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if underlying.writes != 4 {
		t.Fatal("canceled queued write reached transport")
	}
}
