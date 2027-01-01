package node

import (
	"context"
	"errors"
	"sync"

	"bettor/src/internal/chain"
)

type ticketVerificationKey struct {
	Anchor chain.WorkAnchor
	Ticket WorkTicket
}
type ticketVerificationResult struct {
	done chan struct{}
	err  error
}

// Successful entries are bounded; failures are shared only with current waiters.
type ticketVerificationCache struct {
	mutex      sync.Mutex
	successful map[ticketVerificationKey]bool
	pending    map[ticketVerificationKey]*ticketVerificationResult
}

func (cache *ticketVerificationCache) verify(ctx context.Context, key ticketVerificationKey, verify func() error) error {
	cache.mutex.Lock()
	if cache.successful[key] {
		cache.mutex.Unlock()
		return ctx.Err()
	}
	if pending := cache.pending[key]; pending != nil {
		cache.mutex.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-pending.done:
			return pending.err
		}
	}
	if len(cache.pending) >= 32 {
		cache.mutex.Unlock()
		return errors.New("ticket verification busy")
	}
	if cache.pending == nil {
		cache.pending = make(map[ticketVerificationKey]*ticketVerificationResult)
	}
	result := &ticketVerificationResult{done: make(chan struct{})}
	cache.pending[key] = result
	cache.mutex.Unlock()
	err := ctx.Err()
	if err == nil {
		err = verify()
	}
	cache.mutex.Lock()
	defer cache.mutex.Unlock()
	result.err = err
	delete(cache.pending, key)
	if err == nil && ctx.Err() == nil {
		if cache.successful == nil {
			cache.successful = make(map[ticketVerificationKey]bool)
		}
		if len(cache.successful) >= 512 {
			for oldest := range cache.successful {
				delete(cache.successful, oldest)
				break
			}
		}
		cache.successful[key] = true
	}
	close(result.done)
	return err
}
func (cache *ticketVerificationCache) prune(anchors map[[32]byte]chain.WorkAnchor) {
	cache.mutex.Lock()
	defer cache.mutex.Unlock()
	for key := range cache.successful {
		if anchor, valid := anchors[key.Anchor.Anchor]; !valid || anchor != key.Anchor {
			delete(cache.successful, key)
		}
	}
}
