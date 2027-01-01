package randomx

import "sync"

type workerScheduler struct {
	condition          *sync.Cond
	available          []*hashWorker
	verifying          int
	mining             bool
	waitingMiners      int
	verificationStreak int
}

func newWorkerScheduler(count int) *workerScheduler {
	scheduler := &workerScheduler{condition: sync.NewCond(new(sync.Mutex))}
	for range count {
		scheduler.available = append(scheduler.available, new(hashWorker))
	}
	return scheduler
}
func (scheduler *workerScheduler) acquire(mining bool) *hashWorker {
	scheduler.condition.L.Lock()
	defer scheduler.condition.L.Unlock()
	if !mining {
		scheduler.verifying++
	} else {
		scheduler.waitingMiners++
	}
	for (!mining && scheduler.waitingMiners > 0 && !scheduler.mining && scheduler.verificationStreak >= 8) || len(scheduler.available) == 0 || (mining && (scheduler.mining || (scheduler.verifying > 0 && scheduler.verificationStreak < 8))) {
		scheduler.condition.Wait()
	}
	if mining {
		scheduler.waitingMiners--
		scheduler.mining = true
		scheduler.verificationStreak = 0
	} else {
		scheduler.verifying--
		scheduler.verificationStreak = min(8, scheduler.verificationStreak+1)
	}
	last := len(scheduler.available) - 1
	worker := scheduler.available[last]
	scheduler.available = scheduler.available[:last]
	return worker
}
func (scheduler *workerScheduler) release(worker *hashWorker, mining bool) {
	scheduler.condition.L.Lock()
	if mining {
		scheduler.mining = false
	}
	scheduler.available = append(scheduler.available, worker)
	scheduler.condition.Broadcast()
	scheduler.condition.L.Unlock()
}

// OpenMining uses the same bounded native pool, with verification preferred over mining.
func OpenMining() (HashFunction, error) {
	if _, err := Open(); err != nil {
		return nil, err
	}
	return sharedMiningHash, nil
}
