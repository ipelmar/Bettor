package randomx

import (
	"testing"
	"time"
)

func TestSchedulerAllowsVerificationAlongsideMining(t *testing.T) {
	scheduler := newWorkerScheduler(2)
	mining := scheduler.acquire(true)
	verified := make(chan *hashWorker, 1)
	go func() { verified <- scheduler.acquire(false) }()
	select {
	case worker := <-verified:
		scheduler.release(worker, false)
	case <-time.After(time.Second):
		t.Fatal("mining blocked verification")
	}
	scheduler.release(mining, true)
	if len(scheduler.available) != 2 {
		t.Fatal("worker leaked")
	}
}
func TestSchedulerServesBothKindsUnderContention(t *testing.T) {
	scheduler := newWorkerScheduler(1)
	held := scheduler.acquire(false)
	done := make(chan struct{}, 17)
	for index := range 17 {
		go func(mining bool) {
			worker := scheduler.acquire(mining)
			scheduler.release(worker, mining)
			done <- struct{}{}
		}(index == 0)
	}
	scheduler.release(held, false)
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	for range 17 {
		select {
		case <-done:
		case <-timer.C:
			t.Fatal("scheduler starved work")
		}
	}
}
