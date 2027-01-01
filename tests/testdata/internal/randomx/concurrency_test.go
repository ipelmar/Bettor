package randomx

import (
	"os"
	"sync"
	"testing"
)

func TestIndependentNativeWorkersAcrossOpenCalls(t *testing.T) {
	if os.Getenv("BETTOR_TEST_RANDOMX") != "1" {
		t.Skip("requires native RandomX")
	}
	first, err := Open()
	if err != nil {
		t.Fatal(err)
	}
	second, err := Open()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first(nil, nil); err == nil {
		t.Fatal("empty seed accepted")
	}
	seed := []byte("concurrent worker seed")
	expected, err := first(seed, []byte("test"))
	if err != nil {
		t.Fatal(err)
	}
	var group sync.WaitGroup
	for i := 0; i < 8; i++ {
		group.Go(func() {
			hash := first
			if i%2 == 0 {
				hash = second
			}
			actual, err := hash(seed, []byte("test"))
			if err != nil || actual != expected {
				t.Errorf("hash mismatch %v", err)
			}
		})
	}
	group.Wait()
}

func TestNativeWorkersShareImmutableSeedCache(t *testing.T) {
	if os.Getenv("BETTOR_TEST_RANDOMX") != "1" {
		t.Skip("requires native RandomX")
	}
	if _, err := Open(); err != nil {
		t.Fatal(err)
	}
	workerPool.condition.L.Lock()
	available := len(workerPool.available)
	workerPool.condition.L.Unlock()
	if available < 2 {
		t.Skip("requires two workers")
	}
	first := workerPool.acquire(false)
	second := workerPool.acquire(false)
	defer workerPool.release(first, false)
	defer workerPool.release(second, false)
	seed := []byte("shared cache lifecycle test")
	if err := first.prepareSeed(seed); err != nil {
		t.Fatal(err)
	}
	if err := second.prepareSeed(seed); err != nil {
		t.Fatal(err)
	}
	if first.cache != second.cache || first.native.vm == second.native.vm || first.cache.references != 2 {
		t.Fatal("VMs did not share one immutable cache")
	}
	previous := first.cache
	replacement := []byte("replacement cache lifecycle test")
	if err := first.prepareSeed(replacement); err != nil {
		t.Fatal(err)
	}
	if previous.references != 1 || second.cache != previous {
		t.Fatal("changing seed invalidated another VM")
	}
	if err := second.prepareSeed(replacement); err != nil {
		t.Fatal(err)
	}
	if previous.references != 0 || first.cache != second.cache {
		t.Fatal("old cache not released")
	}
	seedCaches.Lock()
	_, retained := seedCaches.entries[string(seed)]
	seedCaches.Unlock()
	if retained {
		t.Fatal("unused native cache retained")
	}
	t.Log("two independent VMs share one native seed cache; old cache released after final reference")
}
