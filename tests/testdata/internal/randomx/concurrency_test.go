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
