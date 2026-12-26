package wire

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

type partialWriter struct {
	bytes.Buffer
	stalled bool
}

func (w *partialWriter) Write(b []byte) (int, error) {
	if w.stalled {
		return 0, nil
	}
	if len(b) > 2 {
		b = b[:2]
	}
	return w.Buffer.Write(b)
}
func TestFrameSurvivesPartialWrites(t *testing.T) {
	w := &partialWriter{}
	if err := WriteFrame(w, map[string]string{"message": "hello"}); err != nil {
		t.Fatal(err)
	}
	var result map[string]string
	if err := ReadFrame(&w.Buffer, &result); err != nil || result["message"] != "hello" {
		t.Fatalf("%v %v", result, err)
	}
	if err := WriteFrame(&partialWriter{stalled: true}, result); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("stalled writer: %v", err)
	}
}
