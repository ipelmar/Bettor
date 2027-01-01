package wire

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"
)

type shortCellWriter struct {
	net.Conn
	output bytes.Buffer
	fail   error
	closed bool
}

func (writer *shortCellWriter) Write(data []byte) (int, error) {
	n, _ := writer.output.Write(data[:min(17, len(data))])
	return n, writer.fail
}
func (writer *shortCellWriter) Close() error { writer.closed = true; return nil }
func TestCellWriteCompletesShortWrites(t *testing.T) {
	transport := new(shortCellWriter)
	conn := &CellConn{Conn: transport}
	payload := bytes.Repeat([]byte("a"), 700)
	if n, err := conn.Write(payload); n != len(payload) || err != nil {
		t.Fatalf("Write=%d, %v", n, err)
	}
	if transport.output.Len() != 2*cellSize {
		t.Fatal(transport.output.Len())
	}
}
func TestPartialFailedCellCannotBeRetriedAsNewCell(t *testing.T) {
	transport := &shortCellWriter{fail: io.ErrClosedPipe}
	conn := &CellConn{Conn: transport}
	if n, err := conn.Write([]byte("test")); n != 0 || !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("Write=%d, %v", n, err)
	}
	if n, err := conn.Write([]byte("retry")); n != 0 || !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("retry=%d, %v", n, err)
	}
	if !transport.closed || transport.output.Len() != 17 {
		t.Fatal("partial cell stream remained writable")
	}
}
func TestCellReadDeadlineAppliesToBufferedPayload(t *testing.T) {
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	connection := &CellConn{Conn: left, pending: []byte("data")}
	if err := connection.SetReadDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	var output [4]byte
	if _, err := connection.Read(output[:]); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatal(err)
	}
	if err := connection.SetReadDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(connection, output[:]); err != nil || string(output[:]) != "data" {
		t.Fatalf("%q %v", output, err)
	}
}

type countingCellWriter struct {
	net.Conn
	output bytes.Buffer
	calls  int
}

func (w *countingCellWriter) Write(data []byte) (int, error) { w.calls++; return w.output.Write(data) }
func TestCellsBatchWithoutChangingWireBytes(t *testing.T) {
	transport := new(countingCellWriter)
	conn := &CellConn{Conn: transport}
	payload := bytes.Repeat([]byte("payload"), 10000)
	if n, err := conn.Write(payload); err != nil || n != len(payload) {
		t.Fatalf("%d %v", n, err)
	}
	expectedCells := (len(payload) + 509) / 510
	if transport.calls != (expectedCells+31)/32 {
		t.Fatalf("writes=%d cells=%d", transport.calls, expectedCells)
	}
	raw := transport.output.Bytes()
	var decoded []byte
	for len(raw) > 0 {
		n := int(raw[0])<<8 | int(raw[1])
		decoded = append(decoded, raw[2:2+n]...)
		for _, padding := range raw[2+n : 512] {
			if padding != 0 {
				t.Fatal("nonzero padding")
			}
		}
		raw = raw[512:]
	}
	if !bytes.Equal(decoded, payload) {
		t.Fatal("changed payload")
	}
}
