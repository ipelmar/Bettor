package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"testing"
)

type interruptedCell struct {
	net.Conn
	data        []byte
	interrupted bool
}

func (c *interruptedCell) Read(out []byte) (int, error) {
	if !c.interrupted {
		c.interrupted = true
		n := copy(out, c.data[:7])
		c.data = c.data[n:]
		return n, os.ErrDeadlineExceeded
	}
	if len(c.data) == 0 {
		return 0, io.EOF
	}
	n := copy(out, c.data)
	c.data = c.data[n:]
	return n, nil
}
func TestCellReadResumesAfterPartialTimeout(t *testing.T) {
	packet := make([]byte, cellSize)
	binary.BigEndian.PutUint16(packet, 10)
	copy(packet[2:], "hello cell")
	conn := &CellConn{Conn: &interruptedCell{data: packet}}
	out := make([]byte, 10)
	if _, err := conn.Read(out); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatal(err)
	}
	if n, err := conn.Read(out); err != nil || n != 10 || !bytes.Equal(out, []byte("hello cell")) {
		t.Fatalf("%d %v %q", n, err, out)
	}
}
