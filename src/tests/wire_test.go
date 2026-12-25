package tests

import (
	"bytes"
	"io"
	"net"
	"testing"

	"bettor/src/internal/wire"
)

func TestCellBoundaries(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	payload := bytes.Repeat([]byte("data"), 450)
	go func() { c := wire.CellConn{Conn: a}; c.Write(payload); a.Close() }()
	c := wire.CellConn{Conn: b}
	var got bytes.Buffer
	buf := make([]byte, 11)
	for {
		n, err := c.Read(buf)
		got.Write(buf[:n])
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(got.Bytes(), payload) {
		t.Fatal("data lost at cell boundary")
	}
}
