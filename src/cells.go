package main

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
)

// The innermost TLS layer encrypts these fixed-length data cells, including
// the length field and zero padding. Each circuit carries one TCP stream.
const cellSize = 512

type cellConn struct {
	net.Conn
	readMu, writeMu sync.Mutex
	pending         []byte
}

func (c *cellConn) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	c.readMu.Lock()
	defer c.readMu.Unlock()
	if len(c.pending) == 0 {
		var cell [cellSize]byte
		if _, err := io.ReadFull(c.Conn, cell[:]); err != nil {
			return 0, err
		}
		size := int(binary.BigEndian.Uint16(cell[:2]))
		if size == 0 || size > cellSize-2 {
			return 0, errors.New("invalid onion data cell")
		}
		c.pending = cell[2 : 2+size]
	}
	n := copy(p, c.pending)
	c.pending = c.pending[n:]
	return n, nil
}
func (c *cellConn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	total := 0
	for len(p) > 0 {
		var cell [cellSize]byte
		n := copy(cell[2:], p)
		binary.BigEndian.PutUint16(cell[:2], uint16(n))
		written, err := c.Conn.Write(cell[:])
		if err != nil {
			return total, err
		}
		if written != len(cell) {
			return total, io.ErrShortWrite
		}
		total += n
		p = p[n:]
	}
	return total, nil
}
func (c *cellConn) CloseWrite() error {
	if closer, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return closer.CloseWrite()
	}
	return c.Conn.Close()
}
