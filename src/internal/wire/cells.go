package wire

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

// CellConn encodes and decodes the fixed-size cells inside the final TLS layer.
type CellConn struct {
	net.Conn
	readMutex, writeMutex sync.Mutex
	pending               []byte
	readCell              [cellSize]byte
	readOffset            int
}

func (connection *CellConn) Read(buffer []byte) (int, error) {
	if len(buffer) == 0 {
		return 0, nil
	}
	connection.readMutex.Lock()
	defer connection.readMutex.Unlock()
	if len(connection.pending) == 0 {
		count, err := io.ReadFull(connection.Conn, connection.readCell[connection.readOffset:])
		connection.readOffset += count
		if err != nil {
			return 0, err
		}
		connection.readOffset = 0
		cell := connection.readCell
		size := int(binary.BigEndian.Uint16(cell[:2]))
		if size == 0 || size > cellSize-2 {
			return 0, errors.New("invalid onion data cell")
		}
		connection.pending = cell[2 : 2+size]
	}
	bytesCopied := copy(buffer, connection.pending)
	connection.pending = connection.pending[bytesCopied:]
	return bytesCopied, nil
}
func (connection *CellConn) Write(buffer []byte) (int, error) {
	connection.writeMutex.Lock()
	defer connection.writeMutex.Unlock()
	total := 0
	for len(buffer) > 0 {
		var cell [cellSize]byte
		bytesCopied := copy(cell[2:], buffer)
		binary.BigEndian.PutUint16(cell[:2], uint16(bytesCopied))
		written, err := connection.Conn.Write(cell[:])
		if err != nil {
			return total, err
		}
		if written != len(cell) {
			return total, io.ErrShortWrite
		}
		total += bytesCopied
		buffer = buffer[bytesCopied:]
	}
	return total, nil
}
func (connection *CellConn) CloseWrite() error {
	if closer, ok := connection.Conn.(interface{ CloseWrite() error }); ok {
		return closer.CloseWrite()
	}
	return connection.Conn.Close()
}
