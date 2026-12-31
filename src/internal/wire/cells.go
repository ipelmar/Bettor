package wire

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"time"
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
	deadlineMutex         sync.Mutex
	readDeadline          time.Time
	writeFailure          error
}

func (connection *CellConn) Read(buffer []byte) (int, error) {
	if len(buffer) == 0 {
		return 0, nil
	}
	connection.readMutex.Lock()
	defer connection.readMutex.Unlock()
	connection.deadlineMutex.Lock()
	expired := !connection.readDeadline.IsZero() && !time.Now().Before(connection.readDeadline)
	connection.deadlineMutex.Unlock()
	if expired {
		return 0, os.ErrDeadlineExceeded
	}
	if len(connection.pending) == 0 {
		count, err := io.ReadFull(connection.Conn, connection.readCell[connection.readOffset:])
		connection.readOffset += count
		if err != nil {
			return 0, err
		}
		connection.readOffset = 0
		cell := &connection.readCell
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
	if connection.writeFailure != nil {
		return 0, connection.writeFailure
	}
	total := 0
	var cell [cellSize]byte
	for len(buffer) > 0 {
		clear(cell[:])
		bytesCopied := copy(cell[2:], buffer)
		binary.BigEndian.PutUint16(cell[:2], uint16(bytesCopied))
		offset := 0
		for offset < len(cell) {
			written, err := connection.Conn.Write(cell[offset:])
			offset += written
			if err != nil || written == 0 {
				if err == nil {
					err = io.ErrShortWrite
				}
				if offset == len(cell) {
					total += bytesCopied
				}
				if offset > 0 && offset < len(cell) {
					connection.writeFailure = err
					_ = connection.Conn.Close()
				}
				return total, err
			}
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

func (connection *CellConn) SetReadDeadline(deadline time.Time) error {
	connection.deadlineMutex.Lock()
	defer connection.deadlineMutex.Unlock()
	if err := connection.Conn.SetReadDeadline(deadline); err != nil {
		return err
	}
	connection.readDeadline = deadline
	return nil
}

func (connection *CellConn) SetDeadline(deadline time.Time) error {
	connection.deadlineMutex.Lock()
	defer connection.deadlineMutex.Unlock()
	if err := connection.Conn.SetDeadline(deadline); err != nil {
		return err
	}
	connection.readDeadline = deadline
	return nil
}
