package wire

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
)

// WriteFrame encodes a bounded JSON message with a four-byte length prefix.
func WriteFrame(writer io.Writer, message any) error {
	payload, err := json.Marshal(message)
	if err != nil {
		return err
	}
	if len(payload) > 128<<10 {
		return errors.New("frame too large")
	}
	packet := binary.BigEndian.AppendUint32(nil, uint32(len(payload)))
	packet = append(packet, payload...)
	for len(packet) > 0 {
		written, err := writer.Write(packet)
		if err != nil {
			return err
		}
		if written <= 0 || written > len(packet) {
			return io.ErrShortWrite
		}
		packet = packet[written:]
	}
	return nil
}

// ReadFrame decodes a bounded JSON message from its length-prefixed frame.
func ReadFrame(reader io.Reader, message any) error {
	var lengthPrefix [4]byte
	if _, err := io.ReadFull(reader, lengthPrefix[:]); err != nil {
		return err
	}
	payloadLength := binary.BigEndian.Uint32(lengthPrefix[:])
	if payloadLength > 128<<10 {
		return errors.New("oversized frame")
	}
	payload := make([]byte, payloadLength)
	if _, err := io.ReadFull(reader, payload); err != nil {
		return err
	}
	return json.Unmarshal(payload, message)
}
