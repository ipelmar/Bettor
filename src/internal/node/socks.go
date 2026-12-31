package node

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"time"
)

func readSOCKSDestination(clientConnection net.Conn) (string, error) {
	var header [4]byte
	if _, err := io.ReadFull(clientConnection, header[:2]); err != nil {
		return "", err
	}
	if header[0] != 5 {
		return "", errors.New("expected SOCKS5")
	}
	methods := make([]byte, header[1])
	if _, err := io.ReadFull(clientConnection, methods); err != nil {
		return "", err
	}
	if !bytes.Contains(methods, []byte{0}) {
		clientConnection.Write([]byte{5, 255})
		return "", errors.New("no supported auth method")
	}
	if _, err := clientConnection.Write([]byte{5, 0}); err != nil {
		return "", err
	}
	if _, err := io.ReadFull(clientConnection, header[:]); err != nil {
		return "", err
	}
	if header[0] != 5 || header[2] != 0 {
		return "", rejectSOCKS(clientConnection, 1, "invalid SOCKS request")
	}
	if header[1] != 1 {
		return "", rejectSOCKS(clientConnection, 7, "expected CONNECT")
	}
	var host string
	var size int
	switch header[3] {
	case 1:
		size = 4
	case 4:
		size = 16
	case 3:
		if _, err := io.ReadFull(clientConnection, header[:1]); err != nil {
			return "", err
		}
		size = int(header[0])
	default:
		return "", rejectSOCKS(clientConnection, 8, "unknown address type")
	}
	if size == 0 {
		return "", rejectSOCKS(clientConnection, 8, "empty domain name")
	}
	addressBytes := make([]byte, size)
	if _, err := io.ReadFull(clientConnection, addressBytes); err != nil {
		return "", err
	}
	if header[3] == 3 {
		host = string(addressBytes)
	} else {
		host = net.IP(addressBytes).String()
	}
	if _, err := io.ReadFull(clientConnection, header[:2]); err != nil {
		return "", err
	}
	port := int(header[0])*256 + int(header[1])
	if port == 0 {
		return "", rejectSOCKS(clientConnection, 1, "invalid destination port")
	}
	return net.JoinHostPort(host, strconv.Itoa(port)), nil
}
func rejectSOCKS(connection net.Conn, status byte, message string) error {
	_, err := connection.Write([]byte{5, status, 0, 1, 0, 0, 0, 0, 0, 0})
	return errors.Join(errors.New(message), err)
}

func (localNode *RelayNode) ServeSOCKS(ctx context.Context, clientConnection net.Conn) {
	defer clientConnection.Close()
	clientConnection.SetDeadline(time.Now().Add(40 * time.Second))
	destination, err := readSOCKSDestination(clientConnection)
	if err != nil {
		return
	}
	response := []byte{5, 1, 0, 1, 0, 0, 0, 0, 0, 0}
	identityRound := localNode.active.Load()
	if identityRound == nil {
		localNode.traffic.Store("Waiting for identity")
		clientConnection.Write(response)
		return
	}
	conn, err := localNode.openCircuit(ctx, identityRound, destination)
	if err != nil {
		localNode.traffic.Store(err.Error())
		clientConnection.Write(response)
		return
	}
	defer conn.Close()
	stopProxy := context.AfterFunc(ctx, func() { conn.Close() })
	defer stopProxy()
	localNode.traffic.Store("Circuit connected")
	stop := context.AfterFunc(identityRound.circuitContext(), func() { clientConnection.Close(); conn.Close() })
	defer stop()
	response[1] = 0
	if _, err = clientConnection.Write(response); err != nil {
		return
	}
	clientConnection.SetDeadline(time.Time{})
	forwardBidirectionalTraffic(clientConnection, conn)
}
