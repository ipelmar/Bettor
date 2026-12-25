package main

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"time"

	"bettor/src/internal/wire"
	"github.com/libp2p/go-libp2p/core/network"
)

const relayProtocol = "/bettor/onion/2"

type hopCommand struct {
	Next        *workTicket
	Destination string
}

func (localNode *relayNode) openRelayStream(ctx context.Context, identityRound *relayIdentityRound, nextRelay workTicket) (net.Conn, error) {
	if err := localNode.host.Connect(ctx, ticketPeerAddress(nextRelay)); err != nil {
		return nil, err
	}
	stream, err := localNode.host.NewStream(ctx, nextRelay.Peer, relayProtocol)
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(20 * time.Second)
	if setupDeadline, ok := ctx.Deadline(); ok && setupDeadline.Before(deadline) {
		deadline = setupDeadline
	}
	stream.SetDeadline(deadline)
	if err := wire.WriteFrame(stream, identityRound.self); err != nil {
		stream.Reset()
		return nil, err
	}
	return streamConn{stream}, nil
}
func forwardBidirectionalTraffic(firstConnection, secondConnection net.Conn) {
	done := make(chan struct{}, 2)
	pump := func(destination, source net.Conn) {
		_, err := io.Copy(destination, source)
		if err != nil {
			firstConnection.SetDeadline(time.Now())
			secondConnection.SetDeadline(time.Now())
		} else if cw, ok := destination.(interface{ CloseWrite() error }); ok {
			cw.CloseWrite()
		} else {
			destination.Close()
		}
		done <- struct{}{}
	}
	go pump(firstConnection, secondConnection)
	go pump(secondConnection, firstConnection)
	<-done
	<-done
}

func (localNode *relayNode) handleRelayStream(identityRound *relayIdentityRound, stream network.Stream) error {
	var caller workTicket
	if err := wire.ReadFrame(stream, &caller); err != nil {
		return err
	}
	if caller.Peer != stream.Conn().RemotePeer() {
		return errors.New("relay caller mismatch")
	}
	if err := identityRound.admitVerifiedRelay(caller); err != nil {
		return err
	}
	layer := tls.Server(streamConn{stream}, &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{localNode.cert}, SessionTicketsDisabled: true})
	defer layer.Close()
	var command hopCommand
	if err := wire.ReadFrame(layer, &command); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(identityRound.Context, 12*time.Second)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	var next net.Conn
	var err error
	switch {
	case command.Next != nil && command.Destination == "":
		if command.Next.Peer == caller.Peer {
			return errors.New("adjacent relay repeated")
		}
		if err = identityRound.admitVerifiedRelay(*command.Next); err == nil {
			next, err = localNode.openRelayStream(ctx, identityRound, *command.Next)
		}
	case command.Next == nil && command.Destination != "":
		next, err = localNode.dialExitDestination(ctx, command.Destination)
	default:
		return errors.New("invalid hop command")
	}
	if err != nil {
		return err
	}
	defer next.Close()
	stop := context.AfterFunc(identityRound.circuitContext(), func() { next.Close() })
	defer stop()
	if err = wire.WriteFrame(layer, true); err != nil {
		return err
	}
	layer.SetDeadline(time.Time{})
	next.SetDeadline(time.Time{})
	if command.Next == nil {
		forwardBidirectionalTraffic(&wire.CellConn{Conn: layer}, next)
	} else {
		forwardBidirectionalTraffic(layer, next)
	}
	return nil
}
