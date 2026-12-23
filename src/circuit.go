package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math/big"
	"net"
	"time"

	"bettor/src/internal/wire"
)

const defaultHops = 3
const maxHops = 8

func (localNode *relayNode) circuitHopCount() int {
	if hops := localNode.hops.Load(); hops != 0 {
		return int(hops)
	}
	return defaultHops
}
func (localNode *relayNode) setCircuitHopCount(hops int) error {
	if hops < 1 || hops > maxHops {
		return fmt.Errorf("choose between 1 and %d hops", maxHops)
	}
	localNode.hops.Store(int32(hops))
	return nil
}
func selectCircuitPath(near []workTicket, service bool, hops int) ([]workTicket, error) {
	if hops < 1 || hops > maxHops {
		return nil, errors.New("invalid circuit length")
	}
	if len(near) < hops {
		return nil, fmt.Errorf("need %d verified peers, found %d", hops, len(near))
	}

	// Shuffle without replacement, then reserve one exit-capable identity.
	pool := append([]workTicket(nil), near...)
	for index := len(pool) - 1; index > 0; index-- {
		randomIndex, err := rand.Int(rand.Reader, big.NewInt(int64(index+1)))
		if err != nil {
			return nil, err
		}
		pool[index], pool[randomIndex.Int64()] = pool[randomIndex.Int64()], pool[index]
	}
	for index, relayTicket := range pool {
		if (service && relayTicket.Service) || (!service && relayTicket.Exit) {
			path := make([]workTicket, hops)
			path[hops-1] = relayTicket
			pool = append(pool[:index], pool[index+1:]...)
			copy(path[:hops-1], pool)
			return path, nil
		}
	}
	return nil, errors.New("no verified exit supports this destination")
}
func (localNode *relayNode) openCircuit(identityRound *relayIdentityRound, destination string) (net.Conn, error) {
	path, err := selectCircuitPath(identityRound.closestRelayTickets(identityRound.self.routingID()), destination == "service.bettor:80", localNode.circuitHopCount())
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(identityRound.Context, 30*time.Second)
	defer cancel()
	first, err := localNode.openRelayStream(ctx, identityRound, path[0])
	if err != nil {
		return nil, err
	}
	circuitReady := false
	defer func() {
		if !circuitReady {
			first.Close()
		}
	}()
	deadline, _ := ctx.Deadline()
	first.SetDeadline(deadline)
	conn := first
	for index, relayTicket := range path {
		conn, err = openAuthenticatedTLSLayer(ctx, conn, relayTicket)
		if err != nil {
			return nil, err
		}
		command := hopCommand{Destination: destination}
		if index+1 < len(path) {
			command = hopCommand{Next: &path[index+1]}
		}
		if err = wire.WriteFrame(conn, command); err != nil {
			return nil, err
		}
		var ready bool
		if err = wire.ReadFrame(conn, &ready); err != nil {
			return nil, err
		}
		if !ready {
			return nil, errors.New("relay refused")
		}
	}
	first.SetDeadline(time.Time{})
	circuitReady = true
	return &wire.CellConn{Conn: conn}, nil
}
