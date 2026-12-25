package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math/big"
	"net"
	"slices"
	"time"

	"bettor/src/internal/wire"
	"github.com/libp2p/go-libp2p/core/peer"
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

const circuitSetupAttempts = 3

func (localNode *relayNode) openCircuit(ctx context.Context, identityRound *relayIdentityRound, destination string) (net.Conn, error) {
	setupContext, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	stopOnRollover := context.AfterFunc(identityRound.Context, cancel)
	defer stopOnRollover()
	peers := identityRound.closestRelayTickets(identityRound.self.routingID())
	serviceDestination := destination == "service.bettor:80"
	hops := localNode.circuitHopCount()
	candidates := peers
	var lastError error
	for range circuitSetupAttempts {
		if err := setupContext.Err(); err != nil {
			return nil, err
		}
		path, err := selectCircuitPath(candidates, serviceDestination, hops)
		if err != nil {
			if lastError == nil {
				return nil, err
			}
			// The topology may have only one eligible exit or exactly enough
			// relays. Allow a transient failure to recover on the original pool.
			candidates = peers
			path, err = selectCircuitPath(candidates, serviceDestination, hops)
			if err != nil {
				return nil, err
			}
		}
		attemptContext, cancelAttempt := context.WithTimeout(setupContext, 10*time.Second)
		connection, suspect, err := localNode.buildCircuit(attemptContext, identityRound, destination, path)
		cancelAttempt()
		if err == nil {
			return connection, nil
		}
		lastError = err
		candidates = slices.DeleteFunc(slices.Clone(candidates), func(ticket workTicket) bool {
			return ticket.Peer == suspect
		})
	}
	return nil, fmt.Errorf("circuit setup failed after %d attempts: %w", circuitSetupAttempts, lastError)
}

func (localNode *relayNode) buildCircuit(ctx context.Context, identityRound *relayIdentityRound, destination string, path []workTicket) (net.Conn, peer.ID, error) {
	first, err := localNode.openRelayStream(ctx, identityRound, path[0])
	if err != nil {
		return nil, path[0].Peer, err
	}
	circuitReady := false
	defer func() {
		if !circuitReady {
			first.Close()
		}
	}()
	deadline, _ := ctx.Deadline()
	first.SetDeadline(deadline)
	setupInterrupted := make(chan struct{})
	interruptSetup := context.AfterFunc(ctx, func() {
		first.SetDeadline(time.Now())
		close(setupInterrupted)
	})
	defer interruptSetup()
	conn := first
	for index, relayTicket := range path {
		conn, err = openAuthenticatedTLSLayer(ctx, conn, relayTicket)
		if err != nil {
			return nil, relayTicket.Peer, err
		}
		command := hopCommand{Destination: destination}
		suspect := relayTicket.Peer
		if index+1 < len(path) {
			command = hopCommand{Next: &path[index+1]}
			suspect = command.Next.Peer
		}
		if err := wire.WriteFrame(conn, command); err != nil {
			return nil, relayTicket.Peer, err
		}
		var ready bool
		if err := wire.ReadFrame(conn, &ready); err != nil {
			return nil, suspect, err
		}
		if !ready {
			return nil, suspect, errors.New("relay refused")
		}
	}
	if !interruptSetup() {
		<-setupInterrupted
		return nil, path[len(path)-1].Peer, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return nil, path[len(path)-1].Peer, err
	}
	first.SetDeadline(time.Time{})
	circuitReady = true
	return &wire.CellConn{Conn: conn}, "", nil
}
