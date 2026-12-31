package node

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

const DefaultHops = 3
const MaxHops = 8

func (localNode *RelayNode) circuitHopCount() int {
	if hops := localNode.hops.Load(); hops != 0 {
		return int(hops)
	}
	return DefaultHops
}
func (localNode *RelayNode) SetCircuitHopCount(hops int) error {
	if hops < 1 || hops > MaxHops {
		return fmt.Errorf("choose between 1 and %d hops", MaxHops)
	}
	localNode.hops.Store(int32(hops))
	return nil
}
func SelectCircuitPath(near []WorkTicket, service bool, hops int) ([]WorkTicket, error) {
	if hops < 1 || hops > MaxHops {
		return nil, errors.New("invalid circuit length")
	}
	pool := make([]WorkTicket, 0, len(near))
	seen := make(map[peer.ID]struct{}, len(near))
	exits := make([]int, 0, len(near))
	for _, ticket := range near {
		if _, exists := seen[ticket.Peer]; exists {
			continue
		}
		seen[ticket.Peer] = struct{}{}
		if (service && ticket.Service) || (!service && ticket.Exit) {
			exits = append(exits, len(pool))
		}
		pool = append(pool, ticket)
	}
	if len(pool) < hops {
		return nil, fmt.Errorf("need %d distinct verified peers, found %d", hops, len(pool))
	}
	if len(exits) == 0 {
		return nil, errors.New("no verified exit supports this destination")
	}
	choice, err := rand.Int(rand.Reader, big.NewInt(int64(len(exits))))
	if err != nil {
		return nil, err
	}
	exitIndex := exits[choice.Int64()]
	exit := pool[exitIndex]
	pool[exitIndex] = pool[len(pool)-1]
	pool = pool[:len(pool)-1]
	for index := range hops - 1 {
		choice, err := rand.Int(rand.Reader, big.NewInt(int64(len(pool)-index)))
		if err != nil {
			return nil, err
		}
		selected := index + int(choice.Int64())
		pool[index], pool[selected] = pool[selected], pool[index]
	}
	return append(pool[:hops-1], exit), nil
}

const circuitSetupAttempts = 3

func (localNode *RelayNode) openCircuit(ctx context.Context, identityRound *RelayIdentityRound, destination string) (net.Conn, error) {
	setupContext, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	stopOnRollover := context.AfterFunc(identityRound.Context, cancel)
	defer stopOnRollover()
	peers := identityRound.ClosestRelayTickets(identityRound.self.RoutingID())
	serviceDestination := destination == "service.bettor:80"
	hops := localNode.circuitHopCount()
	candidates := peers
	var lastError error
	for range circuitSetupAttempts {
		if err := setupContext.Err(); err != nil {
			return nil, err
		}
		path, err := SelectCircuitPath(candidates, serviceDestination, hops)
		if err != nil {
			if lastError == nil {
				return nil, err
			}
			// The topology may have only one eligible exit or exactly enough
			// relays. Allow a transient failure to recover on the original pool.
			candidates = peers
			path, err = SelectCircuitPath(candidates, serviceDestination, hops)
			if err != nil {
				return nil, err
			}
		}
		attemptContext, cancelAttempt := context.WithTimeout(setupContext, 10*time.Second)
		connection, suspect, err := localNode.buildCircuit(attemptContext, identityRound, hopCommand{Destination: destination}, path)
		cancelAttempt()
		if err == nil {
			return connection, nil
		}
		lastError = err
		candidates = slices.DeleteFunc(slices.Clone(candidates), func(ticket WorkTicket) bool {
			return ticket.Peer == suspect
		})
	}
	return nil, fmt.Errorf("circuit setup failed after %d attempts: %w", circuitSetupAttempts, lastError)
}

func (localNode *RelayNode) buildCircuit(ctx context.Context, identityRound *RelayIdentityRound, finalCommand hopCommand, path []WorkTicket) (net.Conn, peer.ID, error) {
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
		conn, err = OpenAuthenticatedTLSLayer(ctx, conn, relayTicket)
		if err != nil {
			return nil, relayTicket.Peer, err
		}
		command := finalCommand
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
