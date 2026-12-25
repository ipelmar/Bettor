package node

import (
	"context"
	"crypto/rand"
	"fmt"
	"math/big"
	"net"
	"time"
)

const privateCircuitSetupAttempts = 3

// openPrivateCircuit uses the regular nested TLS path builder. Only the final hop
// receives the Relaytor command, even when the command addresses a DHT record.
func (localNode *RelayNode) openPrivateCircuit(ctx context.Context, final *WorkTicket, command circuitCommand) (net.Conn, WorkTicket, error) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	hops := localNode.circuitHopCount()
	for {
		if err := ctx.Err(); err != nil {
			return nil, WorkTicket{}, err
		}
		if identity := localNode.ActiveIdentity(); identity != nil {
			peers := identity.ClosestRelayTickets(identity.self.RoutingID())
			required := hops
			if final != nil {
				if err := identity.AdmitVerifiedRelay(*final); err != nil {
					return nil, WorkTicket{}, fmt.Errorf("unverified Relaytor preparedCircuit relay: %w", err)
				}
				required--
				kept := peers[:0]
				for _, candidate := range peers {
					if candidate.Peer != final.Peer {
						kept = append(kept, candidate)
					}
				}
				peers = kept
			}
			if len(peers) >= required {
				var lastError error
				for range privateCircuitSetupAttempts {
					pathPool := append([]WorkTicket(nil), peers...)
					for index := range required {
						choice, err := rand.Int(rand.Reader, big.NewInt(int64(len(pathPool)-index)))
						if err != nil {
							return nil, WorkTicket{}, err
						}
						next := index + int(choice.Int64())
						pathPool[index], pathPool[next] = pathPool[next], pathPool[index]
					}
					path := append([]WorkTicket(nil), pathPool[:required]...)
					if final != nil {
						path = append(path, *final)
					}
					attempt, cancel := context.WithTimeout(ctx, 12*time.Second)
					unhook := context.AfterFunc(identity.Context, cancel)
					conn, _, buildError := localNode.buildCircuit(attempt, identity, hopCommand{Relaytor: &command}, path)
					unhook()
					cancel()
					if buildError == nil {
						return conn, path[len(path)-1], nil
					}
					lastError = buildError
					if ctx.Err() != nil || identity.Err() != nil {
						break
					}
				}
				if lastError != nil {
					return nil, WorkTicket{}, fmt.Errorf("Relaytor circuit setup failed after %d paths: %w", privateCircuitSetupAttempts, lastError)
				}
			}
		}
		select {
		case <-ctx.Done():
			return nil, WorkTicket{}, ctx.Err()
		case <-ticker.C:
		}
	}
}
