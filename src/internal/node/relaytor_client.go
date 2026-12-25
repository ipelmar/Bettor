package node

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net"
	"time"

	"bettor/src/internal/relaytor"
	"bettor/src/internal/wire"
)

// RelaytorSession configures a single live conversation. The listening endpoint
// publishes the offer and the joining endpoint retrieves it through the overlay.
type RelaytorSession struct {
	Invite       relaytor.Invite
	PrivateKey   ed25519.PrivateKey
	Listen       bool
	OnPublished  func()
	OnOfferFound func()
}

type rendezvousOffer struct {
	Relay  WorkTicket
	Handle [32]byte
}

const relaytorCircuitSetupAttempts = 3

func (session RelaytorSession) validate() error {
	if len(session.PrivateKey) != ed25519.PrivateKeySize {
		return errors.New("Relaytor contact key is missing")
	}
	id := relaytor.ContactForKey(session.PrivateKey)
	if session.Listen && id != session.Invite.Sender || !session.Listen && id != session.Invite.Recipient {
		return errors.New("Relaytor invite doesn't match this contact identity and role")
	}
	return nil
}

func (localNode *RelayNode) OpenRelaytorSession(ctx context.Context, session RelaytorSession) (net.Conn, error) {
	if err := session.validate(); err != nil {
		return nil, err
	}
	if localNode.circuitHopCount() < 2 {
		return nil, errors.New("Relaytor requires at least two hops on each side")
	}
	var connection net.Conn
	var err error
	if session.Listen {
		connection, err = localNode.offerRelaytorSession(ctx, session)
	} else {
		connection, err = localNode.acceptRelaytorSession(ctx, session)
	}
	if err != nil {
		return nil, err
	}
	certificate, err := CreateTransportCertificate(session.PrivateKey)
	if err != nil {
		connection.Close()
		return nil, err
	}
	secured, err := session.Invite.Authenticate(ctx, connection, certificate, session.Listen)
	if err != nil {
		connection.Close()
		return nil, err
	}
	return secured, nil
}

// openRelaytorLeg uses the regular nested TLS path builder. Only the final hop
// receives the Relaytor command, even when the command addresses a DHT record.
func (localNode *RelayNode) openRelaytorLeg(ctx context.Context, final *WorkTicket, command relaytorCommand) (net.Conn, WorkTicket, error) {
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
					return nil, WorkTicket{}, fmt.Errorf("unverified Relaytor meeting relay: %w", err)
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
				for range relaytorCircuitSetupAttempts {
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
					return nil, WorkTicket{}, fmt.Errorf("Relaytor circuit setup failed after %d paths: %w", relaytorCircuitSetupAttempts, lastError)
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

func (localNode *RelayNode) offerRelaytorSession(ctx context.Context, session RelaytorSession) (net.Conn, error) {
	mailbox := session.Invite.Mailbox()
	connection, destination, err := localNode.openRelaytorLeg(ctx, nil, relaytorCommand{Action: "listen", Mailbox: mailbox})
	if err != nil {
		return nil, fmt.Errorf("open Relaytor publishing circuit: %w", err)
	}
	ready := false
	defer func() {
		if !ready {
			connection.Close()
		}
	}()
	stop := context.AfterFunc(ctx, func() { connection.Close() })
	defer stop()
	connection.SetDeadline(time.Now().Add(15 * time.Second))
	offer := rendezvousOffer{Relay: destination}
	if err := wire.ReadFrame(connection, &offer.Handle); err != nil {
		return nil, fmt.Errorf("reserve Relaytor meeting: %w", err)
	}
	payload, err := json.Marshal(offer)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	record, err := session.Invite.SealOffer(payload, now)
	if err != nil {
		return nil, err
	}
	if err := wire.WriteFrame(connection, record); err != nil {
		return nil, err
	}
	if err := readRelaytorReady(connection); err != nil {
		return nil, fmt.Errorf("publish Relaytor offer through circuit: %w", err)
	}
	if session.OnPublished != nil {
		session.OnPublished()
	}
	connection.SetDeadline(now.Add(relaytor.OfferLifetime))
	if err := readRelaytorReady(connection); err != nil {
		return nil, fmt.Errorf("wait for Relaytor contact: %w", err)
	}
	connection.SetDeadline(time.Time{})
	ready = true
	return connection, nil
}

func (localNode *RelayNode) acceptRelaytorSession(ctx context.Context, session RelaytorSession) (net.Conn, error) {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for {
		offer, err := localNode.lookupRelaytorOffer(ctx, session.Invite)
		if err == nil && offer != nil {
			if session.OnOfferFound != nil {
				session.OnOfferFound()
			}
			connection, _, err := localNode.openRelaytorLeg(ctx, &offer.Relay, relaytorCommand{Action: "join", Handle: offer.Handle})
			if err != nil {
				return nil, fmt.Errorf("join Relaytor meeting: %w", err)
			}
			return connection, nil
		}
		select {
		case <-ctx.Done():
			if err != nil {
				return nil, fmt.Errorf("Relaytor lookup stopped: %w (last lookup: %v)", ctx.Err(), err)
			}
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}
}

func (localNode *RelayNode) lookupRelaytorOffer(ctx context.Context, invite relaytor.Invite) (*rendezvousOffer, error) {
	connection, _, err := localNode.openRelaytorLeg(ctx, nil, relaytorCommand{Action: "lookup", Mailbox: invite.Mailbox()})
	if err != nil {
		return nil, err
	}
	defer connection.Close()
	stop := context.AfterFunc(ctx, func() { connection.Close() })
	defer stop()
	connection.SetReadDeadline(time.Now().Add(12 * time.Second))
	var record []byte
	if err := wire.ReadFrame(connection, &record); err != nil {
		return nil, err
	}
	if len(record) == 0 {
		return nil, nil
	}
	payload, err := invite.OpenOffer(record, time.Now())
	if err != nil {
		return nil, err
	}
	var offer rendezvousOffer
	if err := json.Unmarshal(payload, &offer); err != nil {
		return nil, err
	}
	if offer.Handle == ([32]byte{}) {
		return nil, errors.New("invalid Relaytor meeting handle")
	}
	return &offer, nil
}

func (localNode *RelayNode) publishIncomingCall(ctx context.Context, invite relaytor.Invite, sender ed25519.PrivateKey) error {
	record, err := relaytor.SealIncomingCall(invite, sender, time.Now())
	if err != nil {
		return err
	}
	connection, _, err := localNode.openRelaytorLeg(ctx, nil, relaytorCommand{
		Action: "inbox-publish", Mailbox: relaytor.InboxMailbox(invite.Recipient), Record: record,
	})
	if err != nil {
		return fmt.Errorf("open Relaytor inbox publication circuit: %w", err)
	}
	defer connection.Close()
	connection.SetReadDeadline(time.Now().Add(12 * time.Second))
	var published bool
	if err := wire.ReadFrame(connection, &published); err != nil {
		return fmt.Errorf("publish incoming call to Bettor DHT: %w", err)
	}
	if !published {
		return errors.New("Bettor DHT declined incoming call")
	}
	return nil
}

func (localNode *RelayNode) lookupIncomingCall(ctx context.Context, privateKey ed25519.PrivateKey) (relaytor.Invite, bool, error) {
	recipient := relaytor.ContactForKey(privateKey)
	connection, _, err := localNode.openRelaytorLeg(ctx, nil, relaytorCommand{
		Action: "inbox-lookup", Mailbox: relaytor.InboxMailbox(recipient),
	})
	if err != nil {
		return relaytor.Invite{}, false, fmt.Errorf("open Relaytor inbox lookup circuit: %w", err)
	}
	defer connection.Close()
	connection.SetReadDeadline(time.Now().Add(12 * time.Second))
	var record []byte
	if err := wire.ReadFrame(connection, &record); err != nil {
		return relaytor.Invite{}, false, fmt.Errorf("look up incoming Bettor call: %w", err)
	}
	if len(record) == 0 {
		return relaytor.Invite{}, false, nil
	}
	invite, err := relaytor.OpenIncomingCall(privateKey, record, time.Now())
	if err != nil {
		return relaytor.Invite{}, false, err
	}
	return invite, true, nil
}

func readRelaytorReady(connection net.Conn) error {
	var ready bool
	if err := wire.ReadFrame(connection, &ready); err != nil {
		return err
	}
	if !ready {
		return errors.New("Relaytor relay declined the request")
	}
	return nil
}
