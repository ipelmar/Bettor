package node

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"bettor/src/internal/chatapi"
	"bettor/src/internal/relaytor"
)

func (localNode *RelayNode) relaytorBackend(dataDirectory string) (chatapi.Backend, error) {
	key, err := LoadRelaytorKey(dataDirectory)
	if err != nil {
		return chatapi.Backend{}, err
	}
	identity := relaytor.ContactForKey(key)
	return chatapi.Backend{
		Contact: identity.String(),
		Ready: func() bool {
			round := localNode.ActiveIdentity()
			return round != nil && round.Err() == nil && localNode.circuitHopCount() >= 2 &&
				round.VerifiedPeerCount() >= localNode.circuitHopCount()
		},
		Invite: func(contact string) (string, error) {
			recipient, err := relaytor.ParseContactID(contact)
			if err != nil {
				return "", err
			}
			invite, err := relaytor.NewInvite(identity, recipient)
			if err != nil {
				return "", err
			}
			return invite.Encode(), nil
		},
		Open: func(ctx context.Context, action, encoded string, notify func(string)) (net.Conn, string, error) {
			invite, err := relaytor.ParseInvite(encoded)
			if err != nil {
				return nil, "", err
			}
			listen := action == "listen"
			peer := invite.Sender
			if listen {
				peer = invite.Recipient
			}
			connection, err := localNode.OpenRelaytorSession(ctx, RelaytorSession{
				Invite: invite, PrivateKey: key, Listen: listen,
				OnPublished:  func() { notify("Offer published through Bettor") },
				OnOfferFound: func() { notify("Contact offer found") },
			})
			return connection, peer.String(), err
		},
		Ring: func(ctx context.Context, contact string, notify func(string)) (net.Conn, string, error) {
			recipient, err := relaytor.ParseContactID(contact)
			if err != nil {
				return nil, "", err
			}
			invite, err := relaytor.NewInvite(identity, recipient)
			if err != nil {
				return nil, "", err
			}
			if err := localNode.publishIncomingCall(ctx, invite, key); err != nil {
				return nil, "", err
			}
			notify("Incoming call published to the contact's encrypted Bettor inbox")
			connection, err := localNode.OpenRelaytorSession(ctx, RelaytorSession{
				Invite: invite, PrivateKey: key, Listen: true,
				OnPublished: func() { notify("Call is ringing through Relaytor") },
			})
			return connection, recipient.String(), err
		},
		Incoming: func(ctx context.Context) (string, string, bool, error) {
			invite, found, err := localNode.lookupIncomingCall(ctx, key)
			if err != nil || !found {
				return "", "", found, err
			}
			return invite.Encode(), invite.Sender.String(), true, nil
		},
	}, nil
}

// ServeRelaytorAPI serves an already bound local listener until ctx is canceled.
func (localNode *RelayNode) ServeRelaytorAPI(ctx context.Context, listener net.Listener, dataDirectory string) error {
	backend, err := localNode.relaytorBackend(dataDirectory)
	if err != nil {
		listener.Close()
		return err
	}
	return chatapi.Serve(ctx, listener, backend)
}

func (localNode *RelayNode) startRelaytorAPI(ctx context.Context, dataDirectory string) (func(), error) {
	directory := filepath.Join(dataDirectory, "control")
	if err := os.MkdirAll(directory, 0700); err != nil {
		return nil, err
	}
	if err := os.Chmod(directory, 0700); err != nil {
		return nil, err
	}
	socketPath := filepath.Join(directory, "relaytor.sock")
	if info, err := os.Lstat(socketPath); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return nil, errors.New("Relaytor socket path is occupied")
		}
		connection, err := net.DialTimeout("unix", socketPath, time.Second)
		if err == nil {
			connection.Close()
			return nil, errors.New("Relaytor API is already running for this node")
		}
		if !errors.Is(err, syscall.ECONNREFUSED) && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		if err := os.Remove(socketPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(socketPath, 0600); err != nil {
		listener.Close()
		return nil, err
	}
	backend, err := localNode.relaytorBackend(dataDirectory)
	if err != nil {
		listener.Close()
		return nil, err
	}
	apiContext, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := chatapi.Serve(apiContext, listener, backend); err != nil {
			fmt.Fprintf(os.Stderr, "Relaytor API: %v\n", err)
		}
	}()
	return func() { cancel(); <-done }, nil
}
