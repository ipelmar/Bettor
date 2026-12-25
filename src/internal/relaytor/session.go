package relaytor

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"time"
)

// Authenticate pins the remote contact certificate and binds TLS to the invitation.
func (invite Invite) Authenticate(ctx context.Context, connection net.Conn, certificate tls.Certificate, listen bool) (*tls.Conn, error) {
	remote := invite.Sender
	if listen {
		remote = invite.Recipient
	}
	protocol := invite.SessionProtocol()
	config := &tls.Config{
		MinVersion:             tls.VersionTLS13,
		Certificates:           []tls.Certificate{certificate},
		NextProtos:             []string{protocol},
		SessionTicketsDisabled: true,
		VerifyConnection: func(state tls.ConnectionState) error {
			if state.NegotiatedProtocol != protocol || len(state.PeerCertificates) != 1 {
				return errors.New("Relaytor TLS session mismatch")
			}
			key, ok := state.PeerCertificates[0].PublicKey.(ed25519.PublicKey)
			if !ok || !bytes.Equal(key, remote[:]) {
				return errors.New("Relaytor contact authentication failed")
			}
			return nil
		},
	}
	var secured *tls.Conn
	if listen {
		config.ClientAuth = tls.RequireAnyClientCert
		secured = tls.Server(connection, config)
	} else {
		// The pinned contact key is the trust root for this connection.
		config.InsecureSkipVerify = true
		secured = tls.Client(connection, config)
	}

	handshake, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	deadline, _ := handshake.Deadline()
	connection.SetDeadline(deadline)
	if err := secured.HandshakeContext(handshake); err != nil {
		return nil, fmt.Errorf("authenticate Relaytor contact: %w", err)
	}
	// TLS 1.3 clients can finish locally before the server has checked the
	// client certificate. Wait for the server's encrypted acknowledgement.
	if listen {
		if _, err := secured.Write([]byte{1}); err != nil {
			return nil, err
		}
	} else {
		var acknowledgement [1]byte
		if _, err := io.ReadFull(secured, acknowledgement[:]); err != nil {
			return nil, err
		}
		if acknowledgement[0] != 1 {
			return nil, errors.New("invalid Relaytor handshake acknowledgement")
		}
	}
	connection.SetDeadline(time.Time{})
	return secured, nil
}
