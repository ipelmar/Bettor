package node

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"math/big"
	"net"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
)

type streamConn struct{ network.Stream }

func (s streamConn) LocalAddr() net.Addr  { return overlayAddr(s.Conn().LocalPeer().String()) }
func (s streamConn) RemoteAddr() net.Addr { return overlayAddr(s.Conn().RemotePeer().String()) }

type overlayAddr string

func (overlayAddr) Network() string  { return "libp2p" }
func (a overlayAddr) String() string { return string(a) }

func CreateTransportCertificate(key ed25519.PrivateKey) (tls.Certificate, error) {
	template := x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().AddDate(1, 0, 0), KeyUsage: x509.KeyUsageDigitalSignature}
	encodedCertificate, err := x509.CreateCertificate(rand.Reader, &template, &template, key.Public(), key)
	return tls.Certificate{Certificate: [][]byte{encodedCertificate}, PrivateKey: key}, err
}
func OpenAuthenticatedTLSLayer(ctx context.Context, conn net.Conn, relayTicket WorkTicket) (*tls.Conn, error) {
	publicKey, err := relayTicket.Peer.ExtractPublicKey()
	if err != nil {
		return nil, err
	}
	pin, err := publicKey.Raw()
	if err != nil {
		return nil, err
	}
	// TLS CertificateVerify authenticates the handshake with this pinned peer key.
	configuration := &tls.Config{MinVersion: tls.VersionTLS13, InsecureSkipVerify: true, VerifyConnection: func(cs tls.ConnectionState) error {
		if len(cs.PeerCertificates) != 1 {
			return errors.New("expected one pinned certificate")
		}
		key, ok := cs.PeerCertificates[0].PublicKey.(ed25519.PublicKey)
		if !ok || !bytes.Equal(key, pin) {
			return errors.New("relay certificate pin mismatch")
		}
		return nil
	}}
	tlsConnection := tls.Client(conn, configuration)
	return tlsConnection, tlsConnection.HandshakeContext(ctx)
}
