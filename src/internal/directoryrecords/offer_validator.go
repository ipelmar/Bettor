// Package relaytor defines private invitations and short-lived DHT records.
package directoryrecords

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"strings"
	"time"
)

const Namespace = "relaytor"
const OfferLifetime = 2 * time.Minute
const MaxRecordSize = 16 << 10

const invitePrefix = "relaytor1-"
const recordHeaderSize = 8 + 8
const minimumRecordSize = recordHeaderSize + 12 + 16 + ed25519.SignatureSize

func IsMailbox(key string) bool { return mailboxPublicKey(key) != nil }

func mailboxPublicKey(key string) ed25519.PublicKey {
	token, ok := strings.CutPrefix(key, "/"+Namespace+"/")
	if !ok || len(token) != 43 {
		return nil
	}
	data, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil || len(data) != ed25519.PublicKeySize {
		return nil
	}
	return ed25519.PublicKey(data)
}

func validateRecord(key string, record []byte, now time.Time) error {
	publicKey := mailboxPublicKey(key)
	if publicKey == nil || len(record) < minimumRecordSize || len(record) > MaxRecordSize {
		return errors.New("invalid Relaytor record")
	}
	issued := time.Unix(0, int64(binary.BigEndian.Uint64(record)))
	expires := time.Unix(0, int64(binary.BigEndian.Uint64(record[8:])))
	if issued.After(now.Add(30*time.Second)) || !expires.After(now) ||
		!expires.After(issued) || expires.Sub(issued) > OfferLifetime {
		return errors.New("Relaytor offer expired or outside its time window")
	}
	payload := record[:len(record)-ed25519.SignatureSize]
	if !ed25519.Verify(publicKey, payload, record[len(payload):]) {
		return errors.New("invalid Relaytor record signature")
	}
	return nil
}

// Validator supplies Relaytor's record policy to libp2p Kademlia.
type Validator struct{}

func (Validator) Validate(key string, value []byte) error {
	return validateRecord(key, value, time.Now())
}

func (validator Validator) Select(key string, values [][]byte) (int, error) {
	best := -1
	for index, record := range values {
		if validator.Validate(key, record) == nil &&
			(best == -1 || binary.BigEndian.Uint64(record) > binary.BigEndian.Uint64(values[best])) {
			best = index
		}
	}
	if best == -1 {
		return 0, errors.New("no valid Relaytor offer")
	}
	return best, nil
}
