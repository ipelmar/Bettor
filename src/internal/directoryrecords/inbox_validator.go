package directoryrecords

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"strings"
	"time"
)

const InboxNamespace = "relaytor-inbox"

const inboxHeaderSize = 8 + 8 + 32 + ed25519.PublicKeySize + 12
const inboxMinimumSize = inboxHeaderSize + 16 + ed25519.SignatureSize

func IsInboxMailbox(key string) bool {
	const prefix = "/" + InboxNamespace + "/"
	token, ok := strings.CutPrefix(key, prefix)
	if !ok || len(token) != 43 {
		return false
	}
	decoded, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil || len(decoded) != 32 {
		return false
	}
	for _, value := range decoded {
		if value != 0 {
			return true
		}
	}
	return false
}

// InboxValidator verifies inbox records without learning their invite secrets.
type InboxValidator struct{}

func (InboxValidator) Validate(key string, record []byte) error {
	if !IsInboxMailbox(key) || len(record) < inboxMinimumSize || len(record) > MaxRecordSize {
		return errors.New("invalid Relaytor inbox record")
	}
	now := time.Now()
	issued := time.Unix(0, int64(binary.BigEndian.Uint64(record[:8])))
	expires := time.Unix(0, int64(binary.BigEndian.Uint64(record[8:16])))
	if issued.After(now.Add(30*time.Second)) || !expires.After(now) || !expires.After(issued) || expires.Sub(issued) > OfferLifetime {
		return errors.New("Relaytor inbox call expired or outside its time window")
	}
	signerStart := 16 + 32
	signer := ed25519.PublicKey(record[signerStart : signerStart+ed25519.PublicKeySize])
	signedEnd := len(record) - ed25519.SignatureSize
	if !ed25519.Verify(signer, record[:signedEnd], record[signedEnd:]) {
		return errors.New("invalid Relaytor inbox signature")
	}
	return nil
}

func (validator InboxValidator) Select(key string, values [][]byte) (int, error) {
	best := -1
	for index, record := range values {
		if validator.Validate(key, record) == nil && (best == -1 || binary.BigEndian.Uint64(record[:8]) > binary.BigEndian.Uint64(values[best][:8])) {
			best = index
		}
	}
	if best == -1 {
		return 0, errors.New("no valid Relaytor inbox call")
	}
	return best, nil
}
