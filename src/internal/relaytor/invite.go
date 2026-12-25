// Package relaytor defines private invitations and short-lived DHT records.
package relaytor

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/ed25519"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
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

type ContactID [ed25519.PublicKeySize]byte

func ContactForKey(key ed25519.PrivateKey) ContactID {
	return ContactID(key.Public().(ed25519.PublicKey))
}

func (id ContactID) String() string {
	return base64.RawURLEncoding.EncodeToString(id[:])
}

func ParseContactID(text string) (ContactID, error) {
	var id ContactID
	data, err := base64.RawURLEncoding.Strict().DecodeString(text)
	if err != nil || len(data) != len(id) || ContactID(data) == (ContactID{}) {
		return id, errors.New("invalid Relaytor contact ID")
	}
	return ContactID(data), nil
}

type Invite struct {
	Sender, Recipient ContactID
	secret            [32]byte
}

func NewInvite(sender, recipient ContactID) (Invite, error) {
	if sender == recipient || sender == (ContactID{}) || recipient == (ContactID{}) {
		return Invite{}, errors.New("Relaytor needs two distinct contact IDs")
	}
	invite := Invite{Sender: sender, Recipient: recipient}
	rand.Read(invite.secret[:])
	return invite, nil
}

func (invite Invite) Encode() string {
	raw := append(append(append([]byte{}, invite.Sender[:]...), invite.Recipient[:]...), invite.secret[:]...)
	return invitePrefix + base64.RawURLEncoding.EncodeToString(raw)
}

func ParseInvite(text string) (Invite, error) {
	var invite Invite
	token, ok := strings.CutPrefix(text, invitePrefix)
	if !ok || len(token) != 128 {
		return invite, errors.New("invalid Relaytor invite")
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil || len(raw) != 96 {
		return invite, errors.New("invalid Relaytor invite")
	}
	invite = Invite{ContactID(raw[:32]), ContactID(raw[32:64]), [32]byte(raw[64:])}
	if invite.Sender == invite.Recipient || invite.Sender == (ContactID{}) ||
		invite.Recipient == (ContactID{}) || invite.secret == ([32]byte{}) {
		return Invite{}, errors.New("invalid Relaytor invite")
	}
	return invite, nil
}

func (invite Invite) derive(label string) []byte {
	// Fixed output length and SHA-256 ensure this cannot exceed HKDF's limit.
	key, _ := hkdf.Key(sha256.New, invite.secret[:], nil, "bettor/relaytor/v1/"+label, 32)
	return key
}

func (invite Invite) mailboxKey() ed25519.PrivateKey {
	return ed25519.NewKeyFromSeed(invite.derive("mailbox"))
}

func (invite Invite) Mailbox() string {
	return "/" + Namespace + "/" + base64.RawURLEncoding.EncodeToString(invite.mailboxKey().Public().(ed25519.PublicKey))
}

// SessionProtocol binds the end-to-end TLS handshake to this invitation.
func (invite Invite) SessionProtocol() string {
	return "relaytor/1/" + base64.RawURLEncoding.EncodeToString(invite.derive("tls"))
}

func (invite Invite) cipher() (cipher.AEAD, error) {
	block, err := aes.NewCipher(invite.derive("offer"))
	if err != nil {
		return nil, err
	}
	return cipher.NewGCMWithRandomNonce(block)
}

// SealOffer encrypts an offer and signs the record with an invite-specific key.
// Directory nodes can validate records without seeing their contents.
func (invite Invite) SealOffer(payload []byte, now time.Time) ([]byte, error) {
	if len(payload) > MaxRecordSize-minimumRecordSize {
		return nil, errors.New("Relaytor offer too large")
	}
	box, err := invite.cipher()
	if err != nil {
		return nil, err
	}
	header := binary.BigEndian.AppendUint64(nil, uint64(now.UnixNano()))
	header = binary.BigEndian.AppendUint64(header, uint64(now.Add(OfferLifetime).UnixNano()))
	record := box.Seal(append([]byte(nil), header...), nil, payload, header)
	return append(record, ed25519.Sign(invite.mailboxKey(), record)...), nil
}

func (invite Invite) OpenOffer(record []byte, now time.Time) ([]byte, error) {
	if err := validateRecord(invite.Mailbox(), record, now); err != nil {
		return nil, err
	}
	box, err := invite.cipher()
	if err != nil {
		return nil, err
	}
	return box.Open(nil, nil, record[recordHeaderSize:len(record)-ed25519.SignatureSize], record[:recordHeaderSize])
}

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
