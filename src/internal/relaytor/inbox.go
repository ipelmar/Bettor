package relaytor

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"math/big"
	"time"

	"crypto/hkdf"
)

const InboxNamespace = "relaytor-inbox"

const inboxHeaderSize = 8 + 8 + 32 + ed25519.PublicKeySize + 12
const inboxMinimumSize = inboxHeaderSize + 16 + ed25519.SignatureSize

// InboxMailbox is addressed by the recipient's stable contact ID.
func InboxMailbox(recipient ContactID) string {
	return "/" + InboxNamespace + "/" + recipient.String()
}

func IsInboxMailbox(key string) bool {
	const prefix = "/" + InboxNamespace + "/"
	if len(key) != len(prefix)+base64.RawURLEncoding.EncodedLen(ed25519.PublicKeySize) || key[:len(prefix)] != prefix {
		return false
	}
	contact, err := ParseContactID(key[len(prefix):])
	return err == nil && contact.String() == key[len(prefix):]
}

// SealIncomingCall creates an encrypted and signed inbox value for the invite
// recipient. The DHT can verify its expiry and signature without reading it.
func SealIncomingCall(invite Invite, sender ed25519.PrivateKey, now time.Time) ([]byte, error) {
	if len(sender) != ed25519.PrivateKeySize || ContactForKey(sender) != invite.Sender || invite.Sender == invite.Recipient || invite.Recipient == (ContactID{}) {
		return nil, errors.New("incoming call sender key does not match invite")
	}
	curve := ecdh.X25519()
	ephemeralPrivate, err := curve.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	recipientPublic, err := curve.NewPublicKey(edwardsToMontgomery(invite.Recipient))
	if err != nil {
		return nil, err
	}
	shared, err := ephemeralPrivate.ECDH(recipientPublic)
	if err != nil {
		return nil, err
	}
	key, err := hkdf.Key(sha256.New, shared, nil, "bettor/relaytor/inbox/v1", 32)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	box, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, box.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	innerSignature := ed25519.Sign(sender, append([]byte("bettor/relaytor/incoming-call/v1\x00"), invite.Encode()...))
	plaintext := append([]byte(invite.Encode()), innerSignature...)
	ephemeralSignerPublic, ephemeralSignerPrivate, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	header := make([]byte, 16+32+ed25519.PublicKeySize)
	binary.BigEndian.PutUint64(header[:8], uint64(now.UnixNano()))
	binary.BigEndian.PutUint64(header[8:16], uint64(now.Add(OfferLifetime).UnixNano()))
	copy(header[16:48], ephemeralPrivate.PublicKey().Bytes())
	copy(header[48:], ephemeralSignerPublic)
	body := box.Seal(nil, nonce, plaintext, header)
	record := append(append(header, nonce...), body...)
	return append(record, ed25519.Sign(ephemeralSignerPrivate, record)...), nil
}

// OpenIncomingCall verifies the DHT record and decrypts its matching invite.
func OpenIncomingCall(recipientPrivate ed25519.PrivateKey, record []byte, now time.Time) (Invite, error) {
	var empty Invite
	if len(recipientPrivate) != ed25519.PrivateKeySize {
		return empty, errors.New("Relaytor contact key is missing")
	}
	recipient := ContactForKey(recipientPrivate)
	if err := (InboxValidator{}).Validate(InboxMailbox(recipient), record); err != nil {
		return empty, err
	}
	curve := ecdh.X25519()
	recipientPrivateCurve, err := contactPrivateKey(recipientPrivate)
	if err != nil {
		return empty, err
	}
	ephemeralPublic, err := curve.NewPublicKey(record[16:48])
	if err != nil {
		return empty, err
	}
	shared, err := recipientPrivateCurve.ECDH(ephemeralPublic)
	if err != nil {
		return empty, err
	}
	key, err := hkdf.Key(sha256.New, shared, nil, "bettor/relaytor/inbox/v1", 32)
	if err != nil {
		return empty, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return empty, err
	}
	box, err := cipher.NewGCM(block)
	if err != nil {
		return empty, err
	}
	end := len(record) - ed25519.SignatureSize
	nonceStart := 16 + 32 + ed25519.PublicKeySize
	encoded, err := box.Open(nil, record[nonceStart:inboxHeaderSize], record[inboxHeaderSize:end], record[:nonceStart])
	if err != nil {
		return empty, errors.New("cannot decrypt Relaytor inbox record")
	}
	inviteLength := len("relaytor1-") + 128
	if len(encoded) != inviteLength+ed25519.SignatureSize {
		return empty, errors.New("invalid encrypted Relaytor inbox payload")
	}
	inviteText := string(encoded[:inviteLength])
	invite, err := ParseInvite(inviteText)
	if err != nil || invite.Recipient != recipient ||
		!ed25519.Verify(invite.Sender[:], append([]byte("bettor/relaytor/incoming-call/v1\x00"), inviteText...), encoded[inviteLength:]) {
		return empty, errors.New("Relaytor inbox invite identity mismatch")
	}
	return invite, nil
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

func contactSharedSecret(local ed25519.PrivateKey, remote ContactID) ([]byte, error) {
	private, err := contactPrivateKey(local)
	if err != nil {
		return nil, err
	}
	public, err := ecdh.X25519().NewPublicKey(edwardsToMontgomery(remote))
	if err != nil {
		return nil, err
	}
	return private.ECDH(public)
}

func contactPrivateKey(local ed25519.PrivateKey) (*ecdh.PrivateKey, error) {
	seedHash := sha512.Sum512(local.Seed())
	scalar := append([]byte(nil), seedHash[:32]...)
	scalar[0] &= 248
	scalar[31] &= 127
	scalar[31] |= 64
	curve := ecdh.X25519()
	return curve.NewPrivateKey(scalar)
}

func edwardsToMontgomery(contact ContactID) []byte {
	encodedY := append([]byte(nil), contact[:]...)
	encodedY[31] &= 0x7f
	for left, right := 0, len(encodedY)-1; left < right; left, right = left+1, right-1 {
		encodedY[left], encodedY[right] = encodedY[right], encodedY[left]
	}
	y := new(big.Int).SetBytes(encodedY)
	prime := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 255), big.NewInt(19))
	if y.Cmp(prime) >= 0 {
		return make([]byte, 32)
	}
	numerator := new(big.Int).Add(big.NewInt(1), y)
	denominator := new(big.Int).Sub(big.NewInt(1), y)
	denominator.Mod(denominator, prime)
	inverse := new(big.Int).ModInverse(denominator, prime)
	if inverse == nil {
		return make([]byte, 32)
	}
	u := new(big.Int).Mul(numerator, inverse)
	u.Mod(u, prime)
	encodedU := u.FillBytes(make([]byte, 32))
	for left, right := 0, len(encodedU)-1; left < right; left, right = left+1, right-1 {
		encodedU[left], encodedU[right] = encodedU[right], encodedU[left]
	}
	return encodedU
}
