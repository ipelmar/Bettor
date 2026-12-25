package directoryrecords

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

const ProviderNamespace = "bettor-ipfs"
const ProviderRecordLifetime = 24 * time.Hour
const MaxProviderRecordSize = 64 << 10

type ProviderAdvertisement struct {
	BettorPeerID      string `json:"bettor_peer_id"`
	RelaytorContactID string `json:"relaytor_contact_id"`
}
type ProviderRecord struct {
	Issued    int64                   `json:"issued"`
	Expires   int64                   `json:"expires"`
	Providers []ProviderAdvertisement `json:"providers"`
	PublicKey string                  `json:"public_key"`
	Signature string                  `json:"signature"`
}

func ProviderKey(cid string) string { return "/" + ProviderNamespace + "/" + cid }
func IsProviderKey(key string) bool {
	const prefix = "/" + ProviderNamespace + "/"
	value, ok := strings.CutPrefix(key, prefix)
	return ok && len(value) > 10 && len(value) < 256 && !strings.Contains(value, "/")
}
func providerPayload(record ProviderRecord) []byte {
	record.Signature = ""
	payload, _ := json.Marshal(record)
	return payload
}

type ProviderValidator struct{}

func (ProviderValidator) Validate(key string, data []byte) error {
	if !IsProviderKey(key) || len(data) == 0 || len(data) > MaxProviderRecordSize {
		return errors.New("invalid Bettor-IPFS provider record")
	}
	var record ProviderRecord
	if err := json.Unmarshal(data, &record); err != nil {
		return err
	}
	now := time.Now()
	if record.Issued > now.Add(time.Minute).UnixNano() || record.Expires <= now.UnixNano() || record.Expires <= record.Issued || record.Expires-record.Issued > int64(ProviderRecordLifetime) {
		return errors.New("expired Bettor-IPFS provider record")
	}
	public, err := base64.RawURLEncoding.DecodeString(record.PublicKey)
	if err != nil || len(public) != ed25519.PublicKeySize {
		return errors.New("invalid provider signing key")
	}
	signature, err := base64.RawURLEncoding.DecodeString(record.Signature)
	if err != nil || !ed25519.Verify(ed25519.PublicKey(public), providerPayload(record), signature) {
		return errors.New("invalid provider signature")
	}
	if len(record.Providers) == 0 || len(record.Providers) > 128 {
		return errors.New("invalid provider list")
	}
	for _, provider := range record.Providers {
		if provider.BettorPeerID == "" || provider.RelaytorContactID == "" {
			return errors.New("provider identity is incomplete")
		}
	}
	return nil
}
func (ProviderValidator) Select(key string, values [][]byte) (int, error) {
	best := -1
	validator := ProviderValidator{}
	for index, value := range values {
		if validator.Validate(key, value) == nil && (best < 0 || len(value) > len(values[best])) {
			best = index
		}
	}
	if best < 0 {
		return 0, errors.New("no valid provider record")
	}
	return best, nil
}
