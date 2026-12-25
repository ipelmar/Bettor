package node

import (
	"crypto/ed25519"
	"errors"
	"os"
	"path/filepath"
)

func loadOrCreateTransportKey(dataDirectory string) (ed25519.PrivateKey, error) {
	return loadOrCreateKey(dataDirectory, "transport.seed")
}

// LoadRelaytorKey keeps the contact identity separate from the libp2p identity.
func LoadRelaytorKey(dataDirectory string) (ed25519.PrivateKey, error) {
	return loadOrCreateKey(dataDirectory, "relaytor.seed")
}

func loadOrCreateKey(dataDirectory, filename string) (ed25519.PrivateKey, error) {
	if err := os.MkdirAll(dataDirectory, 0700); err != nil {
		return nil, err
	}
	path := filepath.Join(dataDirectory, filename)
	seed, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		seed = randomBytes(ed25519.SeedSize)
		temporaryFile, err := os.CreateTemp(dataDirectory, ".seed-")
		if err != nil {
			return nil, err
		}
		defer os.Remove(temporaryFile.Name())
		_, err = temporaryFile.Write(seed)
		closeErr := temporaryFile.Close()
		if err != nil {
			return nil, err
		}
		if closeErr != nil {
			return nil, closeErr
		}
		if err = os.Link(temporaryFile.Name(), path); errors.Is(err, os.ErrExist) {
			return loadOrCreateKey(dataDirectory, filename)
		} else if err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	if len(seed) != ed25519.SeedSize {
		return nil, errors.New("invalid " + filename)
	}
	return ed25519.NewKeyFromSeed(seed), nil
}
