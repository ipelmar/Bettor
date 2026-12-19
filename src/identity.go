package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"

	lc "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
	bls "github.com/supranational/blst/bindings/go"
)

var signatureDomain = []byte("BETTOR_V1_BLS12381G2_XMD:SHA-256_SSWU_RO_WORK_ID")

type ticket struct {
	Anchor         [32]byte
	Peer           peer.ID
	Addr           string
	Service        bool
	Exit           bool
	Key            string
	Nonce          uint64
	Work           [32]byte
	Proof          string
	OwnerSignature string
}

func (t ticket) id() [32]byte { b, _ := hex.DecodeString(t.Proof); return sha256.Sum256(b) }

func (t ticket) prefix(e epoch) []byte {
	b := []byte("bettor/mainnet/work/v1\x00")
	b = binary.BigEndian.AppendUint64(b, e.Height)
	b = append(b, e.Anchor[:]...)
	for _, field := range []string{string(t.Peer), t.Addr, t.Key} {
		b = binary.BigEndian.AppendUint32(b, uint32(len(field)))
		b = append(b, field...)
	}
	if t.Service {
		b = append(b, 1)
	} else {
		b = append(b, 0)
	}
	if t.Exit {
		return append(b, 1)
	}
	return append(b, 0)
}

func meets(hash, target [32]byte) bool {
	for i := 0; i < 16; i++ {
		hash[i], hash[31-i] = hash[31-i], hash[i]
	}
	return bytes.Compare(hash[:], target[:]) <= 0
}
func proofMessage(input []byte, work [32]byte) []byte {
	h := sha256.New()
	h.Write(input)
	h.Write(work[:])
	return h.Sum(nil)
}

func mine(ctx context.Context, e epoch, base ticket, transport lc.PrivKey, hash workHash) (ticket, error) {
	secret := bls.KeyGen(randBytes(32))
	defer secret.Zeroize()
	base.Anchor = e.Anchor
	base.Key = hex.EncodeToString(new(bls.P1Affine).From(secret).Compress())
	prefix := base.prefix(e)
	for ; ctx.Err() == nil; base.Nonce++ {
		input := binary.LittleEndian.AppendUint64(prefix, base.Nonce)
		h, err := hash(e.Seed[:], input)
		if err != nil {
			return ticket{}, err
		}
		if meets(h, e.Target) {
			base.Work = h
			base.Proof = hex.EncodeToString(new(bls.P2Affine).Sign(secret, proofMessage(input, h), signatureDomain).Compress())
			signature, err := transport.Sign([]byte("bettor/owner/v1/" + base.Proof))
			if err != nil {
				return ticket{}, err
			}
			base.OwnerSignature = hex.EncodeToString(signature)
			return base, nil
		}
	}
	return ticket{}, ctx.Err()
}
func randBytes(n int) []byte { b := make([]byte, n); rand.Read(b); return b }

func verify(e epoch, t ticket, hash workHash) error {
	if t.Anchor != e.Anchor || !meets(t.Work, e.Target) {
		return errors.New("wrong anchor or insufficient work")
	}
	if len(t.Key) != 96 || len(t.OwnerSignature) != 128 || len(t.Proof) != 192 || len(t.Addr) > 256 {
		return errors.New("invalid ticket lengths")
	}
	pub, err := t.Peer.ExtractPublicKey()
	if err != nil || pub.Type().String() != "Ed25519" {
		return errors.New("expected inline Ed25519 peer ID")
	}
	owner, err := hex.DecodeString(t.OwnerSignature)
	if err != nil {
		return err
	}
	ok, err := pub.Verify([]byte("bettor/owner/v1/"+t.Proof), owner)
	if err != nil || !ok {
		return errors.New("invalid transport owner signature")
	}
	addr, err := ma.NewMultiaddr(t.Addr)
	if err != nil {
		return err
	}
	protocols := addr.Protocols()
	if len(protocols) != 2 || (protocols[0].Code != ma.P_IP4 && protocols[0].Code != ma.P_IP6) || protocols[1].Code != ma.P_TCP {
		return errors.New("expected an IP/TCP multiaddress")
	}
	key, _ := hex.DecodeString(t.Key)
	sig, _ := hex.DecodeString(t.Proof)
	if hex.EncodeToString(key) != t.Key || hex.EncodeToString(sig) != t.Proof {
		return errors.New("noncanonical proof encoding")
	}
	pk := new(bls.P1Affine).Uncompress(key)
	s := new(bls.P2Affine).Uncompress(sig)
	input := binary.LittleEndian.AppendUint64(t.prefix(e), t.Nonce)
	if pk == nil || s == nil || !s.Verify(true, pk, true, proofMessage(input, t.Work), signatureDomain) {
		return errors.New("invalid unique signature")
	}
	h, err := hash(e.Seed[:], input)
	if err != nil {
		return fmt.Errorf("verify RandomX: %w", err)
	}
	if h != t.Work {
		return errors.New("incorrect RandomX solution")
	}
	return nil
}
