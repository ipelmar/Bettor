package node

import (
	"bettor/src/internal/chain"
	"bettor/src/internal/randomx"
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

type WorkTicket struct {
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

func (relayTicket WorkTicket) RoutingID() [32]byte {
	var proof [96]byte
	if len(relayTicket.Proof) <= hex.EncodedLen(len(proof)) {
		size, _ := hex.Decode(proof[:], []byte(relayTicket.Proof))
		return sha256.Sum256(proof[:size])
	}
	encoded, _ := hex.DecodeString(relayTicket.Proof)
	return sha256.Sum256(encoded)
}

func (relayTicket WorkTicket) workInputPrefix(anchor chain.WorkAnchor) []byte {
	encoded := []byte("bettor/mainnet/work/v1\x00")
	encoded = binary.BigEndian.AppendUint64(encoded, anchor.Height)
	encoded = append(encoded, anchor.Anchor[:]...)
	for _, field := range []string{string(relayTicket.Peer), relayTicket.Addr, relayTicket.Key} {
		encoded = binary.BigEndian.AppendUint32(encoded, uint32(len(field)))
		encoded = append(encoded, field...)
	}
	if relayTicket.Service {
		encoded = append(encoded, 1)
	} else {
		encoded = append(encoded, 0)
	}
	if relayTicket.Exit {
		return append(encoded, 1)
	}
	return append(encoded, 0)
}

func HashMeetsTarget(hash, target [32]byte) bool {
	for i := 0; i < 16; i++ {
		hash[i], hash[31-i] = hash[31-i], hash[i]
	}
	return bytes.Compare(hash[:], target[:]) <= 0
}
func workProofMessage(input []byte, work [32]byte) []byte {
	digest := sha256.New()
	digest.Write(input)
	digest.Write(work[:])
	return digest.Sum(nil)
}

func MineRelayTicket(ctx context.Context, anchor chain.WorkAnchor, base WorkTicket, transport lc.PrivKey, hash randomx.HashFunction) (WorkTicket, error) {
	secret := bls.KeyGen(randomBytes(32))
	defer secret.Zeroize()
	base.Anchor = anchor.Anchor
	base.Key = hex.EncodeToString(new(bls.P1Affine).From(secret).Compress())
	inputPrefix := base.workInputPrefix(anchor)
	for ; ctx.Err() == nil; base.Nonce++ {
		input := binary.LittleEndian.AppendUint64(inputPrefix, base.Nonce)
		digest, err := hash(anchor.Seed[:], input)
		if err != nil {
			return WorkTicket{}, err
		}
		if HashMeetsTarget(digest, anchor.Target) {
			base.Work = digest
			base.Proof = hex.EncodeToString(new(bls.P2Affine).Sign(secret, workProofMessage(input, digest), signatureDomain).Compress())
			signature, err := transport.Sign([]byte("bettor/owner/v1/" + base.Proof))
			if err != nil {
				return WorkTicket{}, err
			}
			base.OwnerSignature = hex.EncodeToString(signature)
			return base, nil
		}
	}
	return WorkTicket{}, ctx.Err()
}
func randomBytes(n int) []byte { encoded := make([]byte, n); rand.Read(encoded); return encoded }

func verifyRelayTicket(anchor chain.WorkAnchor, relayTicket WorkTicket, hash randomx.HashFunction) error {
	if relayTicket.Anchor != anchor.Anchor || !HashMeetsTarget(relayTicket.Work, anchor.Target) {
		return errors.New("wrong anchor or insufficient work")
	}
	if len(relayTicket.Key) != 96 || len(relayTicket.OwnerSignature) != 128 || len(relayTicket.Proof) != 192 || len(relayTicket.Addr) > 256 {
		return errors.New("invalid ticket lengths")
	}
	transportPublicKey, err := relayTicket.Peer.ExtractPublicKey()
	if err != nil || transportPublicKey.Type().String() != "Ed25519" {
		return errors.New("expected inline Ed25519 peer ID")
	}
	ownerSignature, err := hex.DecodeString(relayTicket.OwnerSignature)
	if err != nil {
		return err
	}
	ok, err := transportPublicKey.Verify([]byte("bettor/owner/v1/"+relayTicket.Proof), ownerSignature)
	if err != nil || !ok {
		return errors.New("invalid transport owner signature")
	}
	advertisedAddress, err := ma.NewMultiaddr(relayTicket.Addr)
	if err != nil {
		return err
	}
	protocols := advertisedAddress.Protocols()
	if len(protocols) != 2 || (protocols[0].Code != ma.P_IP4 && protocols[0].Code != ma.P_IP6) || protocols[1].Code != ma.P_TCP {
		return errors.New("expected an IP/TCP multiaddress")
	}
	key, _ := hex.DecodeString(relayTicket.Key)
	proofBytes, _ := hex.DecodeString(relayTicket.Proof)
	if hex.EncodeToString(key) != relayTicket.Key || hex.EncodeToString(proofBytes) != relayTicket.Proof {
		return errors.New("noncanonical proof encoding")
	}
	publicKey := new(bls.P1Affine).Uncompress(key)
	signature := new(bls.P2Affine).Uncompress(proofBytes)
	input := binary.LittleEndian.AppendUint64(relayTicket.workInputPrefix(anchor), relayTicket.Nonce)
	if publicKey == nil || signature == nil || !signature.Verify(true, publicKey, true, workProofMessage(input, relayTicket.Work), signatureDomain) {
		return errors.New("invalid unique signature")
	}
	digest, err := hash(anchor.Seed[:], input)
	if err != nil {
		return fmt.Errorf("verify RandomX: %w", err)
	}
	if digest != relayTicket.Work {
		return errors.New("incorrect RandomX solution")
	}
	return nil
}
