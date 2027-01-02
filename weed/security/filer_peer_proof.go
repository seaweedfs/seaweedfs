package security

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
)

const peerChallengeSize = 32

// NewPeerChallenge returns what a filer has to answer with a proof from
// ProvePeer, so that the proof of an earlier call is of no use.
func NewPeerChallenge() []byte {
	challenge := make([]byte, peerChallengeSize)
	_, _ = rand.Read(challenge) // never fails
	return challenge
}

// ProvePeer answers challenge for the filer that registers under address, its
// gRPC address, once with each key. A server at another address that passes the
// challenge on gets a proof that names this one.
func ProvePeer(challenge []byte, address string, keys ...SigningKey) (proofs [][]byte) {
	if len(challenge) != peerChallengeSize {
		return nil
	}
	for _, key := range keys {
		if len(key) > 0 {
			proofs = append(proofs, peerProof(challenge, address, key))
		}
	}
	return proofs
}

// IsPeerProven reports whether one of proofs was made with one of keys, for
// challenge and the filer at address.
func IsPeerProven(proofs [][]byte, challenge []byte, address string, keys ...SigningKey) bool {
	if len(proofs) > maxGrpcAdminAuthValues {
		proofs = proofs[:maxGrpcAdminAuthValues]
	}
	for _, want := range ProvePeer(challenge, address, keys...) {
		for _, proof := range proofs {
			if hmac.Equal(proof, want) {
				return true
			}
		}
	}
	return false
}

// peerProof signs with a key derived from the filer key, as AssignSigningKey
// does: anyone may ask for a proof, which must not pass for a token.
func peerProof(challenge []byte, address string, filerKey SigningKey) []byte {
	derived := hmac.New(sha256.New, filerKey)
	derived.Write([]byte("seaweedfs/filer/peer"))
	proof := hmac.New(sha256.New, derived.Sum(nil))
	proof.Write(challenge)
	proof.Write([]byte(address))
	return proof.Sum(nil)
}
