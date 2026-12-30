package nvme

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"hash/crc32"
)

// The messages of the login that NVMe itself has (DH-HMAC-CHAP, NVMe Base 2.0,
// 8.13.5), in the one form this target speaks: hash SHA-256, no DH group, and
// only the host shows itself. Nothing here knows a connection or a right.

const loginHash = 32 // bytes of the secret, of a challenge and of a proof

// Why a login failed, as the failure message tells it. 0 is none.
const (
	loginFailed         = 0x01
	loginNotUsable      = 0x02
	loginConcat         = 0x03
	loginHashUnusable   = 0x04
	loginGroupUnusable  = 0x05
	loginWrongPayload   = 0x06
	loginWrongMessage   = 0x07
	loginProtocol       = 0xe9    // SECP of both login commands
	loginNeeded         = 1 << 17 // ATR in the answer to a Connect
	loginChallengeBytes = 16 + loginHash
	loginSuccessBytes   = 16 + loginHash
	loginFailureBytes   = 8
)

// parseLoginNegotiate reads the first message of the host: its transaction, and
// that it can do what this target speaks.
func parseLoginNegotiate(b []byte) (transaction uint16, reason byte) {
	if reason := loginKind(b, 0, 0); reason != 0 {
		return 0, reason
	}
	if len(b) < 8 || len(b) != 8+64*int(b[7]) {
		return 0, loginWrongPayload
	}
	if b[6] != 0 {
		return 0, loginConcat
	}
	for p := b[8:]; len(p) > 0; p = p[64:] {
		if p[0] != 1 { // not DH-HMAC-CHAP
			continue
		}
		hashes, groups := int(p[2]), int(p[3])
		switch {
		case hashes > 30 || groups > 30:
			return 0, loginWrongPayload
		case bytes.IndexByte(p[4:4+hashes], 1) < 0: // SHA-256
			return 0, loginHashUnusable
		case bytes.IndexByte(p[34:34+groups], 0) < 0: // no DH
			return 0, loginGroupUnusable
		}
		return binary.LittleEndian.Uint16(b[4:]), 0
	}
	return 0, loginNotUsable
}

// parseLoginReply reads the host's proof.
func parseLoginReply(b []byte, transaction uint16) (proof [loginHash]byte, reason byte) {
	if reason := loginKind(b, 1, 2); reason != 0 {
		return proof, reason
	}
	if len(b) != 16+2*loginHash || b[6] != loginHash || b[10] != 0 || b[11] != 0 || binary.LittleEndian.Uint16(b[4:]) != transaction {
		return proof, loginWrongPayload
	}
	if b[8] != 0 { // it wants our proof, and we have none to give
		return proof, loginFailed
	}
	return [loginHash]byte(b[16:]), 0
}

func loginKind(b []byte, family, message byte) (reason byte) {
	if len(b) < 2 {
		return loginWrongPayload
	}
	if b[0] != family || b[1] != message {
		return loginWrongMessage
	}
	return 0
}

func loginHead(size int, family, message byte, transaction uint16) []byte {
	b := make([]byte, size)
	b[0], b[1] = family, message
	binary.LittleEndian.PutUint16(b[4:], transaction)
	return b
}

func loginChallenge(transaction uint16, sequence uint32, challenge [loginHash]byte) []byte {
	b := loginHead(loginChallengeBytes, 1, 1, transaction)
	b[6], b[8] = loginHash, 1 // SHA-256
	binary.LittleEndian.PutUint32(b[12:], sequence)
	copy(b[16:], challenge[:])
	return b
}

func loginSuccess(transaction uint16) []byte {
	b := loginHead(loginSuccessBytes, 1, 3, transaction)
	b[6] = loginHash
	return b
}

func loginFailure(transaction uint16, reason byte) []byte {
	b := loginHead(loginFailureBytes, 0, 0xf1, transaction)
	b[6], b[7] = 1, reason
	return b
}

// loginProof is what a host with this secret answers.
func loginProof(secret, challenge [loginHash]byte, sequence uint32, transaction uint16, hostNQN, subsysNQN string) (proof [loginHash]byte) {
	m := binary.LittleEndian.AppendUint32(challenge[:], sequence)
	m = binary.LittleEndian.AppendUint16(m, transaction)
	m = append(m, "\x00HostHost"+hostNQN+"\x00"+subsysNQN...)
	h := hmac.New(sha256.New, secret[:])
	h.Write(m)
	return [loginHash]byte(h.Sum(nil))
}

// loginSecretText is the secret in the form that a Linux host takes.
func loginSecretText(secret [loginHash]byte) string {
	b := binary.LittleEndian.AppendUint32(secret[:], crc32.ChecksumIEEE(secret[:]))
	return "DHHC-1:00:" + base64.StdEncoding.EncodeToString(b) + ":"
}
