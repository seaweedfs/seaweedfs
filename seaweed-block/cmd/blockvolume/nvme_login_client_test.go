//go:build subprocess && chunkstore_integration

package main_test

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"strings"

	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
)

const askLogin = 1 << 17 // Connect response, dword 0: authentication required

var errLoginFailed = errors.New("the target says that the login failed")

// nvmeLogin is the host's side of DH-HMAC-CHAP with SHA-256 and no DH group, on a
// queue whose Connect asked for it. Written from the NVMe specification: it takes
// nothing of the login from the target's code.
func nvmeLogin(r *nvme.Reader, w *nvme.Writer, secret, hostNQN, subNQN string) error {
	const transaction = 0x1234
	parts := strings.Split(secret, ":")
	if len(parts) != 4 || parts[0] != "DHHC-1" || parts[1] != "00" || parts[3] != "" {
		return fmt.Errorf("the target asks for a login, and the secret has not the form DHHC-1:00:KEY: (%d bytes)", len(secret))
	}
	key, err := base64.StdEncoding.DecodeString(parts[2])
	if err != nil || len(key) != 36 || crc32.ChecksumIEEE(key[:32]) != binary.LittleEndian.Uint32(key[32:]) {
		return fmt.Errorf("the key of the secret has %d bytes or a wrong check sum (%v)", len(key), err)
	}
	cid := uint16(0x100)
	command := func(kind uint8, n int) nvme.CapsuleCommand {
		cid++
		c := nvme.CapsuleCommand{OpCode: 0x7F, PRP: 0x40, FCType: kind, CID: cid, D10: 0xE9<<24 | 0x0101<<8, D11: uint32(n)}
		binary.LittleEndian.PutUint32(c.DPTR[8:], uint32(n))
		c.DPTR[15] = 0x5A // the data comes back
		if kind == 0x05 {
			c.DPTR[15] = 0x01 // the data is in the capsule
		}
		return c
	}
	tell := func(what string, message []byte) error {
		c := command(0x05, len(message))
		if err := w.SendWithData(0x4, 0, &c, 64, message); err != nil {
			return fmt.Errorf("the login, %s: %v", what, err)
		}
		resp, err := nvmeResponseErr(r)
		if err == nil && resp.Status != 0 {
			err = fmt.Errorf("status 0x%04x", resp.Status)
		}
		if err != nil {
			return fmt.Errorf("the login, %s: %v", what, err)
		}
		return nil
	}
	hear := func(what string, id uint16) ([]byte, error) {
		c := command(0x06, 4096)
		if err := w.SendHeaderOnly(0x4, &c, 64); err != nil {
			return nil, fmt.Errorf("the login, %s: %v", what, err)
		}
		var b []byte
		for {
			ch, err := r.Dequeue()
			if err != nil {
				return nil, fmt.Errorf("the login, %s: %v", what, err)
			}
			if ch.Type == 0x5 {
				var resp nvme.CapsuleResponse
				if err := r.Receive(&resp); err != nil || resp.Status != 0 {
					return nil, fmt.Errorf("the login, %s: status 0x%04x (%v)", what, resp.Status, err)
				}
				break
			}
			if ch.Type != 0x7 {
				return nil, fmt.Errorf("the login, %s: a PDU of type %#x", what, ch.Type)
			}
			if err := r.Receive(&nvme.C2HDataHeader{}); err != nil {
				return nil, fmt.Errorf("the login, %s: %v", what, err)
			}
			part := make([]byte, r.Length())
			if err := r.ReceiveData(part); err != nil {
				return nil, fmt.Errorf("the login, %s: %v", what, err)
			}
			b = append(b, part...)
		}
		if len(b) >= 16 && binary.BigEndian.Uint16(b) == 0x00F1 {
			return nil, fmt.Errorf("%w, reason %d, %d", errLoginFailed, b[6], b[7])
		}
		if len(b) < 16 || binary.BigEndian.Uint16(b) != id || binary.LittleEndian.Uint16(b[4:]) != transaction {
			return nil, fmt.Errorf("the login, %s: another message: %x", what, b[:min(len(b), 16)])
		}
		return b, nil
	}

	offer := make([]byte, 8+64)
	binary.LittleEndian.PutUint16(offer[4:], transaction)
	offer[7] = 1                                // one protocol
	offer[8], offer[10], offer[11] = 0x01, 1, 1 // DH-HMAC-CHAP, one hash, one group
	offer[12], offer[12+30] = 1, 0              // SHA-256, no DH
	if err := tell("the offer", offer); err != nil {
		return err
	}
	b, err := hear("the challenge", 0x0101)
	if err != nil {
		return err
	}
	if len(b) < 48 || b[6] != 32 || b[8] != 1 || b[9] != 0 {
		return fmt.Errorf("the login: a challenge that is not SHA-256 without DH: %x", b[:16])
	}
	m := hmac.New(sha256.New, key[:32])
	m.Write(b[16:48])
	m.Write(b[12:16]) // the sequence number
	m.Write(binary.LittleEndian.AppendUint16(nil, transaction))
	m.Write([]byte("\x00HostHost" + hostNQN + "\x00" + subNQN))
	reply := make([]byte, 16+64)
	binary.BigEndian.PutUint16(reply, 0x0102)
	binary.LittleEndian.PutUint16(reply[4:], transaction)
	reply[6] = 32
	copy(reply[16:], m.Sum(nil))
	if err := tell("the reply", reply); err != nil {
		return err
	}
	_, err = hear("the end", 0x0103)
	return err
}
