package nvme

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"testing"
)

// The messages of the login. The bytes below are written out from the layouts in
// the Linux host (v6.8, include/linux/nvme.h and drivers/nvme/host/auth.c), not
// from the code under test; proof and text of the secret were computed apart.

const loginTID = 0xA1B2

func count(from, n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(from + i)
	}
	return b
}

// linuxNegotiate is what a Linux host sends: three hashes, six groups.
func linuxNegotiate() []byte {
	b := make([]byte, 72)
	copy(b, []byte{0, 0, 0, 0, 0xB2, 0xA1, 0, 1, 1, 0, 3, 6, 1, 2, 3})
	copy(b[12+30:], []byte{0, 1, 2, 3, 4, 5})
	return b
}

func linuxReply() []byte {
	b := make([]byte, 80)
	copy(b, []byte{1, 2, 0, 0, 0xB2, 0xA1, 32, 0, 0, 0, 0, 0, 9, 8, 7, 6})
	copy(b[16:], count(0x80, 32))
	return b
}

func with(b []byte, at int, v ...byte) []byte { copy(b[at:], v); return b }

func TestLoginNegotiate(t *testing.T) {
	other := func(id byte) []byte { // a protocol this target does not know stands first
		b := with(append(linuxNegotiate(), linuxNegotiate()[8:]...), 7, 2)
		b[8] = id
		return b
	}
	for name, c := range map[string]struct {
		in     []byte
		reason byte
	}{
		"as Linux sends it":            {linuxNegotiate(), 0},
		"our hash and group come last": {with(with(linuxNegotiate(), 12, 3, 2, 1), 42, 5, 4, 3, 2, 1, 0), 0},
		"another protocol first":       {other(0x7f), 0},
		"empty":                        {nil, loginWrongPayload},
		"one byte":                     {[]byte{0}, loginWrongPayload},
		"only the head":                {linuxNegotiate()[:8], loginWrongPayload},
		"one byte short":               {linuxNegotiate()[:71], loginWrongPayload},
		"one byte more":                {append(linuxNegotiate(), 0), loginWrongPayload},
		"no protocol":                  {with(linuxNegotiate()[:8], 7, 0), loginNotUsable},
		"says 255 protocols":           {with(linuxNegotiate(), 7, 255), loginWrongPayload},
		"only another protocol":        {with(linuxNegotiate(), 8, 0x7f), loginNotUsable},
		"wants a secure channel":       {with(linuxNegotiate(), 6, 1), loginConcat},
		"without our hash":             {with(linuxNegotiate(), 12, 2, 2, 3), loginHashUnusable},
		"our hash behind its count":    {with(linuxNegotiate(), 10, 2, 6, 2, 3, 1), loginHashUnusable},
		"no hash":                      {with(linuxNegotiate(), 10, 0), loginHashUnusable},
		"31 hashes":                    {with(linuxNegotiate(), 10, 31), loginWrongPayload},
		"without our group":            {with(linuxNegotiate(), 42, 1), loginGroupUnusable},
		"no group":                     {with(linuxNegotiate(), 11, 0), loginGroupUnusable},
		"31 groups":                    {with(linuxNegotiate(), 11, 31), loginWrongPayload},
		"a reply":                      {linuxReply(), loginWrongMessage},
		"a failure of the host":        {[]byte{0, 0xf0, 0, 0, 0xB2, 0xA1, 1, 1}, loginWrongMessage},
		"unknown":                      {with(linuxNegotiate(), 1, 0x55), loginWrongMessage},
	} {
		tid, reason := parseLoginNegotiate(c.in)
		if reason != c.reason {
			t.Errorf("%s: reason %#x; want %#x", name, reason, c.reason)
		}
		if reason == 0 && tid != loginTID {
			t.Errorf("%s: transaction %#x; want %#x", name, tid, loginTID)
		}
	}
}

func TestLoginReply(t *testing.T) {
	for name, c := range map[string]struct {
		in     []byte
		reason byte
	}{
		"as Linux sends it":         {linuxReply(), 0},
		"empty":                     {nil, loginWrongPayload},
		"only the head":             {linuxReply()[:16], loginWrongPayload},
		"one byte short":            {linuxReply()[:79], loginWrongPayload},
		"one byte more":             {append(linuxReply(), 0), loginWrongPayload},
		"no proof, and it says so":  {with(linuxReply()[:16], 6, 0), loginWrongPayload},
		"a longer hash":             {with(append(linuxReply(), make([]byte, 32)...), 6, 48), loginWrongPayload},
		"a DH value":                {with(append(linuxReply(), 1), 10, 1), loginWrongPayload},
		"says a DH value":           {with(linuxReply(), 10, 0xff, 0xff), loginWrongPayload},
		"of another transaction":    {with(linuxReply(), 4, 0xB3), loginWrongPayload},
		"the host wants our proof":  {with(linuxReply(), 8, 1), loginFailed}, // it would let us in without one
		"the first message again":   {linuxNegotiate(), loginWrongMessage},
		"our own challenge":         {with(linuxReply(), 1, 1), loginWrongMessage},
		"our own success":           {with(linuxReply(), 1, 3), loginWrongMessage},
		"the thanks of a host":      {with(make([]byte, 16), 0, 1, 4, 0, 0, 0xB2, 0xA1), loginWrongMessage},
		"a failure of the host":     {[]byte{0, 0xf0, 0, 0, 0xB2, 0xA1, 1, 1}, loginWrongMessage},
		"a reply of another family": {with(linuxReply(), 0, 0), loginWrongMessage},
	} {
		proof, reason := parseLoginReply(c.in, loginTID)
		if reason != c.reason {
			t.Errorf("%s: reason %#x; want %#x", name, reason, c.reason)
		}
		want := [loginHash]byte{}
		if c.reason == 0 {
			want = [loginHash]byte(count(0x80, 32))
		}
		if proof != want {
			t.Errorf("%s: proof %x; want %x", name, proof, want)
		}
	}
}

func TestLoginMessagesOfTheTarget(t *testing.T) {
	c := [loginHash]byte(count(0x40, 32))
	for name, m := range map[string]struct{ got, want []byte }{
		"challenge": {loginChallenge(loginTID, 0x01020304, c), append([]byte{1, 1, 0, 0, 0xB2, 0xA1, 32, 0, 1, 0, 0, 0, 4, 3, 2, 1}, c[:]...)},
		// Linux wants the length of the hash also where no proof of ours follows.
		"success": {loginSuccess(loginTID), append([]byte{1, 3, 0, 0, 0xB2, 0xA1, 32, 0, 0, 0, 0, 0, 0, 0, 0, 0}, make([]byte, 32)...)},
		"failure": {loginFailure(loginTID, loginHashUnusable), []byte{0, 0xf1, 0, 0, 0xB2, 0xA1, 1, 4}},
	} {
		if !bytes.Equal(m.got, m.want) {
			t.Errorf("%s: %x; want %x", name, m.got, m.want)
		}
	}
}

func TestLoginProof(t *testing.T) {
	const host, subsys = "nqn.2014-08.org.nvmexpress:uuid:11111111-2222-3333-4444-555555555555", "nqn.2026-12.example:v1"
	k, c := [loginHash]byte(count(0, 32)), [loginHash]byte(count(0x40, 32))
	good := loginProof(k, c, 0x01020304, loginTID, host, subsys)
	if got := hex.EncodeToString(good[:]); got != "06d71730335a173e393ad44992f0c3624dbf8924d37b68cf63a128d62b6470cd" {
		t.Errorf("proof %s", got)
	}
	other := k
	other[31]++
	for name, p := range map[string][loginHash]byte{
		"another secret":      loginProof(other, c, 0x01020304, loginTID, host, subsys),
		"another challenge":   loginProof(k, other, 0x01020304, loginTID, host, subsys),
		"another sequence":    loginProof(k, c, 0x01020305, loginTID, host, subsys),
		"another transaction": loginProof(k, c, 0x01020304, loginTID+1, host, subsys),
		"another host":        loginProof(k, c, 0x01020304, loginTID, host+"0", subsys),
		"another volume":      loginProof(k, c, 0x01020304, loginTID, host, subsys+"0"),
	} {
		if p == good {
			t.Errorf("%s gives the same proof", name)
		}
	}
	if got, want := loginSecretText(k), "DHHC-1:00:AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh+KfiaR:"; got != want {
		t.Errorf("text of the secret %q; want %q", got, want)
	}
}

// Whatever a stranger sends: no panic, and only the one length and form is good.
func FuzzLoginMessages(f *testing.F) {
	for _, b := range [][]byte{nil, linuxNegotiate(), linuxReply(), linuxNegotiate()[:9], linuxReply()[:17], with(linuxNegotiate(), 7, 255)} {
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		before := bytes.Clone(b)
		if tid, reason := parseLoginNegotiate(b); reason == 0 && (len(b) < 72 || len(b) != 8+64*int(b[7]) || b[0] != 0 || b[1] != 0 || b[6] != 0 || tid != binary.LittleEndian.Uint16(b[4:])) {
			t.Errorf("negotiate %x is good, transaction %#x", b, tid)
		}
		proof, reason := parseLoginReply(b, loginTID)
		if reason == 0 && (len(b) != 80 || b[0] != 1 || b[1] != 2 || !bytes.Equal(proof[:], b[16:48])) {
			t.Errorf("reply %x is good", b)
		}
		if reason != 0 && proof != [loginHash]byte{} {
			t.Errorf("reply %x is refused, and gives a proof", b)
		}
		if !bytes.Equal(b, before) {
			t.Error("the message was changed")
		}
	})
}
