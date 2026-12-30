package nvme_test

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// A host that logs in with DH-HMAC-CHAP, SHA-256 and no DH group. It is written
// from the NVMe specifications (Base 2.0, "In-band authentication"; TCP
// Transport) and compared with the Linux host at v6.8, drivers/nvme. It uses
// nothing of the target's code, so both cannot be wrong in the same way.

const (
	askLogin = 1 << 17 // Connect response, dword 0: ATR, authentication required

	fcAuthSend    = 0x05
	fcAuthReceive = 0x06

	msgNegotiate = 0x0000 // type and id of a message, as big endian
	msgFailure2  = 0x00f0
	msgFailure1  = 0x00f1
	msgChallenge = 0x0101
	msgReply     = 0x0102
	msgSuccess1  = 0x0103
)

// got1 is what came for one command: the completion, with the data before it,
// or why there is none.
type got1 struct {
	status uint16
	dw0    uint32
	data   []byte
	cid    uint16 // of the command that this answers
	r2t    bool   // the target asks for the data of a write
	err    error  // the connection has ended, or no answer came
}

func (g got1) ok() bool { return g.err == nil && !g.r2t && g.status == 0 }

func (g got1) String() string {
	switch {
	case g.err != nil:
		return g.err.Error()
	case g.r2t:
		return "it asks for the data"
	}
	return fmt.Sprintf("status 0x%04x with %d bytes", g.status, len(g.data))
}

var errNoAnswer = errors.New("no answer")

// host is one connection of a host.
type host struct {
	conn  net.Conn
	in    chan got1
	ended atomic.Bool // by the target
	pair  hostPair
	queue uint16
	cid   uint16
	tid   uint16
	seen  []byte // all that the target has sent
}

func (r *oneHostRig) newHost(p hostPair) *host {
	r.t.Helper()
	client, server := net.Pipe()
	r.t.Cleanup(func() { _ = client.Close() })
	select {
	case r.conns <- server:
	case <-time.After(oneHostLimit):
		r.t.Fatal("the target did not accept a connection")
	}
	return hostOn(r.t, client, p)
}

// hostOn begins the NVMe/TCP connection of a host on conn. The target may close it
// at once, when too many are not in: then every command gets an error.
func hostOn(t *testing.T, conn net.Conn, p hostPair) *host {
	t.Helper()
	h := &host{conn: conn, in: make(chan got1, 8), pair: p, tid: 0x1234}
	err := h.pdu(0x00, 128, make([]byte, 120), nil)
	var kind byte
	if err == nil {
		kind, _, err = readPDU(conn)
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrClosedPipe) {
		h.ended.Store(true)
		return h
	}
	if err != nil || kind != 0x01 {
		t.Fatalf("no ICResp: type 0x%02x, %v", kind, err)
	}
	go h.read()
	return h
}

// pdu sends one PDU: its header of hlen bytes, with special behind the eight
// common ones, and its data.
func (h *host) pdu(kind, hlen byte, special, data []byte) error {
	b := append([]byte{kind, 0, hlen, 0, 0, 0, 0, 0}, special...)
	if len(data) > 0 {
		b[3] = hlen
	}
	b = append(b, data...)
	binary.LittleEndian.PutUint32(b[4:], uint32(len(b)))
	_ = h.conn.SetWriteDeadline(time.Now().Add(oneHostLimit))
	_, err := h.conn.Write(b) // a pipe: without an error the target has read all of it
	return err
}

func readPDU(r io.Reader) (kind byte, body []byte, err error) {
	var ch [8]byte
	if n, err := io.ReadFull(r, ch[:]); n > 0 && err != nil {
		return 0, nil, fmt.Errorf("a PDU cut after %d bytes: %v", n, err) // not an end between two PDUs
	} else if err != nil {
		return 0, nil, err
	}
	n := binary.LittleEndian.Uint32(ch[4:])
	if n < 8 || n > 1<<20 {
		return ch[0], nil, fmt.Errorf("a PDU of %d bytes", n)
	}
	body = make([]byte, n-8)
	if got, err := io.ReadFull(r, body); err != nil {
		return ch[0], nil, fmt.Errorf("a PDU cut after %d of %d bytes: %v", 8+got, n, err)
	}
	return ch[0], body, nil
}

func (h *host) read() {
	var data []byte
	for {
		kind, body, err := readPDU(h.conn)
		h.ended.Store(err != nil)
		switch {
		case err != nil:
			h.in <- got1{err: fmt.Errorf("the connection has ended (%w)", err), data: data}
			return
		case kind == 0x07 && len(body) >= 16: // data for the host
			data = append(data, body[16:]...)
		case kind == 0x09:
			h.in <- got1{r2t: true}
		case kind == 0x05 && len(body) == 16:
			h.in <- got1{cid: binary.LittleEndian.Uint16(body[12:]), status: binary.LittleEndian.Uint16(body[14:]), dw0: binary.LittleEndian.Uint32(body), data: data}
			data = nil
		default:
			h.in <- got1{err: fmt.Errorf("a PDU of type 0x%02x with %d bytes", kind, len(body))}
		}
	}
}

// wait is the next answer. Without one within limit it is errNoAnswer.
func (h *host) wait(limit time.Duration) got1 {
	select {
	case g := <-h.in:
		h.seen = append(binary.LittleEndian.AppendUint32(h.seen, g.dw0), g.data...)
		return g
	case <-time.After(limit):
		return got1{err: errNoAnswer}
	}
}

// command is a submission queue entry with its words 10 to 15.
func (h *host) command(op byte, fabrics byte, words ...uint32) []byte {
	h.cid++
	e := make([]byte, 64)
	e[0], e[1] = op, 0x40 // the data pointer is an SGL
	binary.LittleEndian.PutUint16(e[2:], h.cid)
	e[4] = 1 // namespace 1
	if op == 0x7f {
		e[4] = fabrics
	}
	for i, w := range words {
		binary.LittleEndian.PutUint32(e[40+4*i:], w)
	}
	return e
}

// send puts a command on the wire, with data in the capsule, or with room for
// up to back bytes that come back.
func (h *host) send(e, data []byte, back uint32) error {
	n, kind := back, byte(0x5a) // transport SGL
	if len(data) > 0 {
		n, kind = uint32(len(data)), 0x01 // in the capsule
	}
	binary.LittleEndian.PutUint32(e[32:], n)
	e[39] = kind
	return h.pdu(0x04, 72, e, data)
}

func (h *host) ask(e, data []byte, back uint32) got1 {
	if err := h.send(e, data, back); err != nil {
		return got1{err: fmt.Errorf("not sent, the connection has ended (%w)", err)}
	}
	return h.wait(oneHostLimit)
}

func (h *host) sendConnect(queue, controller uint16) error {
	h.queue = queue
	data := make([]byte, 1024)
	copy(data, h.pair.id[:])
	binary.LittleEndian.PutUint16(data[16:], controller)
	copy(data[256:512], oneHostSubsys)
	copy(data[512:768], h.pair.name)
	return h.send(h.command(0x7f, 0x01, uint32(queue)<<16, 31), data, 0)
}

func (h *host) connect(queue, controller uint16) got1 {
	if err := h.sendConnect(queue, controller); err != nil {
		return got1{err: err}
	}
	return h.wait(oneHostLimit)
}

// The security protocol of both login commands: E9h, specific 0101h.
const loginProtocol = 0xe9<<24 | 0x01<<16 | 0x01<<8

func (h *host) tell(message []byte) got1 {
	return h.ask(h.command(0x7f, fcAuthSend, loginProtocol, uint32(len(message))), message, 0)
}

func (h *host) hear() got1 {
	return h.ask(h.command(0x7f, fcAuthReceive, loginProtocol, 4096), nil, 4096)
}

// message says which one it is; ok: it is whole and of this login.
func (h *host) message(b []byte) (id int, ok bool) {
	if len(b) < 8 {
		return -1, false
	}
	return int(b[0])<<8 | int(b[1]), binary.LittleEndian.Uint16(b[4:]) == h.tid
}

// negotiation offers what the Linux host offers: SHA-256, 384 and 512, and the
// groups null and 2048 to 8192. The target chooses SHA-256 and null. The Linux
// target takes no offer of null alone.
func (h *host) negotiation() []byte {
	b := make([]byte, 8+64)
	b[1] = msgNegotiate & 0xff
	binary.LittleEndian.PutUint16(b[4:], h.tid)
	b[7] = 1                        // one protocol
	b[8], b[10], b[11] = 0x01, 3, 6 // DH-HMAC-CHAP, its hashes and groups
	copy(b[12:], []byte{1, 2, 3})
	copy(b[12+30:], []byte{0, 1, 2, 3, 4, 5})
	return b
}

type challenge struct {
	seq   uint32
	value []byte
}

// challenged begins the login and gives the target's challenge.
func (h *host) challenged() (challenge, error) {
	if g := h.tell(h.negotiation()); !g.ok() {
		return challenge{}, fmt.Errorf("negotiate: %v", g)
	}
	g := h.hear()
	if !g.ok() {
		return challenge{}, fmt.Errorf("challenge: %v", g)
	}
	b := g.data
	if id, ok := h.message(b); !ok || id != msgChallenge {
		return challenge{}, fmt.Errorf("want a challenge, got %x", b)
	}
	// hl, hash, group, length of the DH value, sequence number, value.
	if len(b) < 16+32 || b[6] != 32 || b[8] != 0x01 || b[9] != 0x00 || b[10] != 0 || b[11] != 0 {
		return challenge{}, fmt.Errorf("a challenge that is not SHA-256 without DH: %x", b)
	}
	return challenge{binary.LittleEndian.Uint32(b[12:]), bytes.Clone(b[16:48])}, nil
}

// keyOf takes a secret in Linux's form apart.
func keyOf(secret string) (key []byte, hash string, err error) {
	parts := strings.Split(secret, ":")
	if len(parts) != 4 || parts[0] != "DHHC-1" || parts[3] != "" {
		return nil, "", errors.New("not DHHC-1:HASH:KEY:")
	}
	b, err := base64.StdEncoding.DecodeString(parts[2])
	if err != nil {
		return nil, "", err
	}
	if len(b) != 36 || crc32.ChecksumIEEE(b[:32]) != binary.LittleEndian.Uint32(b[32:]) {
		return nil, "", fmt.Errorf("%d bytes, or a wrong check sum", len(b))
	}
	return b[:32], parts[1], nil
}

// proof is the answer of the host with this secret to the challenge.
func (h *host) proof(secret string, c challenge) []byte {
	key, hash, err := keyOf(secret)
	if err != nil {
		panic(err) // the tests check it before
	}
	if hash == "01" {
		m := hmac.New(sha256.New, key)
		m.Write([]byte(h.pair.name + "NVMe-over-Fabrics"))
		key = m.Sum(nil)
	}
	m := hmac.New(sha256.New, key)
	m.Write(c.value)
	var b []byte
	b = binary.LittleEndian.AppendUint32(b, c.seq)
	b = binary.LittleEndian.AppendUint16(b, h.tid)
	b = append(b, 0) // no secure channel
	b = append(b, "HostHost"+h.pair.name+"\x00"+oneHostSubsys...)
	m.Write(b)
	return m.Sum(nil)
}

// reply is the message that carries a proof, for a host that asks nothing of
// the target.
func (h *host) reply(proof []byte) []byte {
	b := make([]byte, 16, 16+64)
	b[0], b[1] = msgReply>>8, msgReply&0xff
	binary.LittleEndian.PutUint16(b[4:], h.tid)
	b[6] = byte(len(proof))
	b = append(b, proof...)
	return append(b, make([]byte, len(proof))...) // the place of a challenge of its own
}

// verdict is what came of a reply.
type verdict struct {
	in   bool // the target took it
	sent bool // the target has read the whole reply
	why  string
}

func (v verdict) String() string {
	return fmt.Sprintf("in %t, reply sent %t, %s", v.in, v.sent, v.why)
}

// judge sends the reply and hears what the target says to it.
func (h *host) judge(reply []byte) verdict {
	if err := h.send(h.command(0x7f, fcAuthSend, loginProtocol, uint32(len(reply))), reply, 0); err != nil {
		return verdict{why: fmt.Sprintf("not sent (%v)", err)}
	}
	g := h.wait(oneHostLimit)
	if !g.ok() {
		return verdict{sent: true, why: g.String()}
	}
	g = h.hear()
	if !g.ok() {
		return verdict{sent: true, why: g.String()}
	}
	id, ok := h.message(g.data)
	switch {
	case ok && id == msgSuccess1 && len(g.data) >= 16:
		return verdict{in: true, sent: true, why: "success"}
	case ok && id == msgFailure1:
		return verdict{sent: true, why: fmt.Sprintf("failure, reason %d, %d", g.data[6], g.data[7])}
	}
	return verdict{sent: true, why: fmt.Sprintf("neither success nor failure: %x", g.data)}
}

// The client alone: a secret and a proof worked out by another program from the
// text of the Linux host.
func TestLoginClientProof(t *testing.T) {
	h := &host{pair: hostPair{name: "nqn.2014-08.org.nvmexpress:uuid:00112233-4455-4677-8899-aabbccddeeff"}, tid: 0x0506}
	c := challenge{seq: 0x01020304}
	for i := range 32 {
		c.value = append(c.value, byte(100+i))
	}
	for secret, want := range map[string]string{
		"DHHC-1:00:AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh+KfiaR:": "33844f25c8f861d51db0bb0a621428fbc7dfa89b1dd5f04321526833a330f32a",
		"DHHC-1:01:AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh+KfiaR:": "047499485a9046888355d5619dfb476671edf5a19c2688d75f58bd42e1796ec2",
	} {
		if got := hex.EncodeToString(h.proof(secret, c)); got != want {
			t.Errorf("the proof with %s is %s, want %s", secret[:9], got, want)
		}
	}
}
