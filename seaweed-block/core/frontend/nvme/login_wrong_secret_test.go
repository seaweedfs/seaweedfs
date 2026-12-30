package nvme_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
)

// refusesAWrongSecret: bad is "" if the target has taken a reply with a wrong secret and
// the host is not in. Either the answer is failure 1, 1 and Identify is refused, or
// (ended) the target closes the connection where that answer was due, which Linux may
// do before it is out. Only a close between two PDUs is one: a PDU that is cut or
// malformed, a part of the answer, or silence is not. NOT VALID: nobody knows that the
// target had the reply. It answers the command that carries it first, so an end before
// that answer is no refusal.
func refusesAWrongSecret(h *host, secret string) (ended bool, bad string) {
	c, err := h.challenged()
	if err != nil {
		return false, fmt.Sprintf("NOT VALID: no challenge: %v", err)
	}
	g := h.tell(h.reply(h.proof(secret, c)))
	if g.err != nil || g.cid != h.cid {
		return false, fmt.Sprintf("NOT VALID: the target is not known to have the reply: %v, to command %d of %d", g, g.cid, h.cid)
	}
	if !g.ok() {
		return false, fmt.Sprintf("the command with a wrong secret: %v; want it taken and then answered with failure 1, 1", g)
	}
	if err := h.send(h.command(0x7f, fcAuthReceive, loginProtocol, 4096), nil, 4096); err != nil && !closedByTarget(err) {
		return false, fmt.Sprintf("the question after a wrong secret is not sent: %v", err)
	}
	g = h.wait(oneHostLimit) // also if it was not sent: the reader says how the connection ended
	if closedByTarget(g.err) && len(g.data) == 0 {
		return true, ""
	}
	if id, ok := h.message(g.data); g.err != nil || g.cid != h.cid || !g.ok() || !ok || id != msgFailure1 || g.data[6] != 1 || g.data[7] != 1 {
		return false, fmt.Sprintf("a wrong secret is answered with %v, %x; want failure 1, 1 or the end of the connection", g, g.data)
	}
	if g := h.ask(h.command(0x06, 0, 0), nil, 4096); g.ok() {
		return false, "Identify after a wrong secret is answered"
	}
	return false, ""
}

// closedByTarget: the other side has closed or reset the connection. readPDU gives
// these errors only between two PDUs.
func closedByTarget(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrClosedPipe) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE)
}

// The rule itself, against targets that do one thing each. The one that lets a wrong
// secret in is the control of the test against Linux.
func TestLoginClientJudgesAWrongSecret(t *testing.T) {
	message := func(id int, reason ...byte) []byte {
		b := make([]byte, 16)
		b[0], b[1] = byte(id>>8), byte(id)
		copy(b[6:], reason)
		return b
	}
	failure := message(msgFailure1, 1, 1)
	taken := func(s *scripted) error { return s.say(0, nil) }
	then := func(f func(s *scripted) error) func(*scripted) error {
		return func(s *scripted) error {
			if err := errors.Join(taken(s), s.next()); err != nil {
				return err
			}
			return f(s)
		}
	}
	raw := func(b ...byte) func(*scripted) error {
		return then(func(s *scripted) error { _, err := s.conn.Write(b); return err })
	}
	const wrongAnswer = "a wrong secret is answered with "
	for _, c := range []struct {
		name  string
		after func(s *scripted) error // what the target does with the reply; then it closes
		ended bool
		want  string // the beginning
	}{
		{"failure 1, 1", then(func(s *scripted) error { return s.say(0, failure) }), false, ""},
		{"the end after the reply", taken, true, ""},
		{"the end where the answer was due", then(func(*scripted) error { return nil }), true, ""},
		{"the end before the reply is answered", func(*scripted) error { return nil }, false, "NOT VALID: the target is not known to have the reply"},
		{"an answer to another command", func(s *scripted) error { s.cid++; return taken(s) }, false, "NOT VALID: the target is not known to have the reply"},
		{"it lets the wrong secret in", then(func(s *scripted) error { return s.say(0, message(msgSuccess1)) }), false, wrongAnswer},
		{"another reason", then(func(s *scripted) error { return s.say(0, message(msgFailure1, 1, 2)) }), false, wrongAnswer},
		{"the reply's command is refused", func(s *scripted) error { return s.say(2, nil) }, false, "the command with a wrong secret: "},
		{"failure 1, 1, and it serves", then(func(s *scripted) error {
			return errors.Join(s.say(0, failure), s.next(), s.say(0, make([]byte, 4096)))
		}), false, "Identify after a wrong secret is answered"},
		{"a header that is cut", raw(0x05, 0, 24), false, wrongAnswer},
		{"a header and no body", raw(0x05, 0, 24, 0, 24, 0, 0, 0), false, wrongAnswer},
		{"a PDU of a wrong length", raw(0x05, 0, 24, 0, 1, 0, 0, 0), false, wrongAnswer},
		{"a PDU that is not one", raw(0x7e, 0, 8, 0, 8, 0, 0, 0), false, wrongAnswer},
		{"the message without its end", then(func(s *scripted) error { return s.data(failure) }), false, wrongAnswer},
		{"silence", then(func(s *scripted) error { return s.next() }), false, wrongAnswer},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { // the limits are of its clock
				client, target := net.Pipe()
				done := make(chan error, 1)
				go func() {
					defer target.Close()
					s := &scripted{conn: target}
					err := s.untilTheReply()
					if err == nil {
						err = c.after(s)
					}
					done <- err
				}()
				h := hostOn(t, client, hostPair{name: "nqn.2014-08.org.example:one", id: [16]byte{15: 1}})
				ended, got := refusesAWrongSecret(h, someSecret())
				if ended != c.ended || c.want == "" && got != "" || !strings.HasPrefix(got, c.want) {
					t.Errorf("judged %q, by the end %t; want %q, %t", got, ended, c.want, c.ended)
				}
				_ = client.Close()
				if err := <-done; err != nil && (c.name != "silence" || !errors.Is(err, io.EOF)) {
					t.Errorf("NOT VALID: the target: %v", err)
				}
			})
		})
	}
}

// scripted is a target that speaks one login up to the reply, then as told.
type scripted struct {
	conn     net.Conn
	cid, tid uint16
	body     []byte
}

func (s *scripted) pdu(kind, hlen byte, body []byte) error {
	b := append([]byte{kind, 0, hlen, 0, 0, 0, 0, 0}, body...)
	binary.LittleEndian.PutUint32(b[4:], uint32(len(b)))
	_, err := s.conn.Write(b)
	return err
}

// next is the next command of the host.
func (s *scripted) next() error {
	_, body, err := readPDU(s.conn)
	if err != nil {
		return err
	}
	s.cid, s.body = binary.LittleEndian.Uint16(body[2:]), body[64:]
	return nil
}

func (s *scripted) data(message []byte) error {
	message = bytes.Clone(message)
	binary.LittleEndian.PutUint16(message[4:], s.tid)
	return s.pdu(0x07, 24, append(make([]byte, 16), message...))
}

// say ends the command that came last, with a message or without.
func (s *scripted) say(status byte, message []byte) error {
	if len(message) > 0 {
		if err := s.data(message); err != nil {
			return err
		}
	}
	end := make([]byte, 16)
	binary.LittleEndian.PutUint16(end[12:], s.cid)
	end[14] = status << 1
	return s.pdu(0x05, 24, end)
}

func (s *scripted) untilTheReply() error {
	if _, _, err := readPDU(s.conn); err != nil {
		return err
	}
	if err := errors.Join(s.pdu(0x01, 128, make([]byte, 120)), s.next()); err != nil {
		return err
	}
	s.tid = binary.LittleEndian.Uint16(s.body[4:])
	challenge := make([]byte, 48)
	challenge[0], challenge[1], challenge[6], challenge[8] = msgChallenge>>8, msgChallenge&0xff, 32, 1
	return errors.Join(s.say(0, nil), s.next(), s.say(0, challenge), s.next())
}
