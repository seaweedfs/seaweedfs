package nvme_test

import (
	"bytes"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
)

// noDeadline is a connection whose deadlines never come.
type noDeadline struct{ net.Conn }

func (noDeadline) SetDeadline(time.Time) error { return nil }

func (noDeadline) SetReadDeadline(time.Time) error { return nil }

// A refusal behind the right proof is told to the next command, the fetch of the
// result, and then the connection ends; a host that may try again is told it at
// each fetch until it closes. Told to the proof itself, a Linux host
// sends one more message to a connection that is gone, and waits a minute.
func TestLoginRefusedAfterItsProofIsToldAtTheFetch(t *testing.T) {
	invalidHost := nvme.MakeStatusField(nvme.SCTCommandSpecific, nvme.SCConnectInvalidHost, true)
	busy := nvme.MakeStatusField(nvme.SCTCommandSpecific, nvme.SCConnectControllerBusy, false)
	for _, c := range []struct {
		name   string
		status uint16
	}{{"the right has ended", invalidHost}, {"the older session does not end", busy}} {
		for _, last := range []string{"the fetch", "the right proof again", "another command", "nothing", "the fetch, too late, with every timer held"} {
			t.Run(c.name+", "+last, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					var prepare []func(*nvme.Target)
					late := last == "the fetch, too late, with every timer held"
					if late {
						prepare = append(prepare, nvme.HoldLoginTimer)
					}
					r := newLoginRig(t, prepare...)
					a := r.grant("none", "vm-a")
					var release func()
					if c.status == busy {
						_, data, _ := r.connected("vm-a", a)
						release = r.store.hold(7)
						t.Cleanup(release)
						if err := data.send(data.command(0x01, 0, 7, 0, 0), bytes.Repeat([]byte{'x'}, int(nvme.DefaultBlockSize)), 0); err != nil {
							t.Fatal(err)
						}
						r.settle()
					}
					client, server := net.Pipe()
					t.Cleanup(func() { _ = client.Close() })
					if late {
						server = noDeadline{server}
					}
					r.conns <- server
					h := hostOn(t, client, a.hostPair)
					if g := h.connect(0, 0xffff); !g.ok() {
						t.Fatalf("the Connect: %v", g)
					}
					ch, err := h.challenged()
					if err != nil {
						t.Fatal(err)
					}
					if c.status == invalidHost {
						r.grant(a.right, "vm-b")
					}
					proof := h.reply(h.proof(a.secret, ch))
					if err := h.send(h.command(0x7f, fcAuthSend, loginProtocol, uint32(len(proof))), proof, 0); err != nil {
						t.Fatal(err)
					}
					if g := h.wait(time.Minute); !g.ok() {
						t.Fatalf("the proof: %v; want it taken", g)
					}
					if release != nil {
						release() // from now on the place is free
						r.settle()
					}
					if r.isEnded(h) {
						t.Fatal("the connection has ended with the proof")
					}
					switch last {
					case "the fetch":
						if g := h.hear(); g.err != nil || g.status != c.status || len(g.data) != 0 {
							t.Errorf("the fetch: %v; want status 0x%04x", g, c.status)
						}
						if c.status == busy {
							if g := h.hear(); g.err != nil || g.status != busy {
								t.Errorf("the fetch again: %v; want status 0x%04x", g, busy)
							}
							_ = client.Close()
						}
					case "the right proof again":
						if v := h.judge(proof); v.in || !v.sent {
							t.Errorf("the proof again: %v", v)
						}
					case "another command":
						if g := h.ask(h.command(0x06, 0, 0), nil, 4096); g.ok() {
							t.Error("Identify is answered")
						}
					case "nothing":
						pass(t, loginTime+time.Millisecond)
					default:
						pass(t, loginTime)
						if g := h.hear(); g.err == nil {
							t.Errorf("the fetch after its time: %v; want no answer", g)
						}
					}
					if !r.isEnded(h) {
						t.Error("the connection goes on")
					}
					if r.target.Right().Connected {
						t.Error("the refused host is in")
					}
				})
			})
		}
	}
}

// unread is a connection of the target whose host stops to read when stop is set:
// from then on what the target sends goes nowhere and waits.
type unread struct {
	net.Conn
	nobody net.Conn
	stop   atomic.Bool
}

func (u *unread) Write(b []byte) (int, error) {
	if u.stop.Load() {
		return u.nobody.Write(b)
	}
	return u.Conn.Write(b)
}

func (u *unread) SetDeadline(t time.Time) error {
	return errors.Join(u.Conn.SetDeadline(t), u.nobody.SetDeadline(t))
}

func (u *unread) SetWriteDeadline(t time.Time) error {
	return errors.Join(u.Conn.SetWriteDeadline(t), u.nobody.SetWriteDeadline(t))
}

func (u *unread) Close() error { return errors.Join(u.Conn.Close(), u.nobody.Close()) }

// A host that is refused after its proof and does not read the refusal keeps its
// place no longer than one that does not fetch it.
func TestLoginRefusedHostThatDoesNotReadLeavesItsPlace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newLoginRig(t)
		a := r.grant("none", "vm-a")
		_, data, _ := r.connected("vm-a", a)
		release := r.store.hold(7) // the older session does not end: the proof ends the first limit
		t.Cleanup(release)
		if err := data.send(data.command(0x01, 0, 7, 0, 0), bytes.Repeat([]byte{'x'}, int(nvme.DefaultBlockSize)), 0); err != nil {
			t.Fatal(err)
		}
		r.settle()
		client, server := net.Pipe()
		nobody, far := net.Pipe()
		t.Cleanup(func() { _, _ = client.Close(), far.Close() })
		conn := &unread{Conn: server, nobody: nobody}
		r.conns <- conn
		h := hostOn(t, client, a.hostPair)
		if g := h.connect(0, 0xffff); !g.ok() {
			t.Fatalf("the Connect: %v", g)
		}
		ch, err := h.challenged()
		if err != nil {
			t.Fatal(err)
		}
		proof := h.reply(h.proof(a.secret, ch))
		if g := h.ask(h.command(0x7f, fcAuthSend, loginProtocol, uint32(len(proof))), proof, 0); !g.ok() {
			t.Fatalf("the proof: %v; want it taken", g)
		}
		conn.stop.Store(true)
		if err := h.send(h.command(0x7f, fcAuthReceive, loginProtocol, 4096), nil, 4096); err != nil {
			t.Fatal(err)
		}
		r.settle()
		if h.ended.Load() {
			t.Fatal("NOT JUDGED: the answer to the fetch does not wait")
		}
		release()
		pass(t, loginTime+time.Millisecond)
		if !r.isEnded(h) {
			t.Error("the connection goes on after the time of the refusal")
		}
		var all []*raw
		for range openLogins {
			all = append(all, r.silent(nil))
		}
		if n := r.openOf(all); n != openLogins {
			t.Errorf("%d connections find a place, want %d: the refused one keeps its place", n, openLogins)
		}
		_ = far.Close() // the red run ends too
	})
}

// brokenDeadline is a connection that takes no deadline.
type brokenDeadline struct{ net.Conn }

func (brokenDeadline) SetDeadline(time.Time) error { return errors.New("no deadline") }

// Without its time limit a refused connection ends at once.
func TestLoginRefusedWithoutATimeLimitEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newLoginRig(t)
		a := r.grant("none", "vm-a")
		client, server := net.Pipe()
		t.Cleanup(func() { _ = client.Close() })
		r.conns <- brokenDeadline{server}
		h := hostOn(t, client, a.hostPair)
		if g := h.connect(0, 0xffff); !g.ok() {
			t.Fatalf("the Connect: %v", g)
		}
		ch, err := h.challenged()
		if err != nil {
			t.Fatal(err)
		}
		r.grant(a.right, "vm-b")
		proof := h.reply(h.proof(a.secret, ch))
		if err := h.send(h.command(0x7f, fcAuthSend, loginProtocol, uint32(len(proof))), proof, 0); err != nil {
			t.Fatal(err)
		}
		if !r.isEnded(h) {
			t.Error("the connection goes on without a time limit")
		}
	})
}
