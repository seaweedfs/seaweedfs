package nvme_test

import (
	"bytes"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
)

// statusTaken tells a host that its right has ended; statusBusy lets it try again.
const statusTaken = doNotRetry | 1<<9 | 0x84<<1

// kernelRepeats is how often Linux sends a login command again on the same
// connection when its status does not say Do Not Retry.
const kernelRepeats = 5

// proven is a login whose right proof was taken and which is refused all the same.
type proven struct {
	*loginRig
	a       granted
	h       *host
	proof   []byte
	status  uint16 // what its fetch must get
	release func() // ends the write that a queue of a still has in the store
}

// refusals are the ways to come there, on each kind of queue.
var refusals = []struct {
	name   string
	queue  uint16
	status uint16
}{
	{"admin queue, busy", 0, statusBusy},
	{"admin queue, taken away", 0, statusTaken},
	{"data queue, busy", 1, statusBusy},
	{"data queue, taken away", 1, statusTaken},
}

// newProven brings a login to its refusal. pause is the time between the
// challenge and the proof.
func newProven(t *testing.T, queue, status uint16, pause time.Duration) *proven {
	t.Helper()
	r := newLoginRig(t)
	p := &proven{loginRig: r, a: r.grant("none", "vm-a"), status: status, release: func() {}}
	controller := uint16(0xffff)
	if queue != 0 || status == statusBusy {
		_, data, n := r.connected("vm-a", p.a)
		if queue != 0 {
			controller = n
		}
		if status == statusBusy {
			p.release = r.store.hold(7)
			t.Cleanup(p.release)
			if err := data.send(data.command(0x01, 0, 7, 0, 0), bytes.Repeat([]byte{'x'}, int(nvme.DefaultBlockSize)), 0); err != nil {
				t.Fatal(err)
			}
			r.settle()
			if r.store.held() != 1 {
				t.Fatalf("%d writes are inside the store, want the held one", r.store.held())
			}
		}
	}
	h, _, c, ok := r.atChallenge("the login", p.a.hostPair, queue, controller)
	if !ok {
		t.FailNow()
	}
	pass(t, pause)
	switch {
	case status == statusTaken:
		r.grant(p.a.right, "vm-b")
	case queue != 0:
		// A data queue finds the volume busy while an attach waits for the last write.
		go func() { _, _ = r.target.Attach(p.a.right, "vm-b") }()
		r.settle()
	}
	p.h, p.proof = h, h.reply(h.proof(p.a.secret, c))
	if err := h.send(h.command(0x7f, fcAuthSend, loginProtocol, uint32(len(p.proof))), p.proof, 0); err != nil {
		t.Fatalf("the proof was not sent: %v", err)
	}
	if g := h.wait(time.Minute); !g.ok() {
		t.Fatalf(design+"the answer to the proof: %v; want success, the refusal belongs to the fetch", g)
	}
	if r.isEnded(h) {
		t.Fatal(design + "the connection has ended with the proof")
	}
	return p
}

// refused fetches, and wants the status and the end. A host that may try again
// fetches again by itself, as Linux does: it wants the same status each time, and
// the connection ends when the host closes it.
func (p *proven) refused() {
	p.t.Helper()
	p.fetch("the fetch")
	if p.status&doNotRetry == 0 {
		for i := range kernelRepeats {
			if i == 2 { // the volume is free from here on, if it was not before
				p.release()
				p.settle()
			}
			if p.isEnded(p.h) {
				p.t.Errorf(design+"the connection has ended before repeat %d of the fetch", i+1)
				return
			}
			p.fetch(fmt.Sprintf("repeat %d of the fetch", i+1))
		}
		if p.isEnded(p.h) {
			p.t.Error(design + "the connection has ended before the host closed it")
		}
		_ = p.h.conn.Close()
	}
	p.gone()
}

func (p *proven) fetch(what string) {
	p.t.Helper()
	if g := p.h.hear(); g.err != nil || g.status != p.status || len(g.data) != 0 {
		p.t.Errorf(design+"%s: %v; want status 0x%04x and no data", what, g, p.status)
	}
}

func (p *proven) gone() {
	p.t.Helper()
	if !p.isEnded(p.h) {
		p.t.Error(design + "the refused connection goes on")
	}
}

// places wants all of them free, each once.
func (p *proven) places() {
	p.t.Helper()
	p.settle()
	var all []*raw
	for range openLogins + 8 {
		all = append(all, p.silent(nil))
	}
	if n := p.openOf(all); n != openLogins {
		p.t.Errorf(design+"%d connections find a place after the refusal, want %d", n, openLogins)
	}
	pass(p.t, loginTime+time.Millisecond)
	if n := p.openOf(all); n != 0 {
		p.t.Errorf(design+"%d silent connections stay", n)
	}
}

// The refusal behind a right proof is decided once. What the volume does
// between the proof and the fetch changes nothing for this connection.
func TestLoginRefusalIsKept(t *testing.T) {
	between := []struct {
		name string
		do   func(*proven)
	}{
		{"nothing", func(*proven) {}},
		{"the last write ends", func(p *proven) { p.release() }},
		{"an attach", func(p *proven) {
			p.release()
			p.settle()
			p.grant(p.target.Right().Right, "vm-c")
		}},
		{"a save", func(p *proven) {
			p.release()
			p.settle()
			if err := p.target.Save(p.target.Right().Right); err != nil {
				p.t.Fatalf("the save: %v", err)
			}
		}},
	}
	for _, c := range refusals {
		for _, b := range between {
			t.Run(c.name+", "+b.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					p := newProven(t, c.queue, c.status, 0)
					b.do(p)
					p.settle()
					before := p.used()
					p.refused()
					if n := p.used() - before; n != 0 {
						t.Errorf(danger+"%d commands came to the store", n)
					}
					p.release()
					p.places()
				})
			})
		}
	}
}

// A host that does not fetch goes after 5 s, also when its first 5 s were used
// up before the refusal: by its own delay and by the wait for the older session.
func TestLoginRefusalNobodyFetches(t *testing.T) {
	for _, c := range refusals {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := newProven(t, c.queue, c.status, loginTime-time.Second)
				if c.queue == 0 && c.status == statusBusy {
					// 9 s after its accept: only the limit of the refusal can end it.
					pass(t, loginTime-time.Millisecond)
					if p.isEnded(p.h) {
						t.Error(design + "it ended before the 5 s from its refusal")
					}
					pass(t, 2*time.Millisecond)
				} else {
					pass(t, loginTime+time.Millisecond)
				}
				p.gone()
				p.release()
				p.places()
			})
		})
	}
}

// The 5 s begin at the refusal; a fetch does not begin them anew.
func TestLoginRefusalFetchedUntilTheLimit(t *testing.T) {
	for _, c := range refusals {
		if c.status&doNotRetry != 0 {
			continue // its first fetch is the end
		}
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := newProven(t, c.queue, c.status, 0)
				for range 4 {
					pass(t, time.Second)
					p.fetch("a fetch within the 5 s")
				}
				pass(t, time.Second-time.Millisecond)
				if p.isEnded(p.h) {
					t.Error(design + "it ended before the 5 s from its refusal")
				}
				pass(t, 2*time.Millisecond)
				p.gone()
				p.release()
				p.places()
			})
		})
	}
}

// A second proof, or another command, ends the refused connection and lets
// nobody in, also when the volume has become free.
func TestLoginRefusalThenAnotherCommand(t *testing.T) {
	for _, c := range refusals {
		for _, last := range []string{"the proof again", "another command"} {
			t.Run(c.name+", "+last, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					p := newProven(t, c.queue, c.status, 0)
					p.release()
					p.settle()
					if last == "the proof again" {
						if v := p.h.judge(p.proof); v.in {
							t.Errorf(danger+"the second proof was taken: %v", v)
						}
						p.gone()
					} else {
						p.out(c.name, p.h, p.a.secret)
					}
					p.places()
				})
			})
		}
	}
}
