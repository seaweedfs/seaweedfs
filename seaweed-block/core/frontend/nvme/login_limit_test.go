package nvme_test

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
)

// raw is a connection that need not speak NVMe.
type raw struct {
	conn  net.Conn
	ended atomic.Bool // by the target
}

// silent opens a connection and sends no more than first.
func (r *loginRig) silent(first []byte) *raw {
	r.t.Helper()
	client, server := net.Pipe()
	r.t.Cleanup(func() { _ = client.Close() })
	select {
	case r.conns <- server:
	case <-time.After(oneHostLimit):
		r.t.Fatal("the target did not accept a connection")
	}
	h := &raw{conn: client}
	go func() {
		_, _ = client.Write(first)
		_, _ = client.Read(make([]byte, 1)) // nothing comes: it returns at the end
		h.ended.Store(true)
	}()
	return h
}

func (r *loginRig) openOf(all []*raw) (n int) {
	r.settle()
	for _, h := range all {
		if !h.ended.Load() {
			n++
		}
	}
	return n
}

// The ways not to come to a login. held is one whose opening of the volume waits.
var silences = []struct {
	name  string
	first []byte
	held  bool
}{
	{name: "sends nothing"},
	{name: "sends half a message", first: []byte{0x00, 0, 128, 0, 128, 0, 0, 0, 0, 0}},
	{name: "waits for the volume", held: true},
}

// holdOpenings makes every later opening wait until free or the end of its
// context, and counts those that wait.
func (r *loginRig) holdOpenings() (waiting *atomic.Int64, free func()) {
	waiting = &atomic.Int64{}
	gate := make(chan struct{})
	r.store.onOpen = func(ctx context.Context) error {
		waiting.Add(1)
		defer waiting.Add(-1)
		select {
		case <-gate:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return waiting, func() { close(gate) }
}

// pass lets the time of the test go on.
func pass(t *testing.T, d time.Duration) {
	select {
	case <-time.After(d):
	case <-t.Context().Done():
	}
}

// A connection has its place, one of 32, from the moment it is accepted, and
// 5 s to its proof, whatever it waits for. The host with the right goes on beside
// them, and all places are free again at the end.
func TestLoginSilentConnectionsEnd(t *testing.T) {
	const many = openLogins + 8
	for _, way := range silences {
		t.Run(way.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newLoginRig(t)
				a := r.grant("none", "vm-a")
				_, data, _ := r.connected("the host with the right", a)
				waiting, free := &atomic.Int64{}, func() {}
				if way.held {
					waiting, free = r.holdOpenings()
				}
				for round := range 2 { // the second finds every place free, or has fewer
					var all []*raw
					for range many {
						all = append(all, r.silent(way.first))
					}
					n := r.openOf(all)
					switch {
					case n > openLogins:
						t.Errorf(design+"round %d: %d connections that are not in are open, want at most %d", round, n, openLogins)
					case n < openLogins:
						t.Errorf(design+"round %d: only %d of %d are open, so %d places were not free", round, n, many, openLogins-n)
					}
					if w := waiting.Load(); way.held && w != int64(n) {
						t.Errorf("NOT JUDGED: round %d: %d openings wait, %d connections are open", round, w, n)
					}
					r.writes("beside them", data, uint32(round), 'a')
					pass(t, loginTime-100*time.Millisecond)
					if m := r.openOf(all); m < min(n, openLogins) {
						t.Errorf(design+"round %d: %d of %d have ended before their %v", round, n-m, n, loginTime)
					}
					pass(t, 200*time.Millisecond)
					if m := r.openOf(all); m != 0 {
						t.Errorf(design+"round %d: %d connections are open after %v", round, m, loginTime)
					}
					if w := waiting.Load(); w != 0 {
						t.Errorf(design+"round %d: %d openings still wait after %v", round, w, loginTime)
					}
					r.writes("after them", data, uint32(8+round), 'b')
				}
				free()
				_, again, _ := r.connected("the host with the right again", a)
				r.writes("its new login", again, 2, 'c')
			})
		})
	}
}

// A stop of the target in the middle ends them all at once.
func TestLoginStopEndsSilentConnections(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newLoginRig(t)
		r.grant("none", "vm-a")
		var all []*raw
		for _, way := range silences {
			if way.held {
				_, free := r.holdOpenings()
				defer free()
			}
			for range openLogins / len(silences) {
				all = append(all, r.silent(way.first))
			}
			r.settle()
		}
		if n := r.openOf(all); n != len(all) {
			t.Fatalf("NOT JUDGED: %d of %d connections are open before the stop", n, len(all))
		}
		stopped := make(chan struct{})
		began := time.Now()
		go func() { defer close(stopped); _ = r.target.Close() }()
		<-stopped
		if d := time.Since(began); d != 0 {
			t.Errorf(design+"the stop waited %v for connections that are not in", d)
		}
		if n := r.openOf(all); n != 0 {
			t.Errorf(design+"%d connections are open after the stop", n)
		}
	})
}

// The end of the 5 s is a time and not the run of a timer: a right proof
// after it is refused, also when the timer is late.
func TestLoginProofAfterItsTime(t *testing.T) {
	for _, c := range []struct {
		after time.Duration
		in    bool
	}{{loginTime - time.Millisecond, true}, {loginTime + time.Millisecond, false}} {
		t.Run(c.after.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				hooked := false
				r := newLoginRig(t, func(tg *nvme.Target) { hooked = lateTimer(tg) })
				if !hooked {
					t.Error("NOT JUDGED: the timer of a login cannot be held back")
				}
				a := r.grant("none", "vm-a")
				began := time.Now()
				h, _, ch, ok := r.atChallenge("vm-a", a.hostPair, 0, 0xffff)
				if !ok {
					return
				}
				pass(t, c.after-time.Since(began))
				v := h.judge(h.reply(h.proof(a.secret, ch)))
				if c.in {
					if !v.in {
						t.Errorf(design+"a right proof %v after the accept: %v, want it in", c.after, v)
					}
					return
				}
				r.late(fmt.Sprintf("%v after the accept", c.after), v)
				r.out("after its time", h, a.right, a.secret)
				_, data, _ := r.connected("the next login", a)
				r.writes("the next login", data, 1, 'n')
			})
		})
	}
}

// A save between the Connect and the right proof, also of a host whose older
// session is still there. The save goes through, the late proof is refused, and
// the right stays saved: it can be woken.
func TestLoginSaveBeforeTheProof(t *testing.T) {
	for _, older := range []bool{false, true} {
		t.Run(fmt.Sprintf("older session %t", older), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newLoginRig(t)
				a := r.grant("none", "vm-a")
				if older {
					_, data, _ := r.connected("vm-a", a)
					r.writes("vm-a", data, 1, 'a')
				}
				h, _, c, ok := r.atChallenge("the login beside the save", a.hostPair, 0, 0xffff)
				if err := r.target.Save(a.right); err != nil {
					t.Fatalf(design+"the save beside an open login: %v", err)
				}
				if ok {
					r.late("after the save", h.judge(h.reply(h.proof(a.secret, c))))
				}
				r.out("vm-a after the save", h, a.secret)
				if s := r.target.Right(); s.Door != nvme.DoorSaved || s.Right != a.right || s.Connected {
					t.Errorf(danger+"after the late proof the right is %+v, want %s saved and nobody connected", s, a.right)
				}
				w, err := r.target.Wake(a.right, "vm-a")
				if err != nil {
					t.Fatalf(danger+"the wake after the late proof: %v", err)
				}
				_, data, _ := r.connected("vm-a awake", r.given(w))
				r.writes("vm-a awake", data, 2, 'w')
				if older && !r.store.has(1, 'a') {
					t.Error(danger + "a write from before the save is gone")
				}
			})
		})
	}
}
