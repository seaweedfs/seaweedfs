package nvme_test

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
)

// The right to use a volume, and the attach call. The rig of the one-host tests, with a record
// in a directory that outlives the target: a second rig on it is the next start.

const (
	statusNoRight = 0x8308 // Connect: 84h, Do Not Retry

	codeMismatch  = "right_mismatch"
	codeBusy      = "attach_busy"
	codeUncertain = "attach_record_uncertain"
)

type attachRig struct {
	*oneHostRig
	door  attachDoor
	gate  *testGate
	given []hostPair
}

func newAttachRig(t *testing.T, dir, copyID string, step func(string) error, prepare ...func(*nvme.Target)) *attachRig {
	t.Helper()
	if step == nil {
		step = func(string) error { return nil }
	}
	r := &attachRig{gate: &testGate{}}
	r.oneHostRig = newOneHostRig(t, func(tg *nvme.Target) {
		r.door = openDoor(tg, r.gate, dir, copyID, step)
		for _, p := range prepare {
			p(tg)
		}
	})
	return r
}

// attach starts the call; its answer comes on the channel.
func (r *attachRig) attach(expect, label string) <-chan attachAnswer {
	c := make(chan attachAnswer, 1)
	go func() { c <- r.door.attach(expect, label) }()
	return c
}

func (r *attachRig) answered(c <-chan attachAnswer) (attachAnswer, bool) {
	r.settle()
	select {
	case a := <-c:
		return a, true
	default:
		return attachAnswer{}, false
	}
}

func (r *attachRig) wait(c <-chan attachAnswer, what string) attachAnswer {
	r.t.Helper()
	select {
	case a := <-c:
		return a
	case <-time.After(oneHostLimit):
		r.t.Fatalf("%s: no answer within %v", what, oneHostLimit)
		return attachAnswer{}
	}
}

// done checks that the attach for label was done. Without the call the test has
// failed and goes on with a made-up host, to show what the target does.
func (r *attachRig) done(a attachAnswer, label string) attachAnswer {
	r.t.Helper()
	switch {
	case a.code == noAttachCall:
		r.t.Errorf("attach for %s: %s", label, noAttachCall)
		return attachAnswer{right: "none", pair: hostPair{"nqn.2026-12.example.host:" + label, [16]byte{label[len(label)-1]}}}
	case a.code != "" || a.right == "" || a.pair == hostPair{}:
		r.t.Fatalf("attach for %s: code %q, right %q; want it done", label, a.code, a.right)
	}
	r.given = append(r.given, a.pair)
	return a
}

func (r *attachRig) mustAttach(expect, label string) attachAnswer {
	r.t.Helper()
	return r.done(r.wait(r.attach(expect, label), "attach for "+label), label)
}

// try is one admin connect with p, and its answer.
func (r *attachRig) try(p hostPair) (*queue, answer) {
	r.t.Helper()
	q := r.dial()
	q.connectFull(p.name, p.id, 0, 0xffff)
	return q, q.must("admin connect")
}

// use logs the host in with p and gives its admin and data queue.
func (r *attachRig) use(p hostPair) (admin, data *queue) {
	r.t.Helper()
	admin, a := r.try(p)
	if !a.success() {
		r.t.Fatalf("admin connect with the current right: %v; want success", a)
	}
	data = r.dial()
	data.connectFull(p.name, p.id, 1, uint16(a.resp.DW0))
	if a := data.must("data connect"); !a.success() {
		r.t.Fatalf("data connect with the current right: %v; want success", a)
	}
	return admin, data
}

func (r *attachRig) mustRefuse(what string, p hostPair, status uint16) {
	r.t.Helper()
	q, a := r.try(p)
	_ = q.conn.Close()
	r.settle()
	if !a.is(status) {
		r.t.Errorf("%s: %v; want 0x%04x", what, a, status)
	}
}

func (r *attachRig) mustShow(right, door string) {
	r.t.Helper()
	if v := r.door.show(); v.code != "" || v.right != right || v.door != door {
		r.t.Errorf("show: %+v; want right %q, door %q", v, right, door)
	}
}

// ended says if the target has ended the connection.
func (q *queue) ended() bool {
	for {
		if a, ok := q.got(); !ok || a.err != nil {
			return ok
		}
	}
}

// next is the right after right.
func next(t *testing.T, right string) string {
	t.Helper()
	i := strings.LastIndexByte(right, '.')
	n, err := strconv.ParseUint(right[i+1:], 10, 64)
	if i < 0 || err != nil {
		t.Fatalf("the right %q is not COPY.NUMBER", right)
	}
	return right[:i+1] + strconv.FormatUint(n+1, 10)
}

func (s *storeLog) hold(lba int64) (release func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := make(chan struct{})
	s.holdLBA, s.release = lba, c
	return sync.OnceFunc(func() { close(c) })
}

// Attach answers only when the last write of the host before has ended.
func TestAttachWaitsForTheLastWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newAttachRig(t, t.TempDir(), "c1", nil)
		a := r.mustAttach("none", "vm-a")
		admin, data := r.use(a.pair)
		release := r.store.hold(7)
		t.Cleanup(release)
		data.write(7, 'x')
		r.settle()
		if r.store.held() != 1 {
			t.Fatalf("%d writes are inside the store, want the held one", r.store.held())
		}
		c := r.attach(a.right, "vm-b")
		b, early := r.answered(c)
		if early {
			t.Errorf("attach for vm-b was answered (%q) while a write of vm-a was inside the store", b.code)
		}
		if !data.ended() || !admin.ended() {
			t.Error("attach for vm-b is at work, and a connection of vm-a goes on")
		}
		release()
		if !early {
			b = r.wait(c, "attach for vm-b after the held write ended")
		}
		b = r.done(b, "vm-b")
		r.settle()
		before := len(r.store.writes())
		data.write(8, 'z')
		r.settle()
		if w := r.store.writes(); len(w) != before {
			t.Errorf("a write of vm-a landed after the answer for vm-b: %v", w)
		}
		_, dataB := r.use(b.pair)
		r.mustWrite(dataB, 7, 'y')
		if w := r.store.writes(); len(w) != 2 || w[0] != writeName(7, 'x') || w[1] != writeName(7, 'y') {
			t.Errorf("the store has %v; want the write of vm-a, then the one of vm-b", w)
		}
	})
}

// Of two attaches with the same expect, one is done.
func TestAttachTwoAtOnceOneIsDone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newAttachRig(t, t.TempDir(), "c1", nil)
		right := r.mustAttach("none", "vm-0").right
		for i := range 100 {
			c, d := r.attach(right, "vm-a"), r.attach(right, "vm-b")
			first, second := r.wait(c, "attach for vm-a"), r.wait(d, "attach for vm-b")
			if first.code != "" {
				first, second = second, first
			}
			if first.code != "" || (second.code != codeMismatch && second.code != codeBusy) {
				t.Fatalf("round %d: the answers are %q and %q; want one done, the other %s or %s", i, first.code, second.code, codeMismatch, codeBusy)
			}
			if want := next(t, right); first.right != want {
				t.Fatalf("round %d: the new right is %q; want %q", i, first.right, want)
			}
			right = first.right
		}
	})
}

// The process ends at three places of an attach. After the start nobody gets
// in; show gives the right that was stored, and an attach with it the next one.
func TestAttachProcessEndsDuringAnAttach(t *testing.T) {
	for _, c := range []struct {
		name, at string
		stored   bool
	}{{"before the rename", "rename", false}, {"stored, not answered", "answer", true}, {"after the answer", "", true}} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dir := t.TempDir()
				var kill atomic.Bool
				reached := false
				r := newAttachRig(t, dir, "c1", func(at string) error {
					if at == c.at && kill.Load() {
						reached = true
						runtime.Goexit() // nothing of this attach runs after this place
					}
					return nil
				})
				a := r.mustAttach("none", "vm-a")
				kill.Store(true)
				b, answered := r.answered(r.attach(a.right, "vm-b"))
				if c.at == "" {
					b = r.done(b, "vm-b")
				} else if answered || !reached {
					t.Errorf("the attach did not stop at %q: answered %t (%q)", c.at, answered, b.code)
				}
				_ = r.target.Close()

				after := newAttachRig(t, dir, "c1", nil)
				after.mustRefuse("vm-a after the start", a.pair, statusNoRight)
				if c.at == "" {
					after.mustRefuse("vm-b after the start", b.pair, statusNoRight)
				}
				after.mustRefuse("a made-up host after the start", hostPair{hostA, [16]byte{1}}, statusNoRight)
				if a.right == "none" {
					return // no call: there is no right to go on with
				}
				want := a.right
				if c.stored {
					want = next(t, want)
				}
				after.mustShow(want, "ended")
				if got := after.mustAttach(want, "vm-c"); got.right != next(t, want) {
					t.Errorf("the attach after the start gave %q; want %q", got.right, next(t, want))
				}
			})
		})
	}
}

// lossyDisk knows what of dir outlives a power loss: a file's content after its
// sync has returned, its name after the sync of the directory has.
type lossyDisk struct {
	t       *testing.T
	dir     string
	mu      sync.Mutex
	synced  map[string]bool
	durable map[string]string
}

func newLossyDisk(t *testing.T) *lossyDisk {
	return &lossyDisk{t: t, dir: t.TempDir(), synced: map[string]bool{}}
}

func (d *lossyDisk) files() map[string]string {
	files := map[string]string{}
	entries, err := os.ReadDir(d.dir)
	for _, e := range entries {
		b, rerr := os.ReadFile(filepath.Join(d.dir, e.Name()))
		err = errors.Join(err, rerr)
		files[e.Name()] = string(b)
	}
	if err != nil {
		d.t.Error(err)
	}
	return files
}

func (d *lossyDisk) step(at string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	switch at {
	case "sync done":
		for _, content := range d.files() {
			d.synced[content] = true
		}
	case "syncdir done":
		d.durable = d.files()
		for name, content := range d.durable {
			if !d.synced[content] {
				d.durable[name] = ""
			}
		}
	}
	return nil
}

// image is what a power loss leaves at this moment.
func (d *lossyDisk) image() map[string]string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return maps.Clone(d.durable)
}

// First part: while the file's sync, the rename or the directory's sync has
// not been done, there is no answer.
func TestAttachDoesNotAnswerBeforeTheRecordIsStored(t *testing.T) {
	for _, at := range []string{"sync", "rename", "syncdir"} {
		t.Run(at, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				goOn := make(chan struct{})
				release := sync.OnceFunc(func() { close(goOn) })
				t.Cleanup(release)
				var hold, reached atomic.Bool
				r := newAttachRig(t, t.TempDir(), "c1", func(s string) error {
					if s == at && hold.Load() {
						reached.Store(true)
						<-goOn
					}
					return nil
				})
				a := r.mustAttach("none", "vm-a")
				hold.Store(true)
				c := r.attach(a.right, "vm-b")
				b, early := r.answered(c)
				if early || !reached.Load() {
					t.Errorf("the %s of the record is held (reached: %t) and the attach was answered: %t (%q)", at, reached.Load(), early, b.code)
				}
				release()
				if !early {
					b = r.wait(c, "attach for vm-b after the "+at)
				}
				r.use(r.done(b, "vm-b").pair)
			})
		})
	}
}

// Second part: the power goes at the moment of the answer, before anything
// else happens. The next start shows exactly the answered right.
func TestAttachAnsweredRightOutlivesPowerLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		disk := newLossyDisk(t)
		r := newAttachRig(t, disk.dir, "c1", disk.step)
		a := r.mustAttach("none", "vm-a")
		var image map[string]string
		c := make(chan attachAnswer, 1)
		go func() {
			b := r.door.attach(a.right, "vm-b")
			image = disk.image()
			c <- b
		}()
		b := r.done(r.wait(c, "attach for vm-b"), "vm-b")

		dir := t.TempDir()
		for name, content := range image {
			if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		after := newAttachRig(t, dir, "c1", nil)
		after.mustShow(b.right, "ended")
		after.mustRefuse("vm-b after the power loss", b.pair, statusNoRight)
	})
}

// A data connect of vm-a stands still right before its entry while the
// volume goes to vm-b. It is refused.
func TestAttachStoppedDataConnectIsRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		goOn, stopped := make(chan struct{}), make(chan struct{})
		release := sync.OnceFunc(func() { close(goOn) })
		var first atomic.Bool
		r := newAttachRig(t, t.TempDir(), "c1", nil, func(tg *nvme.Target) {
			nvme.SetTestBeforeEntry(tg, func(qid uint16) {
				if qid != 0 && first.CompareAndSwap(false, true) {
					close(stopped)
					<-goOn
				}
			})
		})
		t.Cleanup(release)
		a := r.mustAttach("none", "vm-a")
		_, login := r.try(a.pair)
		if !login.success() {
			t.Fatalf("admin connect of vm-a: %v; want success", login)
		}
		data := r.dial()
		data.connectFull(a.pair.name, a.pair.id, 1, uint16(login.resp.DW0))
		<-stopped
		c := r.attach(a.right, "vm-b")
		b, early := r.answered(c)
		release()
		if !early {
			b = r.wait(c, "attach for vm-b")
		}
		r.done(b, "vm-b")
		if got := data.must("the stopped data connect"); got.success() {
			data.write(3, 'x')
			after := data.must("write of vm-a")
			t.Errorf("the data connect of vm-a went on after the attach for vm-b, and wrote: %v, the store has %v", after, r.store.writes())
		}
	})
}

// vm-a logs in again and waits for its own old login; meanwhile the volume
// goes to vm-b. When the wait ends vm-a is refused.
func TestAttachClosesTheDoorToAWaitingLogin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newAttachRig(t, t.TempDir(), "c1", nil)
		a := r.mustAttach("none", "vm-a")
		_, data := r.use(a.pair)
		release := r.store.hold(7)
		t.Cleanup(release)
		data.write(7, 'x')
		r.settle()
		again := r.dial()
		again.connectFull(a.pair.name, a.pair.id, 0, 0xffff)
		if got, answered := again.got(); answered {
			t.Fatalf("the new login of vm-a does not wait for its old write: %v", got)
		}
		c := r.attach(a.right, "vm-b")
		b, early := r.answered(c)
		release()
		if !early {
			b = r.wait(c, "attach for vm-b")
		}
		b = r.done(b, "vm-b")
		if got := again.must("the waiting login of vm-a"); !got.is(statusBusy) && !got.is(statusNoRight) {
			t.Errorf("the waiting login of vm-a: %v; want 0x%04x or 0x%04x: the volume went to vm-b meanwhile", got, statusBusy, statusNoRight)
		}
		r.use(b.pair)
	})
}

// Only the exact pair of the current right gets in.
func TestAttachOnlyTheCurrentPairGetsIn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newAttachRig(t, t.TempDir(), "c1", nil)
		r.mustRefuse("a host before the first attach", hostPair{hostA, [16]byte{1}}, statusNoRight)
		a := r.mustAttach("none", "vm-a")
		b := r.mustAttach(a.right, "vm-b")
		r.mustRefuse("the right before", a.pair, statusNoRight)
		r.mustRefuse("a made-up name", hostPair{hostA, [16]byte{1}}, statusNoRight)
		r.mustRefuse("the right name with another identifier", hostPair{b.pair.name, a.pair.id}, statusNoRight)
		r.mustRefuse("the right identifier with another name", hostPair{a.pair.name, b.pair.id}, statusNoRight)
		r.use(b.pair)
	})
}

// The part of the target: a right of another copy is void, also with the
// same number, and also when its file is still there.
func TestAttachRightOfAnotherCopyIsVoid(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		r := newAttachRig(t, dir, "c1", nil)
		old := r.mustAttach("none", "vm-a")
		_ = r.target.Close()

		after := newAttachRig(t, dir, "c2", nil)
		after.mustShow("none", "closed")
		b := after.mustAttach("none", "vm-b")
		if old.right != "none" && (b.right == old.right || b.right[strings.LastIndexByte(b.right, '.'):] != old.right[strings.LastIndexByte(old.right, '.'):]) {
			t.Errorf("the rights are %q and %q; want the same number for another copy", old.right, b.right)
		}
		if a := after.wait(after.attach(old.right, "vm-c"), "attach with the right of the other copy"); a.code != codeMismatch || a.right != b.right {
			t.Errorf("attach with the right of the other copy: %q, right %q; want %s and %q", a.code, a.right, codeMismatch, b.right)
		}
		after.mustRefuse("the host of the other copy", old.pair, statusNoRight)
		after.use(b.pair)
	})
}

// The last write does not end in time: busy, and the door stays closed. When
// it has ended the same call is done.
func TestAttachBusyKeepsTheDoorClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newAttachRig(t, t.TempDir(), "c1", nil)
		a := r.mustAttach("none", "vm-a")
		_, data := r.use(a.pair)
		release := r.store.hold(7)
		t.Cleanup(release)
		data.write(7, 'x')
		r.settle()
		start := time.Now()
		if got := r.wait(r.attach(a.right, "vm-b"), "attach for vm-b"); got.code != codeBusy || got.pair != (hostPair{}) {
			t.Errorf("attach while a write does not end: %q after %v; want %s and no host", got.code, time.Since(start), codeBusy)
		} else if d := time.Since(start); d > 5*time.Second {
			t.Errorf("busy came after %v; want at most 5 s", d)
		}
		r.mustShow(a.right, "closed")
		r.mustRefuse("vm-a while the door is closed", a.pair, statusBusy)
		release()
		r.settle()
		b := r.mustAttach(a.right, "vm-b")
		_, dataB := r.use(b.pair)
		r.mustWrite(dataB, 7, 'y')
		if w := r.store.writes(); len(w) != 2 || w[0] != writeName(7, 'x') {
			t.Errorf("the store has %v; want the write of vm-a, then the one of vm-b", w)
		}
	})
}

// A step on the record fails. Nobody gets in, no further attach is taken,
// and a new start shows one of the two rights as ended, or says "not certain".
func TestAttachRecordStepFails(t *testing.T) {
	for _, at := range []string{"write", "sync", "rename", "syncdir"} {
		t.Run(at, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dir := t.TempDir()
				var fail atomic.Bool
				step := func(s string) error {
					if s == at && fail.Load() {
						return errors.New("the disk failed")
					}
					return nil
				}
				r := newAttachRig(t, dir, "c1", step)
				a := r.mustAttach("none", "vm-a")
				fail.Store(true)
				got := r.wait(r.attach(a.right, "vm-b"), "attach for vm-b")
				if got.code != codeUncertain || got.pair != (hostPair{}) || got.right != "" {
					t.Errorf("attach with a failed %s: %+v; want %s, no right and no host", at, got, codeUncertain)
				}
				fail.Store(false) // the disk works again: it proves nothing
				if got := r.wait(r.attach(a.right, "vm-b"), "the next attach"); got.code != codeUncertain {
					t.Errorf("the next attach in this process: %q; want %s", got.code, codeUncertain)
				}
				if v := r.door.show(); v.door != "uncertain" {
					t.Errorf("show: %+v; want door uncertain", v)
				}
				if q, got := r.try(a.pair); got.success() {
					t.Error("vm-a got in after the record failed")
					_ = q.conn.Close()
				}
				_ = r.target.Close()
				if a.right == "none" {
					return // no call: there is no record for the next start
				}
				again := newAttachRig(t, dir, "c1", nil)
				v := again.door.show()
				if v.code != "" || v.door != "ended" || (v.right != a.right && v.right != next(t, a.right)) {
					t.Errorf("show after the start: %+v; want %q or the next one, ended", v, a.right)
				}
				again.mustRefuse("vm-a after the start", a.pair, statusNoRight)
				_ = again.target.Close()

				if at == "sync" || at == "syncdir" {
					fail.Store(true)
					bad := newAttachRig(t, dir, "c1", step)
					if v := bad.door.show(); v.door != "uncertain" {
						t.Errorf("show after a start that cannot %s the record: %+v; want door uncertain", at, v)
					}
					if got := bad.wait(bad.attach(v.right, "vm-c"), "attach after that start"); got.code != codeUncertain {
						t.Errorf("attach after a start that cannot %s the record: %q; want %s", at, got.code, codeUncertain)
					}
				}
			})
		})
	}
}

// An answer was lost. The same call is refused and names the current right;
// an attach with that one gives the next.
func TestAttachLostAnswerIsNotRepeated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newAttachRig(t, t.TempDir(), "c1", nil)
		a := r.mustAttach("none", "vm-a")
		lost := r.mustAttach(a.right, "vm-b")
		got := r.wait(r.attach(a.right, "vm-b"), "the same attach again")
		if got.code != codeMismatch || got.right != lost.right || got.pair != (hostPair{}) {
			t.Errorf("the same attach again: %+v; want %s, right %q and no host", got, codeMismatch, lost.right)
		}
		r.mustShow(lost.right, "open")
		c := r.mustAttach(lost.right, "vm-b")
		r.mustRefuse("the host of the lost answer", lost.pair, statusNoRight)
		r.use(c.pair)
	})
}

// The record is one line of JSON and a second line with the SHA-256 of the
// first. Cut at any length, with any one byte changed, or in a form that the
// program does not know although the sum is right, it closes the door.
func TestAttachDamagedRecordClosesTheDoor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		r := newAttachRig(t, dir, "c1", nil)
		a := r.mustAttach("none", "vm-a")
		_ = r.target.Close()
		files, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(files) != 1 {
			t.Fatalf("after an attach the directory has %d files; want the record alone", len(files))
		}
		good, err := os.ReadFile(filepath.Join(dir, files[0].Name()))
		if err != nil {
			t.Fatal(err)
		}
		check := func(what string, content []byte) {
			bad := t.TempDir()
			if err := os.WriteFile(filepath.Join(bad, files[0].Name()), content, 0o600); err != nil {
				t.Fatal(err)
			}
			r := newAttachRig(t, bad, "c1", nil)
			defer r.target.Close()
			if v := r.door.show(); v.door != "uncertain" {
				t.Errorf("%s: show %+v; want door uncertain", what, v)
			}
			for _, expect := range []string{"none", a.right} {
				if got := r.wait(r.attach(expect, "vm-b"), "attach"); got.code != codeUncertain {
					t.Errorf("%s: attach with %q: %q; want %s", what, expect, got.code, codeUncertain)
				}
			}
		}
		withSum := func(line string) []byte {
			return fmt.Appendf(nil, "%s\n%x\n", line, sha256.Sum256([]byte(line)))
		}
		line, _, _ := strings.Cut(string(good), "\n")
		if !strings.Contains(line, `"format":1`) || !bytes.Equal(withSum(line), good) {
			t.Fatalf("the record is not a line with format 1 and a line with its sum: %q", good)
		}
		check("an unknown format", withSum(strings.Replace(line, `"format":1`, `"format":2`, 1)))
		check("an unknown field", withSum(`{"more":1,`+line[1:]))
		check("a repeated field", withSum(`{"format":1,`+line[1:]))
		check("a third line", append(bytes.Clone(good), '\n'))
		for i := range good {
			check(fmt.Sprintf("cut to %d bytes", i), good[:i])
			changed := bytes.Clone(good)
			changed[i] ^= 1
			check(fmt.Sprintf("byte %d changed", i), changed)
		}
	})
}

// The part of the target: its log never has the name of a host, because
// with the name a host gets in.
func TestAttachLogHasNoHostName(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newAttachRig(t, t.TempDir(), "c1", nil)
		a := r.mustAttach("none", "vm-a")
		admin, _ := r.use(a.pair)
		again, _ := r.use(a.pair) // the same host again ends its login before
		b := r.mustAttach(a.right, "vm-b")
		r.try(a.pair)
		r.try(b.pair)
		_, _ = admin, again
		r.settle()
		for _, p := range []hostPair{a.pair, b.pair} {
			for _, line := range strings.Split(r.logs.String(), "\n") {
				if strings.Contains(line, p.name) || strings.Contains(line, strings.TrimPrefix(p.name, "nqn.2014-08.org.nvmexpress:uuid:")) {
					t.Errorf("the log names a host: %s", line)
				}
			}
		}
	})
}

// With the volume's store the right ends: its host does not get in again,
// neither with a new login nor with a data connect of the login it has.
func TestAttachAStoppedStoreEndsTheLogin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newAttachRig(t, t.TempDir(), "c1", nil)
		a := r.mustAttach("none", "vm-a")
		_, login := r.try(a.pair)
		if !login.success() {
			t.Fatalf("admin connect of vm-a: %v; want success", login)
		}
		r.gate.faulted.Store(true)
		data := r.dial()
		data.connectFull(a.pair.name, a.pair.id, 1, uint16(login.resp.DW0))
		if got := data.must("data connect after the fault"); !got.is(statusNoRight) {
			t.Errorf("data connect after the fault: %v; want 0x%04x", got, statusNoRight)
		}
		r.mustRefuse("a new login after the fault", a.pair, statusNoRight)
		r.mustShow(a.right, nvme.DoorFaulted)
	})
}

// The store stops while an attach waits for the last command of the
// host before, or right before the volume refuses to be held. "Busy" would have
// the caller try again for ever: the answer is the fault.
func TestAttachAStoppedStoreIsTheAnswerOfARefusal(t *testing.T) {
	faulted := attachAnswer{code: nvme.ErrVolumeFaulted.Error()}
	synctest.Test(t, func(t *testing.T) {
		r := newAttachRig(t, t.TempDir(), "c1", nil)
		a := r.mustAttach("none", "vm-a")
		_, data := r.use(a.pair)
		release := r.store.hold(7)
		t.Cleanup(release)
		data.write(7, 'x')
		r.settle()
		c := r.attach(a.right, "vm-b")
		if b, early := r.answered(c); early {
			t.Fatalf("the attach was answered (%q) while a write of vm-a was inside the store", b.code)
		}
		r.gate.faulted.Store(true)
		if b := r.wait(c, "the attach whose wait ran out"); b != faulted {
			t.Errorf("the store stopped while the attach waited: %+v; want %+v", b, faulted)
		}
		r.mustShow(a.right, nvme.DoorFaulted)
	})
	for _, down := range []error{frontend.ErrNotReady, frontend.ErrBackendClosed} {
		synctest.Test(t, func(t *testing.T) {
			r := newAttachRig(t, t.TempDir(), "c1", nil)
			a := r.mustAttach("none", "vm-a")
			r.gate.down.Store(&down)
			r.gate.onHold = func() { r.gate.faulted.Store(true) }
			if b := r.wait(r.attach(a.right, "vm-b"), "the attach"); b != faulted {
				t.Errorf("the store stopped before the volume answered %v: %+v; want %+v", down, b, faulted)
			}
		})
	}
}
