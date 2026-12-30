package nvme_test

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
)

// Save and wake: a machine sleeps with its memory while the volume's process
// stays. After an answered save nobody can write, so the same right, saved and
// without an end or a fault since, means the same disk.

const (
	codeNotSaved = "not_saved"
	codeNotAlive = "right_not_alive"

	doorSaved = "saved"
)

// save starts the call; its answer comes on the channel.
func (r *attachRig) save(right string) <-chan attachAnswer {
	c := make(chan attachAnswer, 1)
	go func() { c <- r.door.save(right) }()
	return c
}

func (r *attachRig) wake(expect, label string) <-chan attachAnswer {
	c := make(chan attachAnswer, 1)
	go func() { c <- r.door.wake(expect, label) }()
	return c
}

// mustSave goes on without the call, to show what the target does.
func (r *attachRig) mustSave(right string) {
	r.t.Helper()
	if s := r.wait(r.save(right), "save"); s != (attachAnswer{}) {
		r.t.Errorf("save of %s: %+v; want it saved", right, s)
	}
}

func (r *attachRig) mustWake(expect, label string) attachAnswer {
	r.t.Helper()
	w := r.wait(r.wake(expect, label), "wake for "+label)
	if w.code != "" || w.right != next(r.t, expect) || w.pair == (hostPair{}) {
		r.t.Fatalf("wake for %s with %s: %+v; want it done, with the next right and a name", label, expect, w)
	}
	r.given = append(r.given, w.pair)
	return w
}

// mustNotWake: refused with code, and no host is named.
func (r *attachRig) mustNotWake(what, expect, code string) {
	r.t.Helper()
	if w := r.wait(r.wake(expect, "vm-x"), "wake "+what); w.code != code || w.pair != (hostPair{}) {
		r.t.Errorf("wake %s: %+v; want %s and no host", what, w, code)
	}
}

// sleeper is a rig whose host vm-a wrote block 7 and is logged in.
func sleeper(t *testing.T, dir string, step func(string) error) (r *attachRig, a attachAnswer, admin, data *queue) {
	t.Helper()
	r = newAttachRig(t, dir, "c1", step)
	a = r.mustAttach("none", "vm-a")
	admin, data = r.use(a.pair)
	r.mustWrite(data, 7, 'x')
	return r, a, admin, data
}

// After the answer the old host is out for good, before and after a
// start, a sync has covered everything it wrote, and nothing more is written
// until a wake gives the volume to a host with a new name. The store here is a
// record of calls: what a real disk has after a loss of power is not
// shown by any test of this package.
func TestSaveThenWake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		steps := 0
		r, a, admin, data := sleeper(t, dir, func(string) error { steps++; return nil })
		if d := r.store.powerLoss(); len(d) != 0 {
			t.Fatalf("the control: %v is covered before any sync", d)
		}
		before := steps
		c := make(chan attachAnswer, 1)
		var durable []string
		go func() {
			s := r.door.save(a.right)
			durable = r.store.powerLoss()
			c <- s
		}()
		if s := r.wait(c, "save"); s != (attachAnswer{}) {
			t.Errorf("save: %+v; want it saved", s)
		}
		if want := []string{writeName(7, 'x')}; !slices.Equal(durable, want) {
			t.Errorf("at the answer the last sync covers %v; want %v", durable, want)
		}
		if steps != before {
			t.Errorf("the save made %d steps on the record; it writes nothing", steps-before)
		}
		if !admin.ended() || !data.ended() {
			t.Error("the volume is saved, and a connection of vm-a goes on")
		}
		data.write(8, 'z')
		r.settle()
		r.mustShow(a.right, doorSaved)
		r.mustRefuse("vm-a after the save", a.pair, statusNoRight)
		if w := r.store.writes(); len(w) != 1 {
			t.Errorf("the store has %v; want the write from before the save alone", w)
		}

		w := r.mustWake(a.right, "vm-a")
		r.mustShow(w.right, "open")
		if w.pair == a.pair {
			t.Error("the wake gave the name from before the sleep")
		}
		r.mustRefuse("the name from before the sleep, after the wake", a.pair, statusNoRight)
		_, data = r.use(w.pair)
		r.mustWrite(data, 9, 'y')
		r.mustNotWake("again with the used image", a.right, codeMismatch)
		r.mustNotWake("with the new right, which is not saved", w.right, codeNotSaved)
		r.mustWrite(data, 10, 'y') // the refused wakes took nothing from its host
		for _, p := range r.given {
			if text := r.logs.String(); strings.Contains(text, p.name) {
				t.Errorf("the log names a host: %s", text)
			}
		}
		_ = r.target.Close()
		after := newAttachRig(t, dir, "c1", nil)
		after.mustRefuse("vm-a after a start", a.pair, statusNoRight)
	})
}

// The mark ends with the process: a clean stop, or a kill, which leaves
// the directory as it is.
func TestSaveEndsWithTheProcess(t *testing.T) {
	for _, clean := range []bool{true, false} {
		t.Run(map[bool]string{true: "stop", false: "kill"}[clean], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dir := t.TempDir()
				r, a, _, _ := sleeper(t, dir, nil)
				r.mustSave(a.right)
				if clean {
					_ = r.target.Close()
				} else {
					dir = copyRecord(t, dir)
				}
				after := newAttachRig(t, dir, "c1", nil)
				after.mustShow(a.right, "ended")
				after.mustRefuse("vm-a after the start", a.pair, statusNoRight)
				after.mustNotWake("after the start", a.right, codeNotSaved)
				after.mustShow(a.right, "ended")
			})
		})
	}
}

func copyRecord(t *testing.T, dir string) string {
	t.Helper()
	to := t.TempDir()
	b, err := os.ReadFile(filepath.Join(dir, "attach-right"))
	if err == nil {
		err = os.WriteFile(filepath.Join(to, "attach-right"), b, 0o600)
	}
	if err != nil {
		t.Fatal(err)
	}
	return to
}

// A write is inside the store for 1 s: no answer meanwhile, and the
// saved state has its block. The volume is held: nothing else begins.
func TestSaveWaitsForTheLastWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, a, admin, data := sleeper(t, t.TempDir(), nil)
		release := r.store.hold(5)
		t.Cleanup(release)
		data.write(5, 'h')
		r.settle()
		c := r.save(a.right)
		var s attachAnswer
		early := false
		select {
		case s = <-c:
			early = true
			t.Errorf("save was answered (%+v) while a write was inside the store", s)
		case <-time.After(time.Second):
		}
		if !data.ended() || !admin.ended() {
			t.Error("the save is at work, and a connection of vm-a goes on")
		}
		if got := r.wait(r.attach(a.right, "vm-b"), "attach during the save"); got.code != codeBusy {
			t.Errorf("attach during the save: %+v; want %s", got, codeBusy)
		}
		r.mustNotWake("during the save", a.right, codeBusy)
		release()
		if !early {
			s = r.wait(c, "save after the write ended")
		}
		if s != (attachAnswer{}) {
			t.Errorf("save: %+v; want it saved", s)
		}
		if got, want := r.store.powerLoss(), []string{writeName(7, 'x'), writeName(5, 'h')}; !slices.Equal(got, want) {
			t.Errorf("the saved state is %v; want %v", got, want)
		}
		r.mustWake(a.right, "vm-a")
	})
}

// The write does not end within 5 s: this save has failed for good, also
// when the write ends later. "Busy" would have the caller send it again.
func TestSaveThatRanOutOfTimeHasFailed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, a, _, data := sleeper(t, t.TempDir(), nil)
		release := r.store.hold(5)
		t.Cleanup(release)
		data.write(5, 'h')
		r.settle()
		start := time.Now()
		if s := r.wait(r.save(a.right), "save"); s.code != codeNotAlive {
			t.Errorf("save while a write does not end: %+v after %v; want %s", s, time.Since(start), codeNotAlive)
		} else if d := time.Since(start); d != 5*time.Second {
			t.Errorf("the save failed after %v; want 5 s", d)
		}
		if b := r.wait(r.attach(a.right, "vm-a"), "a cold boot"); b.code != codeBusy {
			t.Errorf("attach without a wake while the write is held: %+v; want %s, to be sent again", b, codeBusy)
		}
		for _, when := range []string{"while the write is held", "after it ended"} {
			if s := r.wait(r.save(a.right), "the same save"); s.code != codeNotAlive {
				t.Errorf("the same save %s: %+v; want %s", when, s, codeNotAlive)
			}
			r.mustNotWake(when, a.right, codeNotSaved)
			r.mustShow(a.right, "closed")
			r.mustRefuse("vm-a "+when, a.pair, statusNoRight)
			release()
			r.settle()
		}
		r.use(r.mustAttach(a.right, "vm-a").pair)
	})
}

// The sync fails, with or without the store having stopped for it.
func TestSaveWhoseSyncFailsIsNotSaved(t *testing.T) {
	for _, stopped := range []bool{true, false} {
		t.Run(map[bool]string{true: "the store stopped", false: "it goes on"}[stopped], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r, a, _, _ := sleeper(t, t.TempDir(), nil)
				tried := false
				r.store.onSync = func() error {
					tried = true
					r.gate.faulted.Store(stopped)
					return errors.New("the disk failed")
				}
				s := r.wait(r.save(a.right), "save")
				if !tried || s.code == "" || s.code == codeBusy || (stopped && s.code != nvme.ErrVolumeFaulted.Error()) {
					t.Errorf("save with a failed sync (tried: %t): %+v; want it refused for good", tried, s)
				}
				r.store.mu.Lock()
				r.store.onSync = nil // the disk works again: it proves nothing
				r.store.mu.Unlock()
				want := codeNotSaved
				if stopped {
					want = nvme.ErrVolumeFaulted.Error()
				}
				r.mustNotWake("after the failed sync", a.right, want)
				r.mustRefuse("vm-a after the failed sync", a.pair, statusNoRight)
			})
		})
	}
}

// The sync is at work: no answer. The volume fails, is fenced or stops in that
// time: the last look finds it, and the save is refused.
func TestSaveLooksAtTheVolumeAfterTheSync(t *testing.T) {
	for _, c := range []struct {
		name  string
		event func(*attachRig)
		code  string
	}{
		{"nothing happens", func(*attachRig) {}, ""},
		{"a fault", func(r *attachRig) { r.gate.faulted.Store(true) }, nvme.ErrVolumeFaulted.Error()},
		{"a fence", func(r *attachRig) { r.gate.down.Store(&frontend.ErrBackendClosed) }, nvme.ErrTargetClosing.Error()},
		{"a stop", func(r *attachRig) { _ = r.target.Close() }, nvme.ErrTargetClosing.Error()},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r, a, _, _ := sleeper(t, t.TempDir(), nil)
				inside, goOn := make(chan struct{}, 1), make(chan struct{})
				r.store.onSync = func() error {
					inside <- struct{}{}
					<-goOn
					return nil
				}
				s := r.save(a.right)
				got, early := r.answered(s)
				if early || len(inside) != 1 {
					t.Errorf("save was answered (%t, %+v) with its sync at work: %t", early, got, len(inside) == 1)
				}
				c.event(r)
				close(goOn)
				if !early {
					got = r.wait(s, "save")
				}
				if got.code != c.code {
					t.Errorf("save: %+v; want code %q", got, c.code)
				}
				if v := r.door.show(); (v.door == doorSaved) != (c.code == "") {
					t.Errorf("show after it: %+v", v)
				}
			})
		})
	}
}

// The disk does not answer the sync for an hour. That is a stated limit:
// the save has no time of its own for it. Meanwhile the volume stays held and
// nobody is let in. Then the process is killed: no wake. Or the disk answers late:
// the save goes to its end, and the disk is the one of the save.
func TestSaveWhoseSyncIsHeld(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		r, a, _, _ := sleeper(t, dir, nil)
		inside, hold := make(chan struct{}), make(chan struct{})
		enter := sync.OnceFunc(func() { close(inside) })
		r.store.onSync = func() error {
			enter()
			<-hold
			return nil
		}
		goOn := sync.OnceFunc(func() { close(hold) })
		t.Cleanup(goOn)
		s := r.save(a.right)
		select {
		case <-inside:
		case got := <-s:
			t.Fatalf("the save was answered (%+v) before its sync", got)
		case <-time.After(oneHostLimit):
			t.Fatal("the save did not come to its sync")
		}
		select {
		case got := <-s:
			t.Fatalf("the save was answered (%+v) while its sync ran", got)
		case <-time.After(time.Hour): // from the entry of the sync
		}
		if _, err := r.gate.Hold(); err == nil {
			t.Fatal("the volume is not held while the sync of the save runs")
		}
		for what, c := range map[string]<-chan attachAnswer{"attach": r.attach(a.right, "vm-b"), "wake": r.wake(a.right, "vm-b"), "save": r.save(a.right)} {
			if got := r.wait(c, what); got.code != codeBusy || got.pair != (hostPair{}) {
				t.Errorf("%s while the sync runs: %+v; want %s", what, got, codeBusy)
			}
		}
		r.mustShow(a.right, "closed")
		r.mustRefuse("vm-a while the sync runs", a.pair, statusNoRight)

		killed := newAttachRig(t, copyRecord(t, dir), "c1", nil)
		killed.mustNotWake("after a kill", a.right, codeNotSaved)
		killed.mustRefuse("vm-a after a kill", a.pair, statusNoRight)

		goOn()
		if got := r.wait(s, "the save after the late sync"); got != (attachAnswer{}) {
			t.Errorf("the save after the late sync: %+v; want it saved", got)
		}
		r.mustShow(a.right, doorSaved)
		if w := r.store.writes(); len(w) != 1 || !slices.Equal(w, r.store.powerLoss()) {
			t.Errorf("the store has %v, the sync covers %v; want the write from before the save in both", w, r.store.powerLoss())
		}
		r.mustWake(a.right, "vm-a")
	})
}

// The backend cannot be opened for the sync: no error of the disk, and no save.
func TestSaveThatCannotOpenTheVolume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, a, _, _ := sleeper(t, t.TempDir(), nil)
		r.store.openErr = frontend.ErrNotReady
		if s := r.wait(r.save(a.right), "save"); s.code != codeNotAlive {
			t.Errorf("save without a backend: %+v; want %s", s, codeNotAlive)
		}
		r.store.openErr = nil
		r.mustNotWake("after it", a.right, codeNotSaved)
		r.use(r.mustAttach(a.right, "vm-a").pair)
	})
}

// A save with a right that is not alive. Nothing changes.
func TestSaveRefusesARightThatIsNotAlive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		r := newAttachRig(t, dir, "c1", nil)
		save := func(r *attachRig, what, right, code string) {
			t.Helper()
			if s := r.wait(r.save(right), "save"); s.code != code {
				t.Errorf("save %s: %+v; want %s", what, s, code)
			}
		}
		save(r, "before the first attach", "none", codeNotAlive)
		a := r.mustAttach("none", "vm-a")
		_, data := r.use(a.pair)
		save(r, "of another right", "none", codeMismatch)
		for down, code := range map[error]string{frontend.ErrNotReady: codeBusy, frontend.ErrBackendClosed: nvme.ErrTargetClosing.Error()} {
			r.gate.down.Store(&down)
			save(r, "while the volume does not serve", a.right, code)
			r.gate.down.Store(nil)
		}
		r.mustWrite(data, 1, 'a') // the host goes on
		r.mustSave(a.right)
		save(r, "a second time", a.right, codeNotAlive)
		r.mustShow(a.right, doorSaved) // and the first one still counts
		_ = r.target.Close()

		after := newAttachRig(t, dir, "c1", nil)
		save(after, "after a start under a running machine", a.right, codeNotAlive)
		after.mustShow(a.right, "ended")
		after.mustNotWake("after that", a.right, codeNotSaved)
		b := after.mustAttach(a.right, "vm-b")
		after.gate.faulted.Store(true)
		save(after, "after a fault", b.right, nvme.ErrVolumeFaulted.Error())
	})
}

// Of two wakes at once one is done, and an image is woken at most once.
// The answer that is really lost is in core/host/volume, chunk_save_test.go.
func TestWakeOnlyOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newAttachRig(t, t.TempDir(), "c1", nil)
		right := r.mustAttach("none", "vm-a").right
		for i := range 100 {
			if s := r.wait(r.save(right), "save"); s != (attachAnswer{}) {
				t.Fatalf("round %d: save: %+v; want it saved", i, s)
			}
			c, d := r.wake(right, "vm-a"), r.wake(right, "vm-b")
			first, second := r.wait(c, "the first wake"), r.wait(d, "the second wake")
			if first.code != "" {
				first, second = second, first
			}
			if first.code != "" || first.right != next(t, right) || (second.code != codeMismatch && second.code != codeBusy) || second.pair != (hostPair{}) {
				t.Fatalf("round %d: the answers are %+v and %+v; want one done, the other %s or %s", i, first, second, codeMismatch, codeBusy)
			}
			r.mustNotWake("with the used image", right, codeMismatch)
			right = first.right
		}
	})
}

// A wake that fails after it took the mark: the image is used up.
func TestWakeThatFailedUsedTheImageUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fail := false
		r, a, _, _ := sleeper(t, t.TempDir(), func(at string) error {
			if at == "rename" && fail {
				return errors.New("the disk failed")
			}
			return nil
		})
		r.mustSave(a.right)
		fail = true
		r.mustNotWake("whose record fails", a.right, codeUncertain)
		fail = false
		r.mustNotWake("again", a.right, codeUncertain)
	})
}

// The store stops while the machine sleeps.
func TestWakeAfterAFaultIsRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, a, _, _ := sleeper(t, t.TempDir(), nil)
		r.mustSave(a.right)
		r.gate.faulted.Store(true)
		r.mustNotWake("after a fault", a.right, nvme.ErrVolumeFaulted.Error())
		r.mustShow(a.right, nvme.DoorFaulted)
	})
}

// An attach without a wake on a saved right is a cold boot and ends the
// mark. So does another copy of the volume.
func TestSaveEndsWithAnotherAttachOrCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		r, a, _, _ := sleeper(t, dir, nil)
		r.mustSave(a.right)
		b := r.mustAttach(a.right, "vm-b")
		r.mustNotWake("after a cold boot", a.right, codeMismatch)
		r.mustNotWake("of the cold boot", b.right, codeNotSaved)
		r.use(b.pair)
		r.mustSave(b.right)
		_ = r.target.Close()

		other := newAttachRig(t, dir, "c2", nil)
		other.mustNotWake("on another copy", b.right, codeMismatch)
	})
}

// An attach or a detach is at work and holds the volume: this save has changed
// nothing. Its host writes on, and the same save can be sent again.
func TestSaveOfAHeldVolumeChangesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, a, _, data := sleeper(t, t.TempDir(), nil)
		release, err := r.gate.Hold()
		if err != nil {
			t.Fatal(err)
		}
		if s := r.wait(r.save(a.right), "save"); s.code != codeBusy {
			t.Errorf("save of a held volume: %+v; want %s", s, codeBusy)
		}
		r.mustShow(a.right, "open")
		r.mustWrite(data, 8, 'y')
		release()
		r.mustWrite(data, 9, 'y')
		r.mustSave(a.right)
		r.mustWake(a.right, "vm-a")
	})
}

// A login of the same host waits for its own old one when the save comes. It
// does not get in behind the save.
func TestSaveClosesTheDoorToAWaitingLogin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, a, _, data := sleeper(t, t.TempDir(), nil)
		release := r.store.hold(5)
		t.Cleanup(release)
		data.write(5, 'h')
		r.settle()
		again := r.dial()
		again.connectFull(a.pair.name, a.pair.id, 0, 0xffff)
		if got, answered := again.got(); answered {
			t.Fatalf("the new login does not wait for its old write: %v", got)
		}
		c := r.save(a.right)
		r.settle()
		release()
		if s := r.wait(c, "save"); s != (attachAnswer{}) {
			t.Errorf("save: %+v; want it saved", s)
		}
		if got := again.must("the waiting login"); !got.is(statusNoRight) {
			t.Errorf("the waiting login after the save: %v; want 0x%04x", got, statusNoRight)
		}
	})
}
