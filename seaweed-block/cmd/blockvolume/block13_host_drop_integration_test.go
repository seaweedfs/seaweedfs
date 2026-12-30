//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/host/hold"
)

// THE OLD LOCAL COPY IS REMOVED. A copy that has served never claims again. When
// the record says that exactly this copy was detached, all of it is in the store
// and the program removes it by itself after the volume's stop. In every other case
// it stays, list shows it and why, and only the platform can give it up:
//
//	POST /drop-copy {volume, copy, give_up}   "dropped", or "refused" and nothing is changed
//
// list has of each copy its id, its bytes, and in copy_stays why it is still there.

type hostCopy struct {
	ID    string `json:"copy"`
	Bytes uint64 `json:"copy_bytes"`
	Stays string `json:"copy_stays"`
}

func (h *hosted) drop(copy string, giveUp bool) map[string]any {
	return map[string]any{"volume": h.id.String(), "copy": copy, "give_up": giveUp}
}

// copyDir is the directory of the volume's copy; copies are what is left of any
// copy of it, also under the name of a removal.
func (h *hosted) copyDir() string { return filepath.Dir(h.copyFile()) }

func (h *hosted) copies(t *testing.T) (names []string) {
	t.Helper()
	entries, err := os.ReadDir(h.w.d.root())
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.Contains(e.Name(), h.id.String()) {
			names = append(names, e.Name())
		}
	}
	return names
}

// requireRemoved waits until nothing is left of the copy.
func (h *hosted) requireRemoved(t *testing.T, when string) {
	t.Helper()
	poll(t, 60*time.Second, "the old copy is still there "+when, func() bool { return len(h.copies(t)) == 0 })
}

// killNow kills the volume's process in its run n.
func (h *hosted) killNow(t *testing.T, n uint64) {
	t.Helper()
	run := h.running(t, n)
	gone := watched(t, run)
	if err := syscall.Kill(run.pid, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	poll(t, 60*time.Second, "the killed process stays", gone)
}

// contents are the files of the volume's copy, each with its bytes.
func (h *hosted) contents(t *testing.T) map[string]string {
	t.Helper()
	files := map[string]string{}
	err := filepath.WalkDir(h.copyDir(), func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() {
			return err
		}
		sum := strings.Fields(runTool(t, "sha256sum", path))[0]
		files[strings.TrimPrefix(path, h.copyDir())] = sum
		return nil
	})
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	return files
}

func (h *hosted) requireSameCopy(t *testing.T, was map[string]string, when string) {
	t.Helper()
	now := h.contents(t)
	if len(was) == 0 || len(now) != len(was) {
		t.Fatalf("%s: the copy has %d files, had %d", when, len(now), len(was))
	}
	for name, sum := range was {
		if now[name] != sum {
			t.Errorf("%s: %s of the copy is changed", when, name)
		}
	}
}

// staying waits until list shows the copy that is here, and why it stays.
func (h *hosted) staying(t *testing.T, when string) (c hostCopy) {
	t.Helper()
	poll(t, 60*time.Second, "list never shows the old copy and why it stays "+when, func() bool {
		l, err := h.list()
		if err != nil {
			return false
		}
		for i, v := range l.Volumes {
			if v.ID == h.id.String() {
				c = hostCopy{}
				return json.Unmarshal(l.raw[i], &c) == nil && c.ID != "" && c.Bytes > 0 && c.Stays != ""
			}
		}
		return false
	})
	return c
}

// atRecord is the first start at the version that the record has now.
func (h *hosted) atRecord(t *testing.T) map[string]any {
	t.Helper()
	n, _ := h.wishOf(t)
	c := h.first(n)
	c["at"] = h.record(t).Gen
	return c
}

// servedOnce writes one block through the guest's door and flushes it.
func (h *hosted) servedOnce(t *testing.T, a hostAnswer, lba uint64, block []byte) {
	t.Helper()
	g := dialed(t, a)
	defer g.close()
	if err := errors.Join(g.tryWrite(lba, block), g.tryFlush()); err != nil {
		t.Fatal(err)
	}
}

// detached detaches the volume through its process, as the platform does, and
// waits for the end of that process.
func (h *hosted) detached(t *testing.T, n uint64) {
	t.Helper()
	gone := watched(t, h.running(t, n))
	var w struct{ Args []string }
	b, err := os.ReadFile(h.file())
	if err == nil {
		err = json.Unmarshal(b, &w)
	}
	i := slices.Index(w.Args, "--status-addr")
	if err != nil || i < 0 || i+1 >= len(w.Args) {
		t.Fatalf("the wish has no --status-addr: %v: %s", err, b)
	}
	h.detachAt(t, w.Args[i+1])
	poll(t, 60*time.Second, "the detached process does not end", gone)
}

func (h *hosted) detachAt(t *testing.T, status string) {
	t.Helper()
	token := fmt.Sprintf("%s,%d", h.id, h.record(t).Epoch)
	if out, errOut, code := h.w.p.h.run(t, "ops", "chunk", "detach", "--volume", h.name, "--status-addr", status, "--at", token, "--timeout", "120s"); code != 0 {
		t.Fatalf("the detach: exit %d: %s %s", code, out, errOut)
	}
	if rec := h.record(t); rec.State != layout.StateDetached {
		t.Fatalf("after the detach the record is %s", layout.StateName(rec.State))
	}
}

// onAnotherServer starts a volume's process that sees nothing of this server: not its
// set-up, no guard of its own killed process, no hold.
func (h *hosted) onAnotherServer(t *testing.T, args []string) *daemon {
	t.Helper()
	hide := `for d in "$1" "$2" "$3"; do mount -t tmpfs -o mode=0755 none "$d" || exit 1; done; shift 3; exec "$@"`
	return h.w.p.h.start(t, "elsewhere", "unshare", append([]string{"--mount", "--propagation", "private", "sh", "-c", hide, "sh",
		filepath.Dir(hostSetupFile), filepath.Dir(guardPlace), filepath.Dir(holdPlace), h.w.p.h.volume}, args...)...)
}

// restoredElsewhere restores the volume on another server, which writes a block
// and, if asked, detaches it.
func (h *hosted) restoredElsewhere(t *testing.T, detach bool) {
	t.Helper()
	p, rec := h.w.p, h.record(t)
	base := t.TempDir()
	root, locks := filepath.Join(base, "root"), filepath.Join(base, "locks")
	if err := errors.Join(os.Mkdir(root, 0o700), os.Mkdir(locks, 0o700)); err != nil {
		t.Fatal(err)
	}
	a := bvAddrs{data: handoffAddress(t), ctrl: handoffAddress(t), status: handoffAddress(t), nvme: handoffAddress(t)}
	version := fmt.Sprintf("%s,%d,%d", h.id, rec.Gen, rec.History())
	v := h.onAnotherServer(t, p.restoreArgs("s2", root, locks, a, version, rec.Holder, "off"))
	c := p.serve(t, v, a.nvme)
	defer c.close()
	if err := errors.Join(c.tryWrite(9, fill("written-elsewher")), c.tryFlush()); err != nil {
		t.Fatal(err)
	}
	if !detach {
		return // it goes on serving until the test ends
	}
	c.close()
	h.detachAt(t, a.status)
	if err := v.wait(60 * time.Second); err != nil {
		t.Fatalf("the detached process elsewhere: %v; its log ends:\n%s", err, v.tail(20))
	}
}

// killedWithWrites is a volume whose process was killed after an acknowledged and
// flushed write that is in no cut.
func killedWithWrites(t *testing.T) *hosted {
	t.Helper()
	h := newHosted(t, newWished(t), true)
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	h.servedOnce(t, a, 6, fill("only-in-this-one"))
	h.killNow(t, 1)
	h.requireGuard(t, true, "after the kill")
	return h
}

// Detached by this copy: the program removes it. The volume starts here again
// with its data, on the same disk, and nobody has touched a directory.
func TestBlock13Host_ADetachedCopyIsRemoved(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	h.servedOnce(t, a, 6, fill("before-the-sleep"))
	h.detached(t, 1)
	if len(h.contents(t)) == 0 {
		t.Fatal("the control: there is no copy after the detach")
	}
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
	h.requireRemoved(t, "after the detach and the stop")

	b := h.call(t, "start", h.atRecord(t))
	if b.Outcome != "serving" {
		t.Fatalf("the volume wakes on the same server: %+v; want serving; the program's log ends:\n%s", b, h.m.tail(20))
	}
	c := dialed(t, b)
	if got := c.read(t, 6, 4096); !bytes.Equal(got, fill("before-the-sleep")) {
		t.Errorf("after the wake the block reads as %.20q", got)
	}
}

// The record is detached, but by the copy of another server; this one has
// writes that are nowhere else. It stays until the platform gives up exactly it.
func TestBlock13Host_ACopyThatAnotherOneDetachedStays(t *testing.T) {
	h := killedWithWrites(t)
	h.restoredElsewhere(t, true)
	was := h.contents(t)
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, "")
	c := h.staying(t, "after a detach elsewhere")
	h.requireSameCopy(t, was, "after a detach elsewhere")

	other := []byte(c.ID)
	other[0] = map[bool]byte{true: '1', false: '0'}[other[0] == '0']
	h.requireRefused(t, "drop-copy", h.drop(string(other), true), "another_copy")
	h.requireRefused(t, "drop-copy", h.drop(c.ID, false), "copy_needed")
	h.requireSameCopy(t, was, "after the refused calls")

	if r := h.call(t, "drop-copy", h.drop(c.ID, true)); r.Outcome != "dropped" {
		t.Fatalf("drop-copy with give-up: %+v; want dropped", r)
	}
	h.requireRemoved(t, "after drop-copy")
}

// The record names this very copy, and nothing else has its writes in order.
func TestBlock13Host_TheRecordsOwnCopyIsNeverDropped(t *testing.T) {
	h := killedWithWrites(t)
	was := h.contents(t)
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, "")
	c := h.staying(t, "while the record names it")
	h.requireRefused(t, "drop-copy", h.drop(c.ID, true), "copy_named")
	h.requireSameCopy(t, was, "after the refused call")
}

// The hold of the copy goes with it, one of another disk stays, and the guard
// of this boot stays: the volume is not opened here before a reboot.
func TestBlock13Host_AHeldCopyIsDroppedWithItsHold(t *testing.T) {
	for _, c := range []struct {
		name string
		own  bool // the hold is about this disk
	}{{"the hold of this disk", true}, {"the hold of another disk", false}} {
		t.Run(c.name, func(t *testing.T) {
			h := killedWithWrites(t)
			r := hold.Record{Format: 1, Volume: h.id.String(), Name: h.name, Disk: h.disk, Time: time.Now(), Operation: "sync", Error: "EIO, by the test"}
			if !c.own {
				r.Disk = "another-disk"
			}
			if err := hold.Write(holdPlace, r); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { h.remove(t, h.holdFile()) })
			h.restoredElsewhere(t, true) // else the record, and not what is closed here, refuses the start below
			h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, "")
			copy := h.staying(t, "after a restore elsewhere")
			if a := h.call(t, "drop-copy", h.drop(copy.ID, true)); a.Outcome != "dropped" {
				t.Fatalf("drop-copy of the held copy: %+v; want dropped", a)
			}
			h.requireRemoved(t, "after drop-copy")
			if left, err := hold.Look(holdPlace, h.id.String()); err != nil || (left == nil) != c.own {
				t.Errorf("the hold about %s is %+v, %v after drop-copy; want it gone: %t", r.Disk, left, err, c.own)
			}
			h.requireGuard(t, true, "after drop-copy")
			want := map[bool]string{true: "unclean_end", false: "held"}[c.own]
			if a := h.call(t, "start", h.atRecord(t)); a.Outcome == "serving" || a.Reason != want {
				t.Errorf("a start in the same boot: %+v; want a no as %s", a, want)
			}
		})
	}
}

// A restart of the old copy is held back on its way to the store and its process
// is killed. The volume is restored elsewhere and the copy dropped; then the restart
// comes to the store, which has to refuse it.
func TestBlock13Host_ALateRestartOfADroppedCopy(t *testing.T) {
	w, f := newWishedWithFaults(t)
	h := newHosted(t, w, true)
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
	f.arm(slices.Repeat([]headFault{faultHoldLate}, 50)...)
	start := h.later("start", h.again(2))
	poll(t, 60*time.Second, "no restart comes to the store", func() bool { return len(f.heldRequests()) > 0 })
	h.killNow(t, 3)
	f.arm()
	if r := answered(t, start, 3*time.Minute, "the start whose process was killed"); r.Outcome == "serving" {
		t.Fatalf("the start whose process was killed: %+v", r)
	}
	h.restoredElsewhere(t, false)
	h.requireStopped(t, h.call(t, "stop", h.seen(3)), 4, "")
	c := h.staying(t, "after a restore elsewhere")
	if r := h.call(t, "drop-copy", h.drop(c.ID, true)); r.Outcome != "dropped" {
		t.Fatalf("drop-copy: %+v; want dropped", r)
	}
	h.requireRemoved(t, "after drop-copy")
	record := h.recordBytes(t)
	late := f.releaseHeld()
	for i, err := range late {
		if err == nil {
			t.Errorf("the late restart %d of %d was taken by the store", i+1, len(late))
		}
	}
	if len(late) == 0 || !bytes.Equal(h.recordBytes(t), record) {
		t.Errorf("%d late restarts, and the record is changed: %t; want some, and no change", len(late), !bytes.Equal(h.recordBytes(t), record))
	}
	h.requireNothing(t, a.Address, "after the late restart")
}

// A kill, also of a volume that is wanted to run, leaves writes that are nowhere
// else. Without a command nothing of the copy is touched.
func TestBlock13Host_AKilledVolumesCopyStays(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	h.servedOnce(t, a, 6, fill("only-in-this-one"))
	h.requireRefused(t, "drop-copy", h.drop(h.record(t).ClaimID, true), "in_use")
	h.killNow(t, 1)
	was := h.contents(t)
	h.requireRefused(t, "drop-copy", h.drop(h.record(t).ClaimID, true), "in_use")
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, "")
	if c := h.staying(t, "after a kill"); !strings.HasPrefix(c.Stays, "copy_named") {
		t.Errorf("the copy stays for %q; want copy_named", c.Stays)
	}
	h.m.kill(t)
	h.start(t)
	h.staying(t, "after the program's next start")
	h.requireSameCopy(t, was, "after a kill")
}

// The claim of a copy that never served is on its way. The copy cannot be given
// up; the claim lands, and after the reboot the volume serves from it.
func TestBlock13Host_ACopyOnItsWayIsNotDropped(t *testing.T) {
	w, f := newWishedWithFaults(t)
	h := newHosted(t, w, true)
	f.arm(slices.Repeat([]headFault{faultHoldLate}, 50)...)
	start := h.later("start", h.first(0))
	poll(t, 60*time.Second, "no opening comes to the store", func() bool { return len(f.heldRequests()) > 0 })
	h.killNow(t, 1)
	f.arm()
	_ = answered(t, start, 3*time.Minute, "the start whose process was killed")
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, "")
	c, was := h.staying(t, "before its claim lands"), h.contents(t)
	h.requireRefused(t, "drop-copy", h.drop(c.ID, true), "copy_never_used")
	h.requireSameCopy(t, was, "after the refused call")
	if late := f.releaseHeld(); len(late) == 0 || late[0] != nil {
		t.Fatalf("the control: the late opening does not land: %v", late)
	}
	if rec := h.record(t); rec.State != layout.StateLive || rec.ClaimID != c.ID {
		t.Fatalf("the control: after the late opening the record is %s on %s; want live on %s", layout.StateName(rec.State), rec.ClaimID, c.ID)
	}
	h.reboot(t, nil)
	if a := h.call(t, "start", h.again(2)); a.Outcome != "serving" {
		t.Errorf("the volume whose claim landed late: %+v; want serving", a)
	}
}

// The volume is deleted and its old copy is still here. It goes only by its
// name, given up.
func TestBlock13Host_ADeletedVolumesCopy(t *testing.T) {
	h := killedWithWrites(t)
	h.restoredElsewhere(t, true)
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, "")
	p := h.w.p
	at := fmt.Sprintf("%s,%d", h.id, h.record(t).Gen)
	if out, errOut, code := p.h.run(t, "ops", "chunk", "named-delete", "--chunk-filer", p.env.cluster.filerGRPC, "--chunk-path", p.env.chunkPath, "--name", h.name, "--at", at); code != 0 || !strings.Contains(out, "DELETED") {
		t.Fatalf("the delete: exit %d: %s %s", code, out, errOut)
	}
	c, was := h.staying(t, "after the delete"), h.contents(t)
	h.requireRefused(t, "drop-copy", h.drop(c.ID, false), "copy_needed")
	h.requireSameCopy(t, was, "after the refused call")
	if a := h.call(t, "drop-copy", h.drop(c.ID, true)); a.Outcome != "dropped" {
		t.Fatalf("drop-copy of a deleted volume's copy: %+v; want dropped", a)
	}
	h.requireRemoved(t, "after drop-copy")
}

// The program is killed at each step of a removal and the power is cut there. The
// copy is whole under its name, or it has not that name any more, and nobody opens
// what is left. The program's next start ends the work, and the volume wakes here.
func TestBlock13Host_ARemovalIsCutOff(t *testing.T) {
	for _, c := range []struct {
		name, calls, killed string
		inside              bool // the call is about the removed directory's own files
	}{
		{"at the new name", "renameat2", `renameat2\(`, false},
		{"at the sync of the new name", syncs, `f(data)?sync\(`, false},
		{"before the first file is deleted", "unlinkat", `unlinkat\(`, false},
		{"at the first file", "unlinkat", `unlinkat\(`, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			h, fail, heal := onADiskToFail(t)
			a := h.call(t, "start", h.first(0))
			h.requireServes(t, a, 1)
			h.servedOnce(t, a, 6, fill("before-the-sleep"))
			at := h.w.d.root()
			if c.inside {
				at = filepath.Join(at, fmt.Sprintf(".removed-%s-%s", h.id, h.record(t).ClaimID))
			}
			h.detached(t, 1)
			was := h.contents(t)
			tracer := h.inject(t, c.calls, "signal=KILL:when=1", at)
			_ = h.later("stop", h.seen(1))
			h.killedIn(t, tracer, c.killed+`.*`+regexp.QuoteMeta(at))
			fail()
			heal()
			if _, err := os.Lstat(h.copyDir()); err == nil {
				h.requireSameCopy(t, was, "after the power cut")
			} else if !errors.Is(err, fs.ErrNotExist) {
				t.Fatal(err)
			}
			h.start(t)
			h.requireRemoved(t, "after the program's next start")
			b := h.call(t, "start", h.atRecord(t))
			if b.Outcome != "serving" {
				t.Fatalf("the volume wakes after the cut removal: %+v; want serving", b)
			}
			if got := dialed(t, b).read(t, 6, 4096); !bytes.Equal(got, fill("before-the-sleep")) {
				t.Errorf("after the wake the block reads as %.20q", got)
			}
		})
	}
}

// The sync: while the removal's name is not known to be safe on the disk no file
// of the copy is deleted, by nobody. When the disk syncs again the work goes on.
func TestBlock13Host_ARemovalWhoseSyncFails(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	h.servedOnce(t, a, 6, fill("before-the-sleep"))
	at, copy := h.w.d.root(), h.record(t).ClaimID
	h.detached(t, 1)
	was := len(h.contents(t))
	tracer := h.inject(t, syncs, "error=EIO", at)
	_ = h.later("stop", h.seen(1))
	const says = "what is left of removed copies is not deleted"
	removed := filepath.Join(at, fmt.Sprintf(".removed-%s-%s", h.id, copy))
	poll(t, 60*time.Second, "the program neither said that it could not go on nor went on", func() bool {
		_, old := os.Lstat(h.copyDir())
		_, gone := os.Lstat(removed)
		return h.m.has(says) || errors.Is(old, fs.ErrNotExist) && errors.Is(gone, fs.ErrNotExist)
	})
	files := 0
	err := filepath.WalkDir(removed, func(_ string, e fs.DirEntry, err error) error {
		if err == nil && e.Type().IsRegular() {
			files++
		}
		return err
	})
	if err != nil || files != was || was == 0 {
		t.Errorf("no sync was good, and of %d files of the copy %d are left (%v)", was, files, err)
	}
	h.requireNoNewVolume(t)
	tracer.kill(t)
	h.requireRemoved(t, "after the disk syncs again")
}

// The program looks at a stopped volume's copy and has the volume's lock for that
// time, 10 s if the store is away. A start of the volume waits for its turn: it serves,
// or is told at_work and nothing is changed. It is never "in use".
func TestBlock13Host_AStartWhileTheProgramLooks(t *testing.T) {
	starts := func(t *testing.T, h *hosted, c chan hostAnswer, n uint64) {
		t.Helper()
		a := answered(t, c, 3*time.Minute, "a start while the program looks")
		if a.Reason == "at_work" {
			h.requireWish(t, n-1, "stopped")
			t.Logf("told at_work: %+v", a)
			poll(t, time.Minute, "the volume does not start after the look", func() bool {
				a = h.call(t, "start", h.again(n-1))
				return a.Reason != "at_work"
			})
		}
		h.requireServes(t, a, n)
	}
	freeze := func(t *testing.T, h *hosted) (goOn func()) {
		t.Helper()
		filer := h.w.p.env.cluster.procs["filer"].cmd.Process
		if err := filer.Signal(syscall.SIGSTOP); err != nil {
			t.Fatal(err)
		}
		goOn = func() { _ = filer.Signal(syscall.SIGCONT) }
		t.Cleanup(goOn)
		return goOn
	}
	t.Run("right after the stop", func(t *testing.T) {
		h := newHosted(t, newWished(t), true)
		h.requireServes(t, h.call(t, "start", h.first(0)), 1)
		if a := h.call(t, "stop", h.seen(1)); a.Outcome != "stopped" {
			t.Fatalf("the stop: %+v", a)
		}
		starts(t, h, h.later("start", h.again(2)), 3)
	})
	t.Run("the store is away", func(t *testing.T) {
		h := newHosted(t, newWished(t), true)
		a := h.call(t, "start", h.first(0))
		h.requireServes(t, a, 1)
		h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
		h.m.kill(t)
		goOn := freeze(t, h)
		h.start(t) // it looks once more after its own start
		f, err := os.Open(filepath.Join(durable.HostVolumeLockDir, h.name+".lock"))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		poll(t, 60*time.Second, "the control: the program never has the volume's lock", func() bool { return lockedBy(t, f) == h.m.proc.Pid })
		start := h.later("start", h.again(2))
		select {
		case a := <-start:
			start = make(chan hostAnswer, 1)
			start <- a
		case <-time.After(time.Second):
			t.Log("the start waits while the program has the lock")
		}
		goOn()
		starts(t, h, start, 3)
	})
	t.Run("a stop while the store is away", func(t *testing.T) {
		h := killedWithWrites(t)
		goOn := freeze(t, h)
		h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, "") // it logs how long the lock is held
		goOn()
		h.staying(t, "after a look without the store")
	})
}

// requireNoNewVolume: the disk takes no volume that has no wish there.
func (h *hosted) requireNoNewVolume(t *testing.T) {
	t.Helper()
	other := h.beside(t, fmt.Sprintf("late-%d", time.Now().UnixNano()))
	a := other.call(t, "start", other.first(0))
	if a.Outcome != "refused" || a.Reason != "at_work" {
		t.Errorf("a new volume beside a removal that is not over: %+v; want refused as at_work", a)
	}
	other.requireNoTrace(t)
	if a.Outcome == "serving" { // only when the check above has failed: it must not keep the disk in use
		other.requireStopped(t, other.call(t, "stop", other.seen(1)), 2, a.Address)
		t.Logf("the admitted volume %s is stopped, and nothing of it runs", other.name)
	}
}

// The last sync: the files and the name of a removed copy are deleted, and nobody
// has synced that. The next program does not see the name and still takes no new
// volume before its own sync was good; a power cut then may bring the name back.
// Another volume on the disk is started and stopped as ever, also if that sync hangs.
func TestBlock13Host_ANameThatIsGoneMayComeBack(t *testing.T) {
	for _, c := range []struct{ name, what string }{
		{"the sync fails", "error=EIO"},
		{"the sync hangs", "delay_enter=600s"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h, fail, heal := onADiskToFail(t)
			a := h.call(t, "start", h.first(0))
			h.requireServes(t, a, 1)
			h.servedOnce(t, a, 6, fill("before-the-sleep"))
			other := h.beside(t, "n3")
			other.requireServes(t, other.call(t, "start", other.first(0)), 1)
			// A known volume whose making was cut off: its directory is there and empty.
			empty := h.beside(t, "n4")
			empty.requireServes(t, empty.call(t, "start", empty.first(0)), 1)
			empty.requireStopped(t, empty.call(t, "stop", empty.seen(1)), 2, "")
			h.remove(t, empty.copyFile())
			record := empty.recordBytes(t)
			at := h.w.d.root()
			removed := filepath.Join(at, fmt.Sprintf(".removed-%s-%s", h.id, h.record(t).ClaimID))
			h.detached(t, 1)
			tracer := h.inject(t, "unlinkat", "signal=KILL:when=1", at)
			_ = h.later("stop", h.seen(1))
			h.killedIn(t, tracer, `unlinkat\(.*`+regexp.QuoteMeta(at))
			if err := os.RemoveAll(removed); err != nil { // as the program does, and the end comes before a sync
				t.Fatal(err)
			}
			h.allOff(t, []*hosted{other})
			tracer = h.startInjected(t, syncs, c.what, at)
			defer tracer.kill(t) // before the cleanup kills the program, which strace would hold
			h.requireNoNewVolume(t)
			if b := empty.sees(h).call(t, "start", empty.atRecord(t)); b.Outcome != "refused" || b.Reason != "at_work" || b.N != 2 {
				t.Errorf("a full start without a local copy beside a removal that is not over: %+v; want refused as at_work, number 2", b)
			}
			if _, err := os.Lstat(empty.copyFile()); !errors.Is(err, fs.ErrNotExist) || !bytes.Equal(empty.recordBytes(t), record) {
				t.Errorf("the refused start has made a copy (%v) or changed the record", err)
			}
			other.sees(h)
			poll(t, 2*time.Minute, "the other volume does not serve after the program's start", func() bool { return other.volume(t).State == "serving" })
			other.requireStopped(t, other.call(t, "stop", other.seen(1)), 2, "")
			h.requireNoNewVolume(t)
			tracer.kill(t)
			h.m.kill(t)
			fail()
			heal()
			_, err := os.Lstat(removed)
			t.Logf("after the power cut the name of the removal: %v", err)
			h.start(t)
			h.requireRemoved(t, "after the program's next start")
			if b := h.call(t, "start", h.atRecord(t)); b.Outcome != "serving" {
				t.Fatalf("the volume wakes after the cut removal: %+v; want serving", b)
			}
		})
	}
}
