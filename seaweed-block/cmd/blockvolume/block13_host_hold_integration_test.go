//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/host/hold"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

func (h *hosted) said(t *testing.T, unit string) string {
	t.Helper()
	runTool(t, "journalctl", "--sync")
	return runTool(t, "journalctl", "--no-pager", "-b", "-o", "cat", "-u", unit)
}

func dialed(t *testing.T, a hostAnswer) *nvmeInitiator {
	t.Helper()
	c, err := dialNVMeErr(a.Address, plannedHandoffNQN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.close)
	return c
}

const holdPlace = "/var/lib/sw-block/holds"

// hostedToFail is a volume that serves through the program from a disk that can
// be made to fail and to work again. The faults are the kernel's own.
func hostedToFail(t *testing.T, before ...func()) (h *hosted, a hostAnswer, fail, heal func()) {
	t.Helper()
	h, fail, heal = onADiskToFail(t, before...)
	a = h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	h.requireHeld(t, false, "before the fault")
	return h, a, fail, heal
}

// onADiskToFail is that volume before its first start. What was not synced when
// the disk fails is lost: heal unmounts first, and no write gets there until then.
func onADiskToFail(t *testing.T, before ...func()) (h *hosted, fail, heal func()) {
	t.Helper()
	w := newWished(t)
	for _, do := range before {
		do()
	}
	return w.toFail(t)
}

func (w *wished) toFail(t *testing.T) (h *hosted, fail, heal func()) {
	t.Helper()
	loop := w.d.loop
	good := "0 " + runTool(t, "blockdev", "--getsz", loop) + " linear " + loop + " 0"
	fail, _ = w.d.throughMapping(t)
	h = newHosted(t, w, true)
	t.Cleanup(func() { h.remove(t, h.holdFile()) })
	return h, fail, func() {
		t.Helper()
		poll(t, 60*time.Second, "the failed disk cannot be unmounted", func() bool { return unix.Unmount(w.d.at, 0) == nil }) // the program reads it now and then
		for _, step := range [][]string{{"suspend"}, {"load", "--table", good}, {"resume"}} {
			runTool(t, "dmsetup", append(step, w.d.loop)...)
		}
		w.d.mount(t)
	}
}

func (h *hosted) holdFile() string { return holdPlace + "/" + h.id.String() + ".json" }

// heldAs is the mark of the volume's hold, as list shows it.
func (h *hosted) heldAs(t *testing.T) string {
	t.Helper()
	r, err := hold.Look(holdPlace, h.id.String())
	if err != nil || r == nil {
		t.Fatalf("the hold is %+v, %v; want one", r, err)
	}
	if v := h.volume(t); v.Hold != r.Mark {
		t.Errorf("list shows the hold as %q; want %q", v.Hold, r.Mark)
	}
	return r.Mark
}

func (h *hosted) release(mark string) map[string]any {
	return map[string]any{"volume": h.id.String(), "hold": mark, "sentence": "the cable was loose; replaced"}
}

func (h *hosted) requireHeld(t *testing.T, want bool, when string) {
	t.Helper()
	r, err := hold.Look(holdPlace, h.id.String())
	if err != nil || (r != nil) != want {
		t.Fatalf("%s: the hold is %+v, %v; want one: %t", when, r, err, want)
	}
	if want && (r.Volume != h.id.String() || r.Name != h.name || r.Disk != h.disk || r.Error == "") {
		t.Errorf("%s: the hold says %+v; want volume %s, name %s, disk %s and the error", when, r, h.id, h.name, h.disk)
	}
}

// guestSees writes and flushes on the failed disk. In what the guest has as
// good the fault must not be.
func (h *hosted) guestSees(t *testing.T, a hostAnswer, fail func()) {
	t.Helper()
	c, err := dialNVMeErr(a.Address, plannedHandoffNQN)
	if err != nil {
		t.Fatal(err)
	}
	defer c.close()
	if err := errors.Join(c.tryWrite(6, fill("before-the-error")), c.tryFlush()); err != nil {
		t.Fatalf("the control: a write and a flush on the good disk: %v", err)
	}
	fail()
	err = errors.Join(c.tryWrite(7, fill("after-the-error!")), c.tryFlush())
	if err == nil {
		t.Fatal("the control: a write and a flush on the failed disk were answered as good")
	}
	t.Logf("the guest's answer: %v", err)
}

// requireStaysHeld: a start is refused for the hold, and list says why.
func (h *hosted) requireStaysHeld(t *testing.T, address, when string) {
	t.Helper()
	v := h.down(t, "held")
	n, _ := h.wishOf(t)
	if a := h.call(t, "start", h.again(n)); a.Outcome == "serving" || a.Reason != "held" || !strings.Contains(a.Detail, "release-hold") {
		t.Errorf("%s: a start is answered with %+v (list: %+v); want a no as held that names release-hold", when, a, v)
	}
	h.requireNothing(t, address, when)
	h.requireHeld(t, true, when)
}

// The disk fails once and works again. Nobody opens the volume without
// a person, in this boot or a later one, also when the server goes down right
// after the guest had its error. This reboot is a kill: that the hold's file is
// synced before the answer is shown by the rows of package hold, not here.
func TestBlock13Host_AfterADiskFaultItStaysHeld(t *testing.T) {
	for _, atOnce := range []bool{false, true} {
		t.Run(map[bool]string{false: "it ends by itself", true: "killed right after the error"}[atOnce], func(t *testing.T) {
			h, a, fail, heal := hostedToFail(t)
			run := h.running(t, 1)
			gone := watched(t, run)
			h.guestSees(t, a, fail)
			if atOnce {
				if err := syscall.Kill(run.pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
					t.Fatal(err)
				}
			}
			poll(t, 60*time.Second, "the process does not end after the fault", gone)
			h.requireHeld(t, true, "after the fault")
			h.requireGuard(t, true, "after the fault")
			heal()
			if !atOnce {
				h.requireStaysHeld(t, a.Address, "in the same boot, the disk works again")
			}
			h.reboot(t, nil)
			h.requireStaysHeld(t, a.Address, "after a reboot")
			h.reboot(t, nil)
			h.requireStaysHeld(t, a.Address, "after a second one")
		})
	}
}

// release-hold needs the volume's lock and the right id. The guard of this
// boot stays, so the volume serves after the reboot and not before.
func TestBlock13Host_AHoldIsReleasedByAPerson(t *testing.T) {
	h, a, fail, heal := hostedToFail(t)
	h.requireRefused(t, "release-hold", h.release(""), "not_held")
	gone := watched(t, h.running(t, 1))
	h.guestSees(t, a, fail)
	poll(t, 60*time.Second, "the process does not end after the fault", gone)
	heal()
	h.down(t, "held")
	mark := h.heldAs(t)

	f, err := os.Open(filepath.Join(durable.HostVolumeLockDir, h.name+".lock")) // as a process of the volume has it
	if err == nil {
		err = unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
	}
	if err != nil {
		t.Fatal(err)
	}
	h.requireRefused(t, "release-hold", h.release(mark), "a_process_runs")
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	h.requireRefused(t, "release-hold", h.release(""), "another_hold") // the person has not said which
	noSentence := h.release(mark)
	delete(noSentence, "sentence")
	if r, err := h.tryCall("release-hold", noSentence); err != nil || r.code < 400 {
		t.Errorf("release-hold without a sentence: %+v, %v; want a no", r, err)
	}
	other := []byte(h.id.String())
	other[0] = map[bool]byte{true: '1', false: '0'}[other[0] == '0']
	ofAnother := h.release(mark)
	ofAnother["volume"] = string(other)
	if r, err := h.tryCall("release-hold", ofAnother); err != nil || r.code < 400 {
		t.Errorf("release-hold of another id: %+v, %v; want a no", r, err)
	}
	h.requireHeld(t, true, "after the refused calls")

	if r := h.call(t, "release-hold", h.release(mark)); r.Outcome != "released" {
		t.Fatalf("release-hold: %+v; want released", r)
	}
	h.requireHeld(t, false, "after the release")
	h.requireGuard(t, true, "after the release")
	if log := h.m.tail(200); !strings.Contains(log, "the cable was loose; replaced") {
		t.Error("the program's log does not have the sentence")
	}
	h.down(t, "unclean_end")
	h.reboot(t, nil)
	poll(t, 2*time.Minute, "the volume does not serve after release and reboot", func() bool { return h.volume(t).State == "serving" })
	c, err := dialNVMeErr(h.volume(t).Address, plannedHandoffNQN)
	if err != nil {
		t.Fatal(err)
	}
	defer c.close()
	if got := c.read(t, 6, 4096); !bytes.Equal(got, fill("before-the-error")) {
		t.Errorf("what was flushed before the fault reads as %.20q", got)
	}
}

// A stop from outside after a fault does not make a clean
// end of it. Once the disk works
// again a stop ends well, and never says that everything is in the store.
func TestBlock13Host_AStopAfterAFaultIsNoCleanEnd(t *testing.T) {
	h, a, fail, heal := hostedToFail(t)
	gone := watched(t, h.running(t, 1))
	h.guestSees(t, a, fail)
	stop := h.later("stop", h.seen(1))
	poll(t, 60*time.Second, "the process does not end after the fault", gone)
	t.Logf("the stop: %+v", answered(t, stop, 3*time.Minute, "the stop after a fault"))
	h.requireHeld(t, true, "after the stop")
	h.requireGuard(t, true, "after the stop")
	heal()
	n, _ := h.wishOf(t)
	again := h.call(t, "stop", h.seen(n))
	t.Logf("a stop beside the hold: %+v", again)
	h.requireStopped(t, again, n+1, a.Address)
	if again.Covered != "not known" {
		t.Errorf("a stop beside the hold says covered %q; want not known", again.Covered)
	}
	h.requireHeld(t, true, "after the second stop")
	h.requireGuard(t, true, "after the second stop")
	h.reboot(t, nil)
	n, _ = h.wishOf(t)
	if r := h.call(t, "start", h.again(n)); r.Outcome == "serving" || r.Reason != "held" {
		t.Errorf("a start after the stop and a reboot: %+v; want a no as held", r)
	}
}

// heldAfterReboot is a volume that is held and has no guard: only the hold keeps
// it closed.
func heldAfterReboot(t *testing.T) (h *hosted, mark string, fail, heal func()) {
	t.Helper()
	h, a, fail, heal := hostedToFail(t)
	gone := watched(t, h.running(t, 1))
	h.guestSees(t, a, fail)
	poll(t, 60*time.Second, "the process does not end after the fault", gone)
	heal()
	h.reboot(t, nil)
	h.requireStaysHeld(t, a.Address, "after a reboot")
	h.requireGuard(t, false, "after a reboot")
	return h, h.heldAs(t), fail, heal
}

// comesBack: the volume serves without a call, with what was flushed before the fault.
func (h *hosted) comesBack(t *testing.T, when string) hostVolume {
	t.Helper()
	poll(t, 2*time.Minute, "the volume does not serve "+when, func() bool { return h.volume(t).State == "serving" })
	v := h.volume(t)
	c := dialed(t, hostAnswer{Address: v.Address})
	defer c.close()
	if got := c.read(t, 6, 4096); !bytes.Equal(got, fill("before-the-error")) {
		t.Errorf("%s: what was flushed before the fault reads as %.20q", when, got)
	}
	return v
}

// requireClosed: a start is refused, and nothing serves.
func (h *hosted) requireClosed(t *testing.T, reason, when string) {
	t.Helper()
	n, _ := h.wishOf(t)
	if r := h.call(t, "start", h.again(n)); r.Outcome == "serving" || r.Reason != reason {
		t.Errorf("%s: a start is answered with %+v; want a no as %s", when, r, reason)
	}
	poll(t, 90*time.Second, "list never says "+reason, func() bool { return h.volume(t).Reason == reason })
	h.requireNothing(t, "", when)
}

// requireNotHeld: the release is over or its end is lost; the answer says if the
// server is to be rebooted.
func (h *hosted) requireNotHeld(t *testing.T, mark string, reboot bool) {
	t.Helper()
	if r := h.requireRefused(t, "release-hold", h.release(mark), "not_held"); strings.Contains(r.Detail, "reboot") != reboot {
		t.Errorf("the same release again: %+v; want it to name a reboot: %t", r, reboot)
	}
}

// A release that does not come to its end. Between the unlink and its sync
// nobody knows what a power loss would leave, so nobody opens the volume before
// the next boot, also not a new manager.
func TestBlock13Host_AReleaseThatDoesNotEnd(t *testing.T) {
	guard := func(h *hosted) string { return filepath.Join(guardPlace, h.id.String()) }
	dir := `sync\(\d+<` + regexp.QuoteMeta(holdPlace) + `>`
	for _, c := range []struct {
		name, calls, what string
		at                func(h *hosted) string
		killed            string // in this call; "": the call fails
		held              bool   // the hold is still there
	}{
		{"the sync fails", syncs, "error=EIO", func(*hosted) string { return holdPlace }, "", false},
		{"killed before the hold goes", "unlinkat", "signal=KILL:when=1", (*hosted).holdFile, `unlinkat\(.*\.json`, true},
		{"killed before the sync", syncs, "signal=KILL:when=1", func(*hosted) string { return holdPlace }, dir, false},
		{"killed before the guard goes", "unlinkat", "signal=KILL:when=1", guard, `unlinkat\(.*/guard/`, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			h, mark, _, _ := heldAfterReboot(t)
			tracer := h.inject(t, c.calls, c.what, c.at(h))
			if c.killed == "" {
				if r := h.call(t, "release-hold", h.release(mark)); r.Outcome != "refused" || r.Reason != "hold_unknown" {
					t.Errorf("the release: %+v; want refused, hold_unknown", r)
				}
				h.requireClosed(t, "unclean_end", "after the release")
				h.requireNotHeld(t, mark, true)
				tracer.kill(t)
				h.m.kill(t)
			} else {
				_ = h.later("release-hold", h.release(mark))
				h.killedIn(t, tracer, c.killed)
			}
			h.requireHeld(t, c.held, "after the release")
			h.requireGuard(t, true, "after the release")
			h.start(t)
			h.requireClosed(t, map[bool]string{false: "unclean_end", true: "held"}[c.held], "with a new manager")
			if !c.held {
				h.requireNotHeld(t, mark, true)
			}
			h.reboot(t, nil)
			if c.held {
				h.requireStaysHeld(t, "", "after a reboot")
				if r := h.call(t, "release-hold", h.release(mark)); r.Outcome != "released" {
					t.Errorf("the same release after the reboot: %+v; want released", r)
				}
			}
			h.comesBack(t, "after the release and a reboot")
		})
	}
	t.Run("killed when it is done and not answered", func(t *testing.T) {
		h, mark, _, _ := heldAfterReboot(t)
		// The volume's lock is given back after the guard is away.
		_ = h.inject(t, "close", "signal=KILL:when=1", filepath.Join(durable.HostVolumeLockDir, h.name+".lock"))
		_ = h.later("release-hold", h.release(mark))
		if err := h.m.wait(60 * time.Second); err == nil {
			t.Fatal("the program was not killed")
		}
		h.requireHeld(t, false, "after the release")
		if _, err := os.Lstat(guard(h)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("the guard is there (%v): the release was not over, the test shows nothing", err)
		}
		h.start(t)
		h.comesBack(t, "with a new manager")
		if r := h.call(t, "release-hold", h.release(mark)); r.Outcome != "refused" || r.Reason != "not_held" {
			t.Errorf("the same release again: %+v; want refused, not_held", r)
		}
	})
}

// A unit was asked for before the volume was held, and comes to the volume's
// lock only after the release. The manager's own look was long ago; what the
// process finds under the lock decides.
func TestBlock13Host_AQueuedUnitMeetsARelease(t *testing.T) {
	for _, c := range []struct {
		name          string
		guarded, ends bool
		serves        bool
	}{
		{"the release does not end", false, false, false},
		{"the release ends beside an older guard", true, true, false},
		{"the release ends without an older guard", false, true, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			h, a, _, _ := hostedToFail(t)
			g := dialed(t, a)
			if err := errors.Join(g.tryWrite(6, fill("before-the-error")), g.tryFlush()); err != nil {
				t.Fatal(err)
			}
			g.close()
			h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
			h.at(t, "hold", "^systemd-run ")
			_ = h.later("start", h.again(2))
			h.waitHeld(t)
			h.m.kill(t) // the call to systemd is still to come
			if err := hold.Write(holdPlace, hold.Record{Format: 1, Volume: h.id.String(), Name: h.name, Disk: h.disk, Time: time.Now(), Operation: "sync", Error: "EIO, by the test"}); err != nil {
				t.Fatal(err)
			}
			if c.guarded {
				if err := os.WriteFile(filepath.Join(guardPlace, h.id.String()), nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			h.start(t)
			h.down(t, "held")
			mark := h.heldAs(t)
			want := "released"
			if !c.ends {
				tracer := h.inject(t, syncs, "error=EIO", holdPlace)
				defer tracer.kill(t)
				want = "refused"
			}
			if r := h.call(t, "release-hold", h.release(mark)); r.Outcome != want {
				t.Fatalf("the release: %+v; want %s", r, want)
			}
			h.requireHeld(t, false, "after the release")
			h.requireGuard(t, !c.serves, "after the release")
			h.letGo(t)
			if c.serves {
				h.comesBack(t, "after the release")
				return
			}
			unit := unitName(h.id.String(), 3)
			poll(t, 60*time.Second, "the unit that was queued never came to its end", func() bool { return strings.Contains(h.said(t, unit), "unclean_end") })
			if text := h.said(t, unit); strings.Contains(text, "nvme-listening") {
				t.Errorf("the queued unit served:\n%s", text)
			}
			h.requireClosed(t, "unclean_end", "after the queued unit")
			h.requireGuard(t, true, "after the queued unit")
		})
	}
}

// A late call for the first fault does not take away the hold of a second.
func TestBlock13Host_ALateReleaseDoesNotTakeTheNextHold(t *testing.T) {
	h, first, fail, _ := heldAfterReboot(t)
	if r := h.call(t, "release-hold", h.release(first)); r.Outcome != "released" {
		t.Fatalf("the release: %+v; want released", r)
	}
	v := h.comesBack(t, "after the release")
	gone := watched(t, h.running(t, v.N))
	h.guestSees(t, hostAnswer{Address: v.Address}, fail)
	poll(t, 60*time.Second, "the process does not end after the second fault", gone)
	h.down(t, "held")
	second := h.heldAs(t)
	if second == first {
		t.Fatalf("both holds have the mark %s", first)
	}
	if r := h.requireRefused(t, "release-hold", h.release(first), "another_hold"); !strings.Contains(r.Detail, second) {
		t.Errorf("the no does not name the hold that is there, %s: %+v", second, r)
	}
	h.requireHeld(t, true, "after the late call")
	if now := h.heldAs(t); now != second {
		t.Errorf("the hold is %s now, was %s", now, second)
	}
}

// Without the place of the guards nobody could say that a release did not end.
// So nothing is released and nothing starts, and only a boot makes the place.
func TestBlock13Host_AReleaseWithoutTheGuardsPlace(t *testing.T) {
	away := guardPlace + "-away"
	without := func(t *testing.T) (back func()) {
		t.Helper()
		if err := os.Rename(guardPlace, away); err != nil {
			t.Fatal(err)
		}
		back = func() {
			if _, err := os.Lstat(away); err == nil {
				if err := os.Rename(away, guardPlace); err != nil {
					t.Error(err)
				}
			}
		}
		t.Cleanup(back)
		return back
	}
	t.Run("before the release", func(t *testing.T) {
		h, mark, _, _ := heldAfterReboot(t)
		back := without(t)
		h.requireRefused(t, "release-hold", h.release(mark), "guard_unknown")
		h.requireHeld(t, true, "after the refused release")
		back()
		if r := h.call(t, "release-hold", h.release(mark)); r.Outcome != "released" {
			t.Errorf("the release when the place is back: %+v; want released", r)
		}
	})
	t.Run("after a release that did not end", func(t *testing.T) {
		h, mark, _, _ := heldAfterReboot(t)
		tracer := h.inject(t, syncs, "error=EIO", holdPlace)
		if r := h.call(t, "release-hold", h.release(mark)); r.Outcome != "refused" || r.Reason != "hold_unknown" {
			t.Fatalf("the release: %+v; want refused, hold_unknown", r)
		}
		tracer.kill(t)
		h.m.kill(t)
		h.requireHeld(t, false, "after the release")
		back := without(t)
		h.start(t)
		h.requireClosed(t, "guard_unknown", "with a new manager and without the guards' place")
		if _, err := os.Lstat(guardPlace); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the guards' place was made again (%v)", err)
		}
		back() // the boot makes it, and empty
		h.reboot(t, nil)
		h.comesBack(t, "after a reboot")
	})
}

// slowed lets strace act on the volume's own process, in one or more kernel
// calls that name one of the paths. A call that is held so can be killed, unlike
// one that hangs in the disk.
func (h *hosted) slowed(t *testing.T, pid int, paths []string, inject ...string) *daemon {
	t.Helper()
	args := []string{"-f", "-y", "-s", "8192", "-p", strconv.Itoa(pid)}
	calls := make([]string, len(inject))
	for i, what := range inject {
		calls[i], _, _ = strings.Cut(what, ":")
		args = append(args, "-e", "inject="+what)
	}
	args = append(args, "-e", "trace="+strings.Join(calls, ","))
	for _, p := range paths {
		args = append(args, "-P", p)
	}
	h.straces++
	tracer := h.w.p.h.start(t, fmt.Sprintf("strace-%d", h.straces), "strace", args...)
	h.traced(t, pid, tracer)
	return tracer
}

// writtenDown has every call of the process written down that changes or syncs a file.
func (h *hosted) writtenDown(t *testing.T, pid int) *daemon {
	t.Helper()
	h.straces++
	tracer := h.w.p.h.start(t, fmt.Sprintf("strace-%d", h.straces), "strace", "-f", "-y", "-s", "300", "-p", strconv.Itoa(pid), "-e", "trace="+copyCalls)
	h.traced(t, pid, tracer)
	return tracer
}

// openAs is the name that the process has for a directory which it holds open.
func openAs(t *testing.T, pid int, dir string) string {
	t.Helper()
	fds, _ := filepath.Glob(fmt.Sprintf("/proc/%d/fd/*", pid))
	for _, fd := range fds {
		if of, err := os.Readlink(fd); err == nil && of == dir {
			return "/proc/self/fd/" + filepath.Base(fd)
		}
	}
	t.Fatalf("NOT VALID: the process does not hold %s open", dir)
	return ""
}

// lockFree asks for the volume's lock as a second process would.
func (h *hosted) lockFree(t *testing.T) bool {
	t.Helper()
	f, err := os.Open(filepath.Join(durable.HostVolumeLockDir, h.name+".lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err = unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil && !errors.Is(err, unix.EWOULDBLOCK) {
		t.Fatal(err)
	}
	return err == nil
}

// requireNotKnownEnd: the process said only that it did not end clean, and named
// no disk fault. The guard keeps the volume closed in this boot.
func (h *hosted) requireNotKnownEnd(t *testing.T, unit string) {
	t.Helper()
	text := h.said(t, unit)
	if !strings.Contains(text, "not_clean") || strings.Contains(text, "disk_fault") || strings.Contains(text, "input/output error") {
		t.Errorf("the last words are:\n%s\nwant not_clean, and no word of a disk fault", text)
	}
	h.requireGuard(t, true, "after an end that is not known")
}

// The hold is synced within the 10 s, or not. The
// guest waits for it, and learns of a fault only when it is written down.
func TestBlock13Host_AHoldInTimeAndOneTooLate(t *testing.T) {
	for _, c := range []struct {
		name  string
		delay string
		held  bool
		least time.Duration
	}{{"after 7 s", "7s", true, 7 * time.Second}, {"after 13 s", "13s", false, 9 * time.Second}} {
		t.Run(c.name, func(t *testing.T) {
			h, a, fail, heal := hostedToFail(t)
			run := h.running(t, 1)
			gone := watched(t, run)
			h.slowed(t, run.pid, []string{holdPlace}, "fsync:delay_enter="+c.delay)
			began := time.Now()
			h.guestSees(t, a, fail)
			if took := time.Since(began); took < c.least || took > 20*time.Second {
				t.Errorf("the guest had its error after %s; want %s or a little more", took, c.least)
			}
			poll(t, 60*time.Second, "the process does not end after the fault", gone)
			heal()
			if !c.held {
				h.requireNotKnownEnd(t, run.unit)
				n, _ := h.wishOf(t)
				if r := h.call(t, "start", h.again(n)); r.Outcome == "serving" || r.Reason != "held" && r.Reason != "unclean_end" {
					t.Errorf("a start after the late hold: %+v; want a no as held or unclean_end", r)
				}
				return // after a reboot either is right
			}
			if text := h.said(t, run.unit); !strings.Contains(text, "disk_fault_held") {
				t.Errorf("the last words are:\n%s\nwant disk_fault_held", text)
			}
			h.requireStaysHeld(t, a.Address, "written in time")
			h.reboot(t, nil)
			h.requireStaysHeld(t, a.Address, "written in time, after a reboot")
		})
	}
}

// After a fault nobody writes the record through this process any more, and one
// who asks is told so. Deleting a snapshot is one write of the record and needs
// nothing of the disk. It is asked for while the hold is on its way.
func TestBlock13Host_AfterAFaultTheRecordStays(t *testing.T) {
	h, fail, _ := onADiskToFail(t)
	call := h.first(0)
	args := slices.Clone(theirs)
	args[slices.Index(args, "--chunk-snapshot-schedule")+1] = "daily:3" // the first one is due at once
	call["args"] = args
	a := h.call(t, "start", call)
	h.requireServes(t, a, 1)
	c := dialed(t, a)
	if err := errors.Join(c.tryWrite(6, fill("before-the-error")), c.tryFlush()); err != nil {
		t.Fatal(err)
	}
	var rec layout.Head
	poll(t, 2*time.Minute, "NOT VALID: the volume has no snapshot", func() bool {
		rec = h.record(t)
		return len(rec.Snapshots) == 1 && rec.Activity.Kind == layout.ActIdle
	})
	var w struct{ Args []string }
	b, err := os.ReadFile(h.file())
	if err := errors.Join(err, json.Unmarshal(b, &w)); err != nil {
		t.Fatal(err)
	}
	var ask []string
	for name, s := range rec.Snapshots {
		ask = []string{"ops", "chunk", "snapshot-delete", "--volume", h.name, "--status-addr", w.Args[slices.Index(w.Args, "--status-addr")+1],
			"--at", fmt.Sprintf("%s,%d", h.id, rec.Epoch), "--name", name, "--gen", strconv.FormatUint(s.Gen, 10), "--timeout", "5s"}
	}
	run := h.running(t, 1)
	gone := watched(t, run)
	slow := h.slowed(t, run.pid, []string{holdPlace}, "fsync:delay_enter=13s")
	fail()
	wrote := make(chan error, 1)
	go func() { wrote <- errors.Join(c.tryWrite(7, fill("after-the-error!")), c.tryFlush()) }()
	poll(t, 30*time.Second, "NOT VALID: the hold is not on its way", func() bool { _, began := holdSync(slow.text(t)); return began })
	was := h.recordBytes(t)
	out, errOut, code := h.w.p.h.run(t, ask...)
	if gone() {
		t.Fatal("NOT VALID: the process had ended before the answer")
	}
	if code == 0 || !strings.Contains(out+errOut, "writes the record no more") {
		t.Errorf("a write of the record after the fault: exit %d: %s %s; want it refused and not sent", code, out, errOut)
	}
	if err := <-wrote; err == nil {
		t.Error("the control: the guest's write after the fault was answered as good")
	}
	poll(t, 60*time.Second, "the process does not end after the fault", gone)
	if now := h.recordBytes(t); !bytes.Equal(now, was) {
		t.Errorf("the record was written after the fault:\n%s\nwas\n%s", now, was)
	}
}

// The disk of the holds is full.
func TestBlock13Host_NoRoomForTheHold(t *testing.T) {
	h, a, fail, _ := hostedToFail(t, func() {
		if err := unix.Mount("tmpfs", holdPlace, "tmpfs", 0, "size=64k"); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := unix.Unmount(holdPlace, unix.MNT_DETACH); err != nil {
				t.Errorf("the small place of the holds: %v", err)
			}
		})
		if err := os.WriteFile(filepath.Join(holdPlace, "full"), make([]byte, 128<<10), 0o600); !errors.Is(err, unix.ENOSPC) {
			t.Fatalf("the control: the place of the holds is not full: %v", err)
		}
	})
	run := h.running(t, 1)
	gone := watched(t, run)
	h.guestSees(t, a, fail)
	poll(t, 60*time.Second, "the process does not end after the fault", gone)
	h.requireNotKnownEnd(t, run.unit)
	h.requireHeld(t, false, "without room")
}

// A sync hangs in the volume's own disk, so
// nobody can end the process. It is the volume's own sync after an answered flush:
// behind a guest's flush that hangs no write gets to the disk, so none meets a fault.
// The hold does not come, or it comes in time. Either way the process has no
// connection any more, and nobody else gets the volume's lock until it is really
// gone.
func TestBlock13Host_AProcessThatCannotEnd(t *testing.T) {
	for _, held := range []bool{false, true} {
		t.Run(map[bool]string{false: "no hold comes", true: "the hold is written"}[held], func(t *testing.T) {
			h, a, _, _ := hostedToFail(t)
			run := h.running(t, 1)
			gone := watched(t, run)
			hangs := dialed(t, a)
			meets, err := hangs.secondQueue(a.Address) // a second login would end the first
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(meets.close)
			slow := h.slowed(t, run.pid, []string{h.copyFile()}, "fsync:delay_enter=3s", "pwrite64:delay_enter=1") // the write only for its line
			if err := errors.Join(hangs.tryWrite(6, fill("before-the-error")), hangs.tryFlush()); err != nil {
				t.Fatal(err)
			}
			slow.waitLog(t, 30*time.Second, `"before-the-error`) // to its own place; the log has a header before it
			goOn := sync.OnceFunc(func() { runTool(t, "dmsetup", "resume", h.w.d.loop) })
			t.Cleanup(goOn)
			runTool(t, "dmsetup", "suspend", "--nolockfs", "--noflush", h.w.d.loop)
			var hung hungSync
			poll(t, 30*time.Second, "NOT VALID: no sync of the volume's file hangs in the disk", func() (is bool) { hung, is = syncHangs(run.pid, h.copyFile()); return is })
			slow.kill(t)
			_, after, _ := strings.Cut(slow.text(t), `"before-the-error`)
			waits := 0
			for _, c := range straceCalls(after) {
				if c.name == "fsync" && c.result != "" {
					t.Fatalf("NOT VALID: a sync has ended after the block's write to its own place: %+v", c)
				}
				if c.name == "fsync" && c.thread == hung.thread {
					waits++
				}
			}
			if waits != 1 {
				t.Fatalf("NOT VALID: thread %s, which hangs, began %d syncs after the block's write to its own place; want one: %.4000s", hung.thread, waits, after)
			}
			paths, faults := []string{h.copyFile()}, []string{"pwrite64:error=EIO"}
			if !held {
				paths, faults = append(paths, holdPlace), append(faults, "fsync:delay_enter=600s")
			}
			met := h.slowed(t, run.pid, paths, faults...)

			began := time.Now()
			wrote, flushed := make(chan error, 1), make(chan error, 1)
			go func() { wrote <- meets.tryWrite(7, fill("after-the-error!")) }()
			var write straceCall
			poll(t, 30*time.Second, "NOT VALID: the guest's write has no result in the disk", func() bool { write, _ = writeOf(met.text(t), "after-the-error!"); return write.result != "" })
			if !write.injected() {
				t.Fatalf("NOT VALID: the guest's write is not the call that failed: thread %s, %s", write.thread, write.result)
			}
			go func() { flushed <- hangs.tryFlush() }()
			if err := <-wrote; err == nil {
				t.Fatal("the control: the write that failed was answered as good")
			}
			if took := time.Since(began); !held && (took < 9*time.Second || took > 20*time.Second) || held && took > 9*time.Second {
				t.Errorf("the write that met the fault ended after %s; want 9s to 20s without the hold, at most 9s with it (the hold is written: %t)", took, held)
			}
			select {
			case err := <-flushed:
				if err == nil {
					t.Error("a flush after the fault was answered as good")
				}
				_ = hangs.io.SetReadDeadline(time.Now().Add(10 * time.Second))
				if _, err := hangs.io.Read(make([]byte, 1)); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
					t.Errorf("the other connection is still there (the hold is written: %t): %v", held, err)
				}
			case <-time.After(10 * time.Second):
				t.Errorf("the other connection is still there (the hold is written: %t): its flush waits", held)
			}
			if c, err := dialNVMeErr(a.Address, plannedHandoffNQN); err == nil {
				c.close()
				t.Error("the process still takes connections")
			}
			if held {
				h.requireHeld(t, true, "while the process cannot end")
				poll(t, 10*time.Second, "the last words are not disk_fault_held", func() bool { return strings.Contains(h.said(t, run.unit), "disk_fault_held") })
			} else {
				poll(t, 10*time.Second, "the last words are not not_clean", func() bool { return strings.Contains(h.said(t, run.unit), "not_clean") })
				h.requireNotKnownEnd(t, run.unit)
			}
			if gone() || h.lockFree(t) {
				t.Errorf("while a call hangs in the disk: the process is gone: %t; the lock is free: %t; want neither", gone(), h.lockFree(t))
			}
			if now, is := syncHangs(run.pid, h.copyFile()); !is || now != hung {
				t.Fatalf("NOT VALID: the sync did not hang until here: %+v, was %+v", now, hung)
			}
			goOn()
			if !held {
				// strace never lets go a thread whose call it holds back: the thread stops at its
				// own exit, with the process's files and so the lock. So first: every other
				// thread has ended, and the sync of the hold is still withheld.
				if on := strings.TrimSpace(runTool(t, "dmsetup", "info", "-c", "--noheadings", "-o", "suspended", h.w.d.loop)); on != "Active" {
					t.Fatalf("NOT VALID: the disk does not go on: %s", on)
				}
				hold, began := holdSync(met.text(t))
				if !began {
					t.Fatal("NOT VALID: no sync of the holds' place has begun")
				}
				h.onlyAtItsExit(t, run.pid, met, hold.thread)
				if hold, _ = holdSync(met.text(t)); hold.result != "" && hold.result != "?" {
					t.Fatalf("NOT VALID: the sync of the holds' place was not withheld until the end: %+v", hold)
				}
				met.kill(t)
			}
			poll(t, 60*time.Second, "the process does not end after its disk goes on", gone)
			poll(t, 10*time.Second, "the lock is not free after the process has ended", func() bool { return h.lockFree(t) })
			h.requireGuard(t, true, "after the real end")
			if held { // else its name is there and nobody has synced it: either is right
				h.requireHeld(t, true, "after the real end")
			}
			code := "status=75/"
			if held {
				code = "status=74/"
			}
			poll(t, 10*time.Second, "systemd does not know the end as "+code, func() bool { return strings.Contains(h.said(t, run.unit), code) })
			if strings.Contains(h.said(t, run.unit), "nvme: the target closes") { // the process is gone, so this is all it said; the line comes before the close waits for anything
				t.Errorf("the end after a disk fault has started the ordinary shutdown (the hold is written: %t)", held)
			}
		})
	}
}

// In this boot: the sync of a new copy fails. There is no hold and no claim, and
// nobody takes what is there for good. The kernel still has every byte and writes
// it later, so the start after the reboot finds a whole file: parts that are really
// missing are the next test. The restore is a unit test
// (TestANewCopyWhoseMakingFails): the program has none yet.
func TestBlock13Host_ANewCopyThatCannotBeMade(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	t.Cleanup(func() { h.remove(t, h.holdFile()) })
	held := h.holdUnits(t)
	h.write(t, held(h), "")
	record := h.recordBytes(t)
	start := h.later("start", h.first(0))
	unit := unitName(h.id.String(), 1)
	poll(t, 60*time.Second, "the unit is not there", func() bool { _, ok := runOfUnit(t, unit); return ok })
	run := h.running(t, 1)
	h.slowed(t, run.pid, []string{h.copyFile()}, "fsync:error=EIO")
	h.remove(t, held(h))
	if a := answered(t, start, 3*time.Minute, "the first start"); a.Outcome == "serving" {
		t.Fatalf("the control: the volume serves from a copy whose sync failed: %+v", a)
	}
	h.down(t, "unclean_end")
	h.requireHeld(t, false, "after the failed making")
	h.requireGuard(t, true, "after the failed making")
	if !bytes.Equal(h.recordBytes(t), record) {
		t.Error("the record was changed for a copy that could not be made")
	}
	n, _ := h.wishOf(t)
	h.requireRefused(t, "start", h.first(n), "unclean_end")
	h.reboot(t, nil)
	n, _ = h.wishOf(t)
	a := h.call(t, "start", h.first(n))
	t.Logf("after a reboot: %+v", a)
	if a.Outcome != "serving" {
		return // refused is right too
	}
	g := dialed(t, a)
	if got := g.read(t, 6, 4096); !bytes.Equal(got, make([]byte, 4096)) {
		t.Errorf("the new volume reads as %.20q", got)
	}
	if err := errors.Join(g.tryWrite(6, fill("on-the-whole-one")), g.tryFlush()); err != nil {
		t.Error(err)
	}
}

// After a power cut: the n-th sync of the new copy fails and what was not
// synced is really lost. The volume then starts whole or is refused: whole is
// that it reads as zeros and has a flushed write after one more power cut.
// From the moment the opening may be sent a failed sync is a fault of a copy that
// was made: held, also when the record does not name it yet. The record in the store
// shows here that the opening was sent. A fault right before it, an opening that is
// lost, and the restore are a unit test (TestANewCopyWhoseMakingFails).
func TestBlock13Host_ANewCopyWithLostParts(t *testing.T) {
	unmade, made := 0, 0
	for n := 1; n <= 5; n++ {
		name, inject := fmt.Sprintf("sync %d fails", n), []string{fmt.Sprintf("fsync:error=EIO:when=%d", n)} // counted for each thread
		opened := n == 5
		if opened { // the disk itself fails while the answer of the opening is held back
			name = "the disk fails after the opening"
		}
		t.Run(name, func(t *testing.T) {
			w, front := newWishedWithFaults(t)
			h, fail, heal := w.toFail(t)
			held := h.holdUnits(t)
			h.write(t, held(h), "")
			record := h.recordBytes(t)
			start := h.later("start", h.first(0))
			unit := unitName(h.id.String(), 1)
			poll(t, 60*time.Second, "the unit is not there", func() bool { _, ok := runOfUnit(t, unit); return ok })
			pid := h.running(t, 1).pid
			var tracer *daemon
			if opened {
				tracer = h.writtenDown(t, pid)
			} else {
				tracer = h.slowed(t, pid, []string{h.copyFile()}, inject...)
			}
			before, copy := "", theCopy{dir: filepath.Dir(h.copyFile())}
			if opened {
				front.landed, front.answer = make(chan struct{}), make(chan struct{})
				front.arm(faultHoldReply)
			}
			h.remove(t, held(h))
			if opened {
				select {
				case <-front.landed:
				case <-time.After(2 * time.Minute):
					t.Fatal("no opening came to the store")
				}
				copy.alias = openAs(t, pid, copy.dir)
				landed := len(copy.calls(tracer.text(t)))
				fail()
				before = tracer.text(t)
				if calls := copy.calls(before); len(calls) != landed {
					t.Fatalf("NOT VALID: a call came between the opening and the failure of the disk: %+v", calls[landed:])
				}
				close(front.answer)
			}
			if a := answered(t, start, 3*time.Minute, "the first start"); a.Outcome == "serving" {
				if opened {
					t.Fatal("the disk failed after the opening and the volume serves")
				}
				t.Logf("no sync of the making was number %d of its thread", n)
				return
			}
			if !opened {
				fail()
			}
			sent := !bytes.Equal(h.recordBytes(t), record)
			r, err := hold.Look(holdPlace, h.id.String())
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("the record shows that the opening was sent: %t; there is a hold: %t", sent, r != nil)
			if opened && r != nil {
				t.Logf("the fault that is written down: %s: %s", r.Operation, r.Error)
				for _, c := range copy.calls(tracer.text(t)[len(before):]) {
					t.Logf("after the opening: %+v", c)
				}
				for _, c := range copy.others(tracer.text(t)) {
					t.Logf("failed with an error that is not a disk's: %+v", c)
				}
				if why := copy.faultAfter(tracer.text(t), strings.Count(before, "\n"), r.Error); why != "" {
					t.Fatalf("NOT VALID: %s", why)
				}
			}
			h.requireHeld(t, sent || r != nil, "after the failed sync")
			h.requireGuard(t, true, "after the failed sync")
			heal()
			if r != nil {
				if sent {
					made++
				}
				h.reboot(t, nil)
				h.requireClosed(t, "held", "after the power cut")
				return
			}
			unmade++
			st, err := os.Stat(h.copyFile())
			t.Logf("what is left of the copy: %v, %v", st, err)
			h.reboot(t, nil)
			number, _ := h.wishOf(t)
			a := h.call(t, "start", h.first(number))
			t.Logf("after the power cut: %+v", a)
			if a.Outcome != "serving" {
				return
			}
			g := dialed(t, a)
			if got := g.read(t, 0, 8*4096); !bytes.Equal(got, make([]byte, 8*4096)) {
				t.Errorf("the new volume does not read as zeros: %.20q", got)
			}
			if err := errors.Join(g.tryWrite(6, fill("on-the-whole-one")), g.tryFlush()); err != nil {
				t.Fatal(err)
			}
			run := h.running(t, number+1)
			gone := watched(t, run)
			if err := syscall.Kill(run.pid, syscall.SIGKILL); err != nil {
				t.Fatal(err)
			}
			poll(t, 60*time.Second, "the killed process stays", gone)
			fail()
			heal()
			h.reboot(t, nil)
			poll(t, 2*time.Minute, "the volume does not serve after one more power cut", func() bool { return h.volume(t).State == "serving" })
			if got := dialed(t, hostAnswer{Address: h.volume(t).Address}).read(t, 6, 4096); !bytes.Equal(got, fill("on-the-whole-one")) {
				t.Errorf("the flushed write reads as %.20q after one more power cut", got)
			}
		})
	}
	if unmade == 0 || made == 0 {
		t.Errorf("the control: %d syncs failed before the opening and %d after it; want both", unmade, made)
	}
}

// hungSync is one sync in the disk: its thread, and its call with all arguments,
// the stack and the place in the program, as the kernel tells them.
type hungSync struct{ thread, call string }

// syncHangs: a thread of the process is in an fsync of the file, in the disk, and
// cannot be killed. Its files are asked of the thread: the first one may have ended.
func syncHangs(pid int, file string) (hungSync, bool) {
	threads, _ := filepath.Glob(fmt.Sprintf("/proc/%d/task/*", pid))
	for _, dir := range threads {
		state, _ := os.ReadFile(filepath.Join(dir, "status"))
		call, _ := os.ReadFile(filepath.Join(dir, "syscall"))
		var number, fd int
		if n, _ := fmt.Sscanf(string(call), "%d 0x%x", &number, &fd); n != 2 || number != unix.SYS_FSYNC || !strings.Contains(string(state), "\nState:\tD") {
			continue
		}
		if of, err := os.Readlink(filepath.Join(dir, "fd", strconv.Itoa(fd))); err == nil && of == file {
			return hungSync{filepath.Base(dir), strings.TrimSpace(string(call))}, true
		}
	}
	return hungSync{}, false
}

// onlyAtItsExit waits until the process has ended but for one thread, which this strace
// holds: the main thread is dead, the others are gone, and strace says of this one that
// it does not follow its end.
func (h *hosted) onlyAtItsExit(t *testing.T, pid int, tracer *daemon, thread string) {
	t.Helper()
	var left []string
	ended := func(context.Context) (bool, error) {
		left = nil
		all, held := true, false
		threads, _ := filepath.Glob(fmt.Sprintf("/proc/%d/task/*/status", pid))
		for _, f := range threads {
			b, err := os.ReadFile(f)
			if err != nil {
				continue // gone meanwhile
			}
			id, state, by := filepath.Base(filepath.Dir(f)), "", ""
			for _, m := range regexp.MustCompile(`(?m)^(State|TracerPid):\s+(\S+)`).FindAllStringSubmatch(string(b), -1) {
				if m[1] == "State" {
					state = m[2]
				} else {
					by = m[2]
				}
			}
			left = append(left, fmt.Sprintf("thread %s: state %s, tracer %s", id, state, by))
			switch {
			case id == thread && (state == "t" || state == "Z") && by == strconv.Itoa(tracer.proc.Pid):
				held = true
			case state != "Z":
				all = false
			}
		}
		return all && held && tracer.has("pid "+thread+" has delayed wait data set already"), nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	if err := waits.Poll(ctx, "the end of all but one thread", 100*time.Millisecond, ended); err != nil {
		t.Fatalf("NOT VALID: strace (%d) does not hold thread %s of process %d as the only one: %q (%v)", tracer.proc.Pid, thread, pid, left, err)
	}
	t.Logf("process %d has ended but for the thread that strace (%d) holds: %q", pid, tracer.proc.Pid, left)
}

// holdSync is the sync of the holds' place that strace holds back; a call that the end
// of its thread cut off has the result "?".
func holdSync(log string) (straceCall, bool) {
	for _, c := range straceCalls(log) {
		if c.name == "fsync" && strings.Contains(c.args, "<"+holdPlace) {
			return c, true
		}
	}
	return straceCall{}, false
}

// text is all that the child has written.
func (d *daemon) text(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile(d.log)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// An ordinary stop. Its 0 needs the close of the store; the close is held
// where it gives the volume's file back, before the guard goes.
func TestBlock13Host_TheCloseOfAStop(t *testing.T) {
	for _, c := range []struct {
		name, inject string
		guard        bool
		says         string
	}{
		{"it is over in time", "close:delay_enter=2s", false, ""},
		{"it is held over the limit", "close:delay_enter=15s", true, "not_clean"},
		{"to take the guard away hangs", "unlinkat:delay_enter=15s", true, "guard_remains"},
		{"the guard cannot be taken away", "unlinkat:error=EACCES", true, "guard_remains"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h, a, _, _ := hostedToFail(t)
			g := dialed(t, a)
			if err := errors.Join(g.tryWrite(6, fill("before-the-stop!")), g.tryFlush()); err != nil {
				t.Fatal(err)
			}
			g.close()
			run := h.running(t, 1)
			h.slowed(t, run.pid, []string{h.copyFile(), filepath.Join(guardPlace, h.id.String())}, c.inject)
			h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
			h.requireGuard(t, c.guard, "after the stop")
			h.requireHeld(t, false, "after the stop")
			last, ok := h.exitOf(t)
			if want := map[bool]int{false: 0, true: 75}[c.says == "not_clean"]; !ok || last.Code != want {
				t.Errorf("the record of the end is %+v, %t; want code %d", last, ok, want)
			}
			if text := h.said(t, run.unit); !strings.Contains(text, c.says) {
				t.Errorf("the last words are:\n%s\nwant %q", text, c.says)
			}
			r := h.call(t, "start", h.again(2))
			if c.guard && (r.Outcome == "serving" || r.Reason != "unclean_end") {
				t.Errorf("a start beside the guard: %+v; want a no as unclean_end", r)
			}
			if !c.guard {
				h.requireServes(t, r, 3)
			}
		})
	}
}

// A volume of the manager has the 1.1 record, and so no presence file: its sync
// is no place where a fault could be met.
func TestBlock13Host_ThereIsNoPresenceFile(t *testing.T) {
	h, a, _, _ := hostedToFail(t)
	g := dialed(t, a)
	if err := errors.Join(g.tryWrite(6, fill("some-data-of-it!")), g.tryFlush()); err != nil {
		t.Fatal(err)
	}
	g.close()
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
	files := h.w.files(t)
	if len(files) == 0 {
		t.Fatal("the control: the volume has no files")
	}
	for _, f := range files {
		if strings.Contains(f, "presence") {
			t.Errorf("the volume has %s", f)
		}
	}
}

// A full disk is no fault. Twenty volumes have used their whole log, so a
// write finds its place there; what goes from the log to the volume's data waits
// for room. Nobody is held and nobody restarts, and what was answered is there.
func TestBlock13Host_AFullDiskHoldsNobody(t *testing.T) {
	old := nvmeIODeadline
	nvmeIODeadline = 15 * time.Minute // of a whole connection
	t.Cleanup(func() { nvmeIODeadline = old })
	h := newHosted(t, newWished(t), true)
	all := []*hosted{h}
	for i := 2; i <= 20; i++ {
		all = append(all, h.beside(t, fmt.Sprintf("n%d", i)))
	}
	runs, guests := make([]aRun, len(all)), make([]*nvmeInitiator, len(all))
	for i, v := range all {
		a := v.call(t, "start", v.first(0))
		runs[i], guests[i] = v.requireServes(t, a, 1), dialed(t, a)
	}
	const step, logSize = 8, 64 << 20 // blocks of one write; the default log
	data := func(i, round int) []byte {
		return bytes.Repeat([]byte(fmt.Sprintf("v%03d-round-%05d", i, round)), step*4096/16)
	}
	// each writes n times over the first blocks of a part, and flushes
	write := func(part uint64, n int) error {
		done := make(chan error, len(all))
		for i, c := range guests {
			go func() {
				for r := range n {
					if err := c.tryWrite(part+uint64(r%128)*step, data(i, r)); err != nil {
						done <- fmt.Errorf("%s, write %d: %w", all[i].name, r, err)
						return
					}
				}
				done <- c.tryFlush()
			}()
		}
		var err error
		for range guests {
			err = errors.Join(err, <-done)
		}
		return err
	}
	if err := write(0, logSize/(step*4096)+256); err != nil {
		t.Fatalf("the writes that use the log: %v", err)
	}
	full := h.fill(t)
	if err := write(16384, 128); err != nil { // new places
		t.Errorf("writes and flushes on the full disk: %v", err)
	}
	met := func() (n int) {
		for _, r := range runs {
			if strings.Contains(h.said(t, r.unit), "no space left") {
				n++
			}
		}
		return n
	}
	poll(t, 2*time.Minute, "the control: no volume met the full disk", func() bool { return met() > 0 })
	t.Logf("%d of %d volumes met the full disk", met(), len(all))
	h.remove(t, full)
	for i, v := range all {
		v.requireSameRun(t, runs[i])
		v.requireHeld(t, false, v.name+" after the full disk")
		if err := errors.Join(guests[i].tryWrite(32768, data(i, 1)), guests[i].tryFlush()); err != nil {
			t.Errorf("%s does not go on when there is room: %v", v.name, err)
		}
		guests[i].close()
		v.requireStopped(t, v.call(t, "stop", v.seen(1)), 2, "")
		v.requireServes(t, v.call(t, "start", v.again(2)), 3)
		c := dialed(t, hostAnswer{Address: v.volume(t).Address})
		for r := range 128 {
			if got := c.read(t, 16384+uint64(r)*step, step*4096); !bytes.Equal(got, data(i, r)) {
				t.Fatalf("%s: write %d on the full disk was answered and flushed, and reads as %.20q", v.name, r, got)
			}
		}
		c.close()
		v.requireStopped(t, v.call(t, "stop", v.seen(3)), 4, "") // its memory for the others
	}
}
