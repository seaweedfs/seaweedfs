//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// overMapping puts a device mapping under the disk; hang lets everything that asks
// the device wait, also a read, and goOn ends that. A frozen file system would
// still be read, and so would what is in memory, so that is thrown away.
func (d *dataDisk) overMapping(t *testing.T) (hang, goOn func()) {
	t.Helper()
	name := fmt.Sprintf("swb-hangs-%d", os.Getpid())
	poll(t, 30*time.Second, "the disk cannot be unmounted", func() bool { return unix.Unmount(d.at, 0) == nil }) // the program reads it now and then
	loop := d.loop
	runTool(t, "dmsetup", "create", name, "--table", "0 "+runTool(t, "blockdev", "--getsz", loop)+" linear "+loop+" 0")
	d.loop = "/dev/mapper/" + name
	goOn = func() { runTool(t, "dmsetup", "resume", name) }
	t.Cleanup(func() {
		goOn()
		for d.mounted(t) {
			d.unmount(t)
		}
		runTool(t, "dmsetup", "remove", "--retry", name)
		d.loop = loop
	})
	d.mount(t)
	return func() {
		t.Helper()
		runTool(t, "sync", "-f", d.at)
		runTool(t, "dmsetup", "suspend", "--nolockfs", "--noflush", name)
		if err := os.WriteFile("/proc/sys/vm/drop_caches", []byte("3"), 0); err != nil {
			t.Fatal(err)
		}
	}, goOn
}

func (h *hosted) stateOfDisk(t *testing.T, disk string) string {
	t.Helper()
	l, err := h.list()
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range l.Disks {
		if d.ID == disk {
			return d.State
		}
	}
	return ""
}

// threads of the program, and those that wait in the kernel for a file system.
func (h *hosted) threads(t *testing.T) (all int, stuck []string) {
	t.Helper()
	dirs, err := filepath.Glob(fmt.Sprintf("/proc/%d/task/*", h.m.proc.Pid))
	if err != nil || len(dirs) == 0 {
		t.Fatalf("the program's threads: %v, %v", dirs, err)
	}
	for _, dir := range dirs {
		status, _ := os.ReadFile(dir + "/status")
		stack, _ := os.ReadFile(dir + "/stack")
		if strings.Contains(string(status), "\nState:\tD") && strings.Contains(string(stack), "xfs_") {
			stuck = append(stuck, filepath.Base(dir))
		}
	}
	return len(dirs), stuck
}

// 7j: the reads of one disk hang, from the program's start or later. The volume on
// the other disk is stopped and started, list answers, and a new volume, which
// needs an answer from every disk, is refused in time. However many calls come,
// one thread waits for the disk.
func TestBlock13Host_ADiskWhoseReadsHang(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	d := h.secondDisk(t, h.disk+"-b")
	hang, goOn := d.overMapping(t)
	bad := h.beside(t, "n2")
	w := *h.w
	w.d = d
	bad.w, bad.disk = &w, h.disk+"-b"
	at := h.call(t, "start", h.first(0))
	h.requireServes(t, at, 1)
	badAt := bad.call(t, "start", bad.first(0))
	run := bad.requireServes(t, badAt, 1)
	n := uint64(1)
	addresses := []string{at.Address, badAt.Address}
	var fresh []*hosted
	for i := range 5 {
		fresh = append(fresh, h.beside(t, fmt.Sprintf("new%d", i)))
	}

	during := func(t *testing.T) {
		poll(t, 30*time.Second, "list does not say that the disk is not known", func() bool { return h.stateOfDisk(t, bad.disk) == "not known" })
		_, reader := h.threads(t)
		if len(reader) != 1 {
			t.Fatalf("the threads %q wait for a file system; want one: the test shows nothing", reader)
		}
		began := time.Now()
		stopped := h.call(t, "stop", h.seen(n))
		stop := time.Since(began)
		h.requireStopped(t, stopped, n+1, at.Address)
		began = time.Now()
		now := h.call(t, "start", h.again(n+1))
		start := time.Since(began)
		h.requireServes(t, now, n+2)
		n += 2
		if stop > 5*time.Second || start > 5*time.Second || now.Address != at.Address {
			t.Errorf("on the good disk the stop took %s and the start %s, want 5 s at most; the volume serves at %s; want %s", stop, start, now.Address, at.Address)
		}
		threads := 0
		for round := range 10 {
			began := time.Now()
			var calls []chan hostAnswer
			for _, v := range fresh {
				calls = append(calls, v.later("start", v.first(0)))
			}
			for i, c := range calls {
				a := answered(t, c, time.Minute, "a first start while a disk hangs")
				if a.Outcome != "refused" || a.Reason != "disk_not_known" || !strings.Contains(a.Detail, bad.disk) || a.N != 0 {
					t.Errorf("a first start while a disk hangs: %+v; want refused, disk_not_known, with %s", a, bad.disk)
				}
				if _, err := os.Lstat(fresh[i].file()); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("the refused start wrote a wish (%v)", err)
				}
			}
			if took := time.Since(began); took > 15*time.Second {
				t.Errorf("the refusals took %s; want 15 s at most", took)
			}
			if all, _ := h.threads(t); round == 0 {
				threads = all
			} else if round == 9 && all > threads+4 { // the runtime may add one of its own; a call that hangs would add 45
				t.Errorf("the program has %d threads after 50 calls, had %d after 5", all, threads)
			}
		}
		if _, now := h.threads(t); !slices.Equal(now, reader) {
			t.Errorf("thread %q waited for the disk, now %q: want the same read all the time", reader, now)
		}
	}
	after := func(t *testing.T, i int) {
		goOn()
		poll(t, 2*time.Minute, "the disk goes on and its volume does not serve", func() bool {
			return h.stateOfDisk(t, bad.disk) == "here" && bad.volume(t).State == "serving"
		})
		bad.requireSameRun(t, run)
		a := fresh[i].call(t, "start", fresh[i].first(0))
		fresh[i].requireServes(t, a, 1)
		if slices.Contains(addresses, a.Address) {
			t.Errorf("the new volume serves at %s, which another one has: %q", a.Address, addresses)
		}
		addresses = append(addresses, a.Address)
		fresh = slices.Delete(fresh, i, i+1)
	}

	t.Run("under-a-program-that-runs", func(t *testing.T) {
		t.Cleanup(goOn) // also when this part fails: a program whose read hangs cannot be killed
		hang()
		during(t)
		after(t, 0)
	})
	fresh = append(fresh, h.beside(t, "new5"))
	t.Run("from-the-start-of-the-program", func(t *testing.T) {
		h.m.kill(t)
		t.Cleanup(goOn) // also when this part fails: a program whose read hangs cannot be killed
		hang()
		began := time.Now()
		h.start(t)
		if took := time.Since(began); took > 13*time.Second {
			t.Errorf("the door opened after %s; want 10 s at the latest", took)
		}
		for _, v := range append([]*hosted{bad}, fresh...) {
			v.sees(h)
		}
		during(t)
		after(t, 0)
	})
}

// 7i, by a program that has not seen the volume yet: the first disk hangs from the
// program's start, and the other one is mounted after it. The volume there is
// started by a call before the program's own look, and stopped.
func TestBlock13Host_ABadDiskDoesNotHoldUpAFirstLook(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	d := h.secondDisk(t, h.disk+"-b")
	other := h.beside(t, "n2")
	w := *h.w
	w.d = d
	other.w, other.disk = &w, h.disk+"-b"
	a := other.call(t, "start", other.first(0))
	other.requireServes(t, a, 1)
	other.requireStopped(t, other.call(t, "stop", other.seen(1)), 2, a.Address)
	h.m.kill(t)
	d.unmount(t)
	h.startInjected(t, "read", fmt.Sprintf("delay_enter=%d", (2*time.Minute).Microseconds()), h.w.d.mark())
	hangs := func(when string) {
		t.Helper()
		l, err := h.list()
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range l.Disks {
			if v.ID == h.disk && v.State == "not known" {
				return
			}
		}
		t.Fatalf("%s: %+v; want the first disk not known: the test shows nothing", when, l.Disks)
	}
	hangs("before the call")
	other.sees(h)
	d.mount(t)
	if l, err := h.list(); err != nil || slices.ContainsFunc(l.Volumes, func(v hostVolume) bool { return v.ID == other.id.String() }) {
		t.Fatalf("the program has seen the volume before the call (%v): the test shows nothing", err)
	}
	began := time.Now()
	a = answered(t, other.later("start", other.again(2)), time.Minute, "a start while another disk hangs")
	if took := time.Since(began); took > 5*time.Second {
		t.Errorf("the start took %s; want 5 s at most", took)
	}
	other.requireServes(t, a, 3)
	other.requireStopped(t, other.call(t, "stop", other.seen(3)), 4, a.Address)
	hangs("after the calls")
}

// 7j, the end: a volume that has a wish on two disks. Nobody can say which one
// counts, so nothing is told to a unit, not by a call and not by the program.
func TestBlock13Host_TwoWishesForOneVolume(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	d := h.secondDisk(t, h.disk+"-b")
	a := h.call(t, "start", h.first(0))
	run := h.requireServes(t, a, 1)
	second := filepath.Join(d.at, "wish", filepath.Base(h.file()))
	copied := func() {
		t.Helper()
		b, err := os.ReadFile(h.file())
		if err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(os.MkdirAll(filepath.Dir(second), 0o750), os.WriteFile(second, b, 0o640)); err != nil {
			t.Fatal(err)
		}
	}
	unknown := func() {
		t.Helper()
		poll(t, 30*time.Second, "list does not say that the volume has two wishes", func() bool {
			v := h.volume(t)
			return v.State == "not_known" && v.Reason == "wish_unknown" && v.N == 0
		})
		was, err := os.ReadFile(second)
		if err != nil {
			t.Fatal(err)
		}
		starts := h.starts(t)
		for name, args := range map[string]map[string]any{"stop": h.seen(1), "start": h.again(1)} {
			a := h.call(t, name, args)
			if a.Outcome != "refused" || a.Reason != "wish_unknown" || !strings.Contains(a.Detail, h.disk+",") || !strings.Contains(a.Detail, h.disk+"-b") {
				t.Errorf("%s of a volume with two wishes: %+v; want refused, wish_unknown, with both disks", name, a)
			}
		}
		looks := func() int { return strings.Count(h.calls(t), "systemctl show") }
		seen := looks()
		poll(t, time.Minute, "the program does not look again", func() bool { return looks() >= seen+5 }) // two disks, each twice at least
		if now := h.starts(t); now != starts {
			t.Errorf("a unit was told something: %s", h.calls(t))
		}
		h.requireWish(t, 1, "run")
		if now, err := os.ReadFile(second); err != nil || !bytes.Equal(now, was) {
			t.Errorf("the second wish changed from %q to %q (%v)", was, now, err)
		}
	}
	copied()
	unknown()
	h.requireSameRun(t, run)
	h.remove(t, second)
	poll(t, time.Minute, "one wish is left and the volume does not serve", func() bool { return h.volume(t).State == "serving" })
	h.requireSameRun(t, run)

	before := 0
	h.reboot(t, func() { copied(); before = h.starts(t) })
	unknown()
	if now := h.starts(t); now != before {
		t.Errorf("after the reboot a unit was told something: %s", h.calls(t))
	}
	h.requireNothing(t, a.Address, "after the reboot, with two wishes")
	h.remove(t, second)
	poll(t, 2*time.Minute, "one wish is left and the volume does not come back", func() bool { return h.volume(t).State == "serving" })
	h.requireWish(t, 1, "run")
}
