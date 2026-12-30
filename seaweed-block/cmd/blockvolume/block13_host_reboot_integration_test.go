//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// The program over a real reboot, and the disk that is a
// copy of another one. testdata/host-reboot.sh is the host: the store, the
// disk's mount and the program are units there that start at the boot. It runs
// them one after another, with a reboot by somebody else where it says so.

const rebootDisk = "/srv/swb-disk"

// rebooted is what the test keeps over the reboot.
type rebooted struct {
	Boot    string
	Volumes []rebootedVolume
}

type rebootedVolume struct {
	ID, Name, Address string
	Run               bool
	N                 uint64
	Wish              []byte // the file as it was before the reboot
	Inode             uint64
}

func rebootWish(id string) string { return filepath.Join(rebootDisk, "wish", id+".json") }

func rebootState(t *testing.T) string {
	t.Helper()
	dir := os.Getenv("SWBLOCK_HOST_REBOOT_DIR")
	if dir == "" {
		t.Skip("testdata/host-reboot.sh runs it: root, on a disposable host that it may reboot")
	}
	return filepath.Join(dir, "volumes.json")
}

func bootID(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(b))
}

func ofVolume(name string) []byte { return fill(fmt.Sprintf("data-of-%-8s", name)) }

func TestBlock13HostReboot_Before(t *testing.T) {
	state := rebootState(t)
	cli, filer := filepath.Join(os.Getenv("SWBLOCK_TEST_BINS"), "sw-block"), os.Getenv("SWBLOCK_HOST_REBOOT_FILER")
	h := &hosted{disk: "disk-reboot"}
	call := func(name string, args map[string]any, want string) hostAnswer {
		t.Helper()
		a, err := h.tryCall(name, args)
		if err != nil || a.Outcome != want {
			t.Fatalf("%s %v: %+v, %v; want %s", name, args, a, err, want)
		}
		return a
	}
	call("take-disk", map[string]any{"path": rebootDisk, "id": h.disk}, "taken")
	keep := rebooted{Boot: bootID(t)}
	for i := range 20 {
		v := rebootedVolume{Name: fmt.Sprintf("r%02d", i), Run: i%5 < 3, N: 1} // 12 of 20
		out, err := exec.Command(cli, "ops", "chunk", "named-create", "--chunk-filer", filer, "--chunk-path", "/reboot", "--name", v.Name, "--size-bytes", "268435456").Output()
		var created struct{ ID, Outcome string }
		if err == nil {
			err = json.Unmarshal(out, &created)
		}
		if err != nil || created.Outcome != "CREATED" {
			t.Fatalf("named-create of %s: %v: %s", v.Name, err, out)
		}
		v.ID = created.ID
		a := call("start", map[string]any{"volume": v.ID, "seen": 0, "disk": h.disk, "name": v.Name, "at": 1, "args": theirs}, "serving")
		v.Address = a.Address
		c := dialNVMe(t, a.Address, plannedHandoffNQN)
		c.write(t, 5, ofVolume(v.Name))
		c.flush(t)
		c.close()
		if !v.Run {
			v.N = call("stop", map[string]any{"volume": v.ID, "seen": 1}, "stopped").N
		}
		if v.Wish, err = os.ReadFile(rebootWish(v.ID)); err != nil {
			t.Fatal(err)
		}
		if !bytes.Contains(v.Wish, []byte(keep.Boot)) {
			t.Fatalf("the wish of %s does not name this boot: %s", v.Name, v.Wish)
		}
		v.Inode = inodeOf(t, rebootWish(v.ID))
		keep.Volumes = append(keep.Volumes, v)
	}
	b, err := json.Marshal(keep)
	if err == nil {
		err = os.WriteFile(state, b, 0o600)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func TestBlock13HostReboot_After(t *testing.T) {
	b, err := os.ReadFile(rebootState(t))
	var was rebooted
	if err == nil {
		err = json.Unmarshal(b, &was)
	}
	if err != nil {
		t.Fatal(err)
	}
	if bootID(t) == was.Boot {
		t.Fatal("this is the boot of before: nobody rebooted")
	}
	if j := runTool(t, "journalctl", "--no-pager", "-b", "-o", "cat", "_PID=1"); strings.Contains(j, "ordering cycle") {
		t.Error("systemd found an ordering cycle in this boot: the line for the late disk does not do what the manual says")
	}
	h := &hosted{}
	serves := func(v rebootedVolume) bool {
		c, err := dialNVMeErr(v.Address, plannedHandoffNQN)
		if err != nil {
			return false
		}
		c.close()
		return true
	}
	// The mount comes a minute late, so the program is seen before it can start
	// anything.
	late := false
	poll(t, 6*time.Minute, "the volumes that should run do not all serve", func() bool {
		if l, err := h.list(); err == nil && len(l.Disks) == 1 && l.Disks[0].State == "not here" {
			late = true
		}
		serving := 0
		for _, v := range was.Volumes {
			if serves(v) {
				serving++
			}
		}
		return serving >= 12
	})
	if !late {
		t.Error("the program was never seen without its disk: the late mount was not tested")
	}
	most := comingUp(t, was.Volumes)
	t.Logf("at most %d volumes were at once between the start of their unit and their listening (not the life of a start's place)", most)
	if most > 8 {
		t.Errorf("%d volumes were at once between the start of their unit and their listening; want 8 at most", most)
	}
	l, err := h.list()
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range was.Volumes {
		i := slices.IndexFunc(l.Volumes, func(o hostVolume) bool { return o.ID == v.ID })
		if i < 0 {
			t.Errorf("list does not show %s", v.Name)
			continue
		}
		// The wish names the boot of before, so it came from
		// the disk and nobody writes it again.
		if now, err := os.ReadFile(rebootWish(v.ID)); err != nil || !bytes.Equal(now, v.Wish) || inodeOf(t, rebootWish(v.ID)) != v.Inode {
			t.Errorf("%s: the wish was written again after the reboot: %s, was %s (%v)", v.Name, now, v.Wish, err)
		}
		got, want := l.Volumes[i], map[bool]string{true: "run", false: "stopped"}[v.Run]
		if got.N != v.N || got.Want != want || got.Address != v.Address {
			t.Errorf("%s: list shows %+v; want number %d, %s, at %s", v.Name, got, v.N, want, v.Address)
		}
		if up := serves(v); up != v.Run {
			t.Errorf("%s serves: %t; want %t", v.Name, up, v.Run)
			continue
		}
		if !v.Run {
			continue
		}
		c := dialNVMe(t, v.Address, plannedHandoffNQN)
		if got := c.read(t, 5, 4096); !bytes.Equal(got, ofVolume(v.Name)) {
			t.Errorf("%s: the acknowledged block does not read back after the reboot", v.Name)
		}
		c.close()
		// The shutdown ended each of them by itself, and nothing started one again
		// on the way down: a new start would have written a record of its own.
		last, ok := (&hosted{name: v.Name, w: &wished{d: &dataDisk{at: rebootDisk}}}).exitOf(t)
		if !ok || last.Code != 0 || last.Facts.BootID != was.Boot {
			t.Errorf("%s: its last exit is %+v; want 0 in the boot of before", v.Name, last)
		}
	}
}

// A volume that was saved before a real reboot. The program is stopped, then the
// volume's process, which leaves its note, and nobody starts it before the reboot
// clears the note's place: the save cannot be woken, and an attach is the one of a
// cold boot.
type rebootedSave struct {
	Boot, ID, Right string
	Exit            []byte // the record of the stop
}

func noteOf(id string) string { return filepath.Join(durable.HostVolumeLockDir, id+".note") }

func savedVolume(t *testing.T) string {
	return filepath.Join(filepath.Dir(rebootState(t)), "saved-volume.json")
}

func TestBlock13HostReboot_SaveBefore(t *testing.T) {
	keep := savedVolume(t)
	out, err := exec.Command(filepath.Join(os.Getenv("SWBLOCK_TEST_BINS"), "sw-block"), "ops", "chunk", "named-create", "--chunk-filer", os.Getenv("SWBLOCK_HOST_REBOOT_FILER"), "--chunk-path", "/reboot", "--name", "saved", "--size-bytes", "268435456").Output()
	var created struct{ ID, Outcome string }
	if err == nil {
		err = json.Unmarshal(out, &created)
	}
	if err != nil || created.Outcome != "CREATED" {
		t.Fatalf("named-create: %v: %s", err, out)
	}
	id, err := layout.ParseVolumeID(created.ID)
	if err != nil {
		t.Fatal(err)
	}
	h := &hosted{id: id, name: "saved", disk: "disk-reboot", m: &daemon{}, w: &wished{d: &dataDisk{at: rebootDisk}}}
	h.upWithRights(t)
	h.shows(t, 30*time.Second, "none", "closed")
	a := h.attached(t, "attach", h.attachCall(1, "none"))
	c := a.mustDial(t)
	c.write(t, 5, ofVolume(h.name))
	c.flush(t)
	h.saved(t, 1, a.Right)
	c.close()
	h.shows(t, 30*time.Second, a.Right, "saved")

	unit := unitName(created.ID, 1)
	runTool(t, "systemctl", "stop", "sw-block-host.service") // it would start the volume again
	runTool(t, "systemctl", "stop", unit)
	if last, ok := h.exitOf(t); !ok || last.Code != 0 || last.Facts.BootID != bootID(t) {
		t.Fatalf("the stop: %+v; want exit 0 in this boot", last)
	}
	exit, err := os.ReadFile(h.exitFile())
	if err != nil {
		t.Fatal(err)
	}
	var note struct {
		Volume, Copy, Door string
		Number             uint64
	}
	text, err := os.ReadFile(noteOf(created.ID))
	if err == nil {
		err = json.NewDecoder(bytes.NewReader(text)).Decode(&note) // its sum is behind it
	}
	if err != nil || note.Volume != created.ID || note.Door != "saved" || fmt.Sprintf("%s.%d", note.Copy, note.Number) != a.Right {
		t.Fatalf("the note of the stopped process: %+v, %v; want the save of right %s", note, err, a.Right)
	}
	if r, runs := runOfUnit(t, unit); runs {
		t.Fatalf("the volume runs again: %+v", r)
	}
	b, err := json.Marshal(rebootedSave{Boot: bootID(t), ID: created.ID, Right: a.Right, Exit: exit})
	if err == nil {
		err = os.WriteFile(keep, b, 0o600)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func TestBlock13HostReboot_SaveAfter(t *testing.T) {
	b, err := os.ReadFile(savedVolume(t))
	var was rebootedSave
	if err == nil {
		err = json.Unmarshal(b, &was)
	}
	if err != nil {
		t.Fatal(err)
	}
	if bootID(t) == was.Boot {
		t.Fatal("this is the boot of before: nobody rebooted")
	}
	id, err := layout.ParseVolumeID(was.ID)
	if err != nil {
		t.Fatal(err)
	}
	h := &hosted{id: id, name: "saved", disk: "disk-reboot", m: &daemon{}, w: &wished{d: &dataDisk{at: rebootDisk}}}
	poll(t, 3*time.Minute, "the program does not answer after the reboot", func() bool { // the test can be earlier than its door
		_, err := h.list()
		return err == nil
	})
	h.shows(t, 3*time.Minute, was.Right, "ended")
	// No process ran and ended since the stop that left the note, so it was the reboot
	// that took it away.
	if exit, err := os.ReadFile(h.exitFile()); err != nil || !bytes.Equal(exit, was.Exit) {
		t.Errorf("the last exit is %s (%v); want the one before the reboot, %s", exit, err, was.Exit)
	}
	if j := runTool(t, "journalctl", "--no-pager", "-b", "-o", "cat", "-u", unitName(was.ID, 1)); !strings.Contains(j, "restart: no note, the right has ended: ") || !strings.Contains(j, "no such file or directory") {
		t.Errorf("the start of this boot does not say that there was no note:\n%s", j)
	}
	if _, err := os.Lstat(noteOf(was.ID)); !os.IsNotExist(err) {
		t.Errorf("a note is there after the reboot (%v)", err)
	}
	requireNo(t, "a wake after a reboot", h.call(t, "wake", h.wakeCall(1, was.Right)), "not_done", "not_saved")
	c := h.attached(t, "attach", h.attachCall(1, was.Right)).mustDial(t)
	defer c.close()
	if !bytes.Equal(c.read(t, 5, 4096), ofVolume(h.name)) {
		t.Error("the flushed block does not read back after the reboot")
	}
}

// comingUp is how many of the volumes that should run were on their way up at
// once in this boot: from the moment that systemd starts a run of the unit until
// that same run listens, by the clock of this boot. A run that never listened
// counts from its first line in the journal to its last one. The program holds a
// place for longer than that, so this cannot show that it gives out no ninth
// one: TestBlock13Host_EightStartsAtOnce does, with starts that are held.
func comingUp(t *testing.T, all []rebootedVolume) (most int) {
	t.Helper()
	runTool(t, "journalctl", "--sync")
	type span struct{ from, to int64 }
	var spans []span
	for _, v := range all {
		if !v.Run {
			continue
		}
		unit := unitName(v.ID, v.N)
		runs, listens := map[string]span{}, map[string]bool{}
		for _, l := range strings.Split(runTool(t, "journalctl", "--no-pager", "-b", "-o", "json", "-u", unit), "\n") {
			var line struct {
				At      string `json:"__MONOTONIC_TIMESTAMP"`
				Run     string `json:"_SYSTEMD_INVOCATION_ID"`
				Message any    `json:"MESSAGE"`
			}
			if err := json.Unmarshal([]byte(l), &line); err != nil {
				t.Fatalf("a line of the journal of %s: %v: %s", unit, err, l)
			}
			if line.Run == "" { // systemd's own
				continue
			}
			at, err := strconv.ParseInt(line.At, 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			s, seen := runs[line.Run]
			if !seen {
				s.from = at
			}
			if !listens[line.Run] {
				s.to = at
			}
			runs[line.Run] = s
			if m, _ := line.Message.(string); strings.Contains(m, `"phase":"nvme-listening"`) {
				listens[line.Run] = true
			}
		}
		now, _ := runOfUnit(t, unit)
		from, err := strconv.ParseInt(runTool(t, "systemctl", "show", "--value", "-p", "InactiveExitTimestampMonotonic", unit), 10, 64)
		s, seen := runs[now.invocation]
		if err != nil || !seen || !listens[now.invocation] || from <= 0 || from > s.from {
			t.Fatalf("%s: how its run %+v came up is not known: started at %d (%v), the journal says %+v, listens: %t", v.Name, now, from, err, s, listens[now.invocation])
		}
		s.from = from
		runs[now.invocation] = s
		for _, s := range runs {
			spans = append(spans, s)
		}
	}
	for _, s := range spans { // the most is reached when one of them begins
		n := 0
		for _, o := range spans {
			if o.from <= s.from && s.from < o.to {
				n++
			}
		}
		most = max(most, n)
	}
	return most
}

// The guards' place under the shipped unit, in one boot: one volume did not close
// its store, and the place goes while the program is down. Nothing is started and
// nobody makes the place. When the same place is back, the guard in it still holds
// that volume, and the other one starts.
func TestBlock13HostReboot_Guard(t *testing.T) {
	b, err := os.ReadFile(rebootState(t))
	var was rebooted
	if err == nil {
		err = json.Unmarshal(b, &was)
	}
	if err != nil {
		t.Fatal(err)
	}
	h := &hosted{}
	of := func(v rebootedVolume) (o hostVolume) {
		if l, err := h.list(); err == nil {
			if i := slices.IndexFunc(l.Volumes, func(o hostVolume) bool { return o.ID == v.ID }); i >= 0 {
				o = l.Volumes[i]
			}
		}
		return o
	}
	i := slices.IndexFunc(was.Volumes, func(v rebootedVolume) bool { return v.Run })
	unclean := was.Volumes[i]
	still := was.Volumes[i+1+slices.IndexFunc(was.Volumes[i+1:], func(v rebootedVolume) bool { return v.Run })]
	idle := was.Volumes[slices.IndexFunc(was.Volumes, func(v rebootedVolume) bool { return !v.Run })]
	nothing := func(v rebootedVolume, n uint64, when string) {
		t.Helper()
		if r, runs := runOfUnit(t, unitName(v.ID, n)); runs {
			t.Errorf("%s: %+v runs", when, r)
		}
		if c, err := dialNVMeErr(v.Address, plannedHandoffNQN); err == nil {
			c.close()
			t.Errorf("%s: %s serves", when, v.Name)
		}
	}
	run, runs := runOfUnit(t, unitName(unclean.ID, unclean.N))
	stays, stayRuns := runOfUnit(t, unitName(still.ID, still.N))
	if !runs || !stayRuns {
		t.Fatal("two volumes that should run do not: host-reboot.sh after comes first")
	}
	if err := syscall.Kill(run.pid, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	poll(t, time.Minute, "list never says unclean_end", func() bool { return of(unclean).Reason == "unclean_end" })

	runTool(t, "systemctl", "stop", "sw-block-host.service")
	away := guardPlace + "-away"
	if err := os.Rename(guardPlace, away); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := os.Lstat(away); err == nil {
			_ = os.Rename(away, guardPlace)
		}
	})
	runTool(t, "systemctl", "start", "sw-block-host.service")
	poll(t, 90*time.Second, "list never says guard_unknown", func() bool { return of(unclean).Reason == "guard_unknown" })
	a, err := h.tryCall("start", h.againOf(idle))
	if err != nil || a.Outcome != "at_work" || a.Reason != "guard_unknown" || a.N != idle.N+1 {
		t.Errorf("a start without the guards' place: %+v, %v; want at_work, guard_unknown, number %d", a, err, idle.N+1)
	}
	nothing(unclean, unclean.N, "without the guards' place")
	nothing(idle, idle.N+1, "without the guards' place")
	if _, err := os.Lstat(guardPlace); !os.IsNotExist(err) {
		t.Errorf("somebody made the guards' place (%v)", err)
	}

	if err := os.Rename(away, guardPlace); err != nil {
		t.Fatal(err)
	}
	poll(t, 2*time.Minute, "the place is back and the volume without a guard does not start", func() bool { return of(idle).State == "serving" })
	poll(t, time.Minute, "the place is back and list does not say unclean_end", func() bool { return of(unclean).Reason == "unclean_end" })
	a, err = h.tryCall("start", h.againOf(unclean))
	if err != nil || a.Outcome == "serving" || a.Reason != "unclean_end" {
		t.Errorf("a start of the volume that did not close its store: %+v, %v; want a no, unclean_end", a, err)
	}
	// The tmpfiles entry once more, as an operator may do it: it empties nothing.
	runTool(t, "systemd-tmpfiles", "--create", "sw-block.conf")
	if _, err := os.Lstat(filepath.Join(guardPlace, unclean.ID)); err != nil {
		t.Errorf("the guard is gone after systemd-tmpfiles --create: %v", err)
	}
	nothing(unclean, unclean.N, "with its guard")
	nothing(unclean, unclean.N+1, "with its guard")
	if now, _ := runOfUnit(t, stays.unit); now != stays {
		t.Errorf("the run of a volume that had nothing to do with it is another one now: %+v, was %+v", now, stays)
	}
}

// A boot that did not make the guards' place: the shipped unit's program is there
// and list answers, and no volume runs. The place comes late, before any volume ran
// in this boot, and they all start.
func TestBlock13HostReboot_Without(t *testing.T) {
	_ = rebootState(t)
	if _, err := os.Lstat(guardPlace); !os.IsNotExist(err) {
		t.Fatalf("this boot made the guards' place (%v): the test shows nothing", err)
	}
	h := &hosted{}
	wanted := func() (all []hostVolume) {
		if l, err := h.list(); err == nil {
			all = slices.DeleteFunc(l.Volumes, func(v hostVolume) bool { return v.Want != "run" })
		}
		return all
	}
	is := func(state, reason string) func() bool {
		return func() bool {
			all := wanted()
			return len(all) >= 12 && !slices.ContainsFunc(all, func(v hostVolume) bool { return v.Reason != reason || state != "" && v.State != state })
		}
	}
	poll(t, 3*time.Minute, "list does not say guard_unknown for every volume that should run", is("", "guard_unknown"))
	if s := runTool(t, "systemctl", "is-active", "sw-block-host.service"); s != "active" {
		t.Errorf("the program's unit is %s", s)
	}
	for _, v := range wanted() {
		if r, runs := runOfUnit(t, v.Unit); runs {
			t.Errorf("%+v runs without the guards' place", r)
		}
	}
	if _, err := os.Lstat(guardPlace); !os.IsNotExist(err) {
		t.Errorf("somebody made the guards' place (%v)", err)
	}
	runTool(t, "systemd-tmpfiles", "--create", filepath.Join(os.Getenv("SWBLOCK_HOST_REBOOT_DIR"), "sw-block.conf"))
	poll(t, 3*time.Minute, "the place came late and the volumes do not all start", is("serving", ""))
}

// Over a real reboot: the sync of the permits'
// directory fails while a second disk is taken. It is not used in this boot, by
// this program and the next one, whatever later syncs say.
const (
	otherDisk = "/srv/swb-other"
	thirdDisk = "/srv/swb-third"
)

func unsafeVolume(t *testing.T) string {
	return filepath.Join(filepath.Dir(rebootState(t)), "unsafe-volume")
}

func firstOnOther(id string) map[string]any {
	return map[string]any{"volume": id, "seen": 0, "disk": "disk-other", "name": "unsafe", "at": 1, "args": theirs}
}

func TestBlock13HostReboot_Unsafe(t *testing.T) {
	keep := unsafeVolume(t)
	out, err := exec.Command(filepath.Join(os.Getenv("SWBLOCK_TEST_BINS"), "sw-block"), "ops", "chunk", "named-create", "--chunk-filer", os.Getenv("SWBLOCK_HOST_REBOOT_FILER"), "--chunk-path", "/reboot", "--name", "unsafe", "--size-bytes", "268435456").Output()
	var created struct{ ID, Outcome string }
	if err == nil {
		err = json.Unmarshal(out, &created)
	}
	if err != nil || created.Outcome != "CREATED" {
		t.Fatalf("named-create: %v: %s", err, out)
	}
	if err := os.WriteFile(keep, []byte(created.ID), 0o600); err != nil {
		t.Fatal(err)
	}
	h := &hosted{disk: "disk-other"}
	take := map[string]any{"path": otherDisk, "id": h.disk}
	pid, err := strconv.Atoi(runTool(t, "systemctl", "show", "--value", "-p", "MainPID", "sw-block-host.service"))
	if err != nil || pid <= 0 {
		t.Fatalf("the program's process: %d, %v", pid, err)
	}
	strace := exec.Command("strace", "-f", "-p", strconv.Itoa(pid), "-e", "trace="+syncs, "-e", "inject="+syncs+":error=EIO", "-P", permitPlace)
	if err := strace.Start(); err != nil {
		t.Fatal(err)
	}
	ended := false
	end := func() {
		if !ended {
			ended = true
			_ = strace.Process.Kill()
			_ = strace.Wait()
		}
	}
	t.Cleanup(end)
	poll(t, 30*time.Second, "strace does not follow the program", func() bool { return followed(pid) })
	if a, err := h.tryCall("take-disk", take); err != nil || a.Outcome != "not_known" || a.Reason != "taking_not_safe" {
		t.Fatalf("a taking whose sync fails: %+v, %v; want not_known, taking_not_safe", a, err)
	}
	end()
	// The shipped entry and units: a volume's process cannot take the note away.
	if of, err := os.Readlink(takingNote); err != nil || of != h.disk {
		t.Fatalf("the note names %q (%v); want %s", of, err, h.disk)
	}
	asUser := func(args ...string) error {
		return exec.Command("setpriv", append([]string{"--reuid", "daemon", "--regid", "daemon", "--clear-groups"}, args...)...).Run()
	}
	own := filepath.Join(guardPlace, "of-the-test") // what the user can do in the guards' place
	if err := errors.Join(asUser("ln", "-s", "x", own), asUser("rm", own)); err != nil {
		t.Fatalf("the volumes' user cannot write the guards' place (%v): the test shows nothing", err)
	}
	for _, args := range [][]string{
		{"rm", "-f", takingNote}, {"ln", "-sfn", "another", takingNote},
		{"mv", takingNote, own}, {"mv", notePlace, notePlace + "-away"},
	} {
		if asUser(args...) == nil {
			t.Errorf("the volumes' user can do %v", args)
		}
	}
	if of, err := os.Readlink(takingNote); err != nil || of != h.disk {
		t.Errorf("the note is changed: %q, %v", of, err)
	}
	paths := runTool(t, "systemctl", "show", "--value", "-p", "ReadWritePaths", "sw-block-vol-*")
	if !strings.Contains(paths, guardPlace) || strings.Contains(paths, notePlace) || slices.Contains(strings.Fields(paths), filepath.Dir(notePlace)) {
		t.Errorf("the volumes' units may write %q; want the guards and not the notes", paths)
	}
	unused := func(when string) {
		t.Helper()
		began := time.Now()
		poll(t, 30*time.Second, "", func() bool { return time.Since(began) > 6*time.Second }) // three looks of the program
		if s := h.diskState(t); s != "not known" {
			t.Errorf("%s: list shows the disk as %q; want not known", when, s)
		}
		if a, err := h.tryCall("start", firstOnOther(created.ID)); err != nil || a.Outcome != "refused" || a.Reason != "disk_not_known" {
			t.Errorf("%s: a first start: %+v, %v; want refused, disk_not_known", when, a, err)
		}
		if a, err := h.tryCall("take-disk", take); err != nil || a.Outcome != "refused" || a.Reason != "disk_not_known" {
			t.Errorf("%s: the same taking again: %+v, %v; want refused, disk_not_known", when, a, err)
		}
		if a, err := h.tryCall("take-disk", map[string]any{"path": thirdDisk, "id": "disk-third"}); err != nil || a.Outcome != "refused" || a.Reason != "taking_not_safe" {
			t.Errorf("%s: the taking of a third disk: %+v, %v; want refused, taking_not_safe", when, a, err)
		}
	}
	unused("while later syncs succeed")
	runTool(t, "systemctl", "restart", "sw-block-host.service")
	poll(t, time.Minute, "the program's door never opened", func() bool { _, err := h.list(); return err == nil })
	unused("for the next program")
}

// What the disk of the permits kept counts after the reboot.
func TestBlock13HostReboot_UnsafeAfter(t *testing.T) {
	id, err := os.ReadFile(unsafeVolume(t))
	if err != nil {
		t.Fatal(err)
	}
	h := &hosted{disk: "disk-other"}
	if a, err := h.tryCall("take-disk", map[string]any{"path": thirdDisk, "id": "disk-third"}); err != nil || a.Outcome != "taken" {
		t.Errorf("the taking of a third disk after the reboot: %+v, %v; want taken", a, err)
	}
	if _, err := os.Lstat(h.permit()); os.IsNotExist(err) {
		t.Log("the permit is gone")
		if a, err := h.tryCall("take-disk", map[string]any{"path": otherDisk, "id": h.disk}); err != nil || a.Outcome != "refused" || a.Reason != "mark_without_permit" {
			t.Errorf("a disk whose permit went with the reboot: %+v, %v; want refused, mark_without_permit", a, err)
		}
		return
	}
	poll(t, time.Minute, "the permit is there after the reboot and the disk is not used", func() bool { return h.diskState(t) == "here" })
	if a, err := h.tryCall("start", firstOnOther(string(id))); err != nil || a.Outcome != "serving" || a.N != 1 {
		t.Errorf("a first start after the reboot: %+v, %v; want serving, number 1", a, err)
	}
}

func (h *hosted) againOf(v rebootedVolume) map[string]any {
	return map[string]any{"volume": v.ID, "seen": v.N, "again": true}
}

// A copy of the disk, bit for bit, on another disk
// with another serial, in the same place. SWBLOCK_SERIAL_DISKS names two empty
// disks of the same size that tell different serials.
func TestBlock13Host_ACopyOfTheDiskIsNotTheDisk(t *testing.T) {
	disks := strings.Split(os.Getenv("SWBLOCK_SERIAL_DISKS"), ",")
	if len(disks) != 2 {
		t.Skip("SWBLOCK_SERIAL_DISKS names no two disks")
	}
	w := newWished(t)
	w.d.unmount(t)
	old := w.d.loop
	t.Cleanup(func() { w.d.loop = old })
	t.Cleanup(func() {
		for w.d.mounted(t) {
			w.d.unmount(t)
		}
	})
	w.d.loop = disks[0]
	runTool(t, "mkfs.xfs", "-q", "-f", w.d.loop)
	w.d.mount(t)
	for _, p := range []string{w.d.root(), filepath.Dir(w.file())} { // what newHosted finds and takes away
		if err := os.Mkdir(p, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	w.d.write(t, w.d.mark(), map[string]any{})
	h := newHosted(t, w, false)
	if a := h.call(t, "take-disk", map[string]any{"path": w.d.at, "id": h.disk}); a.Outcome != "taken" {
		t.Fatalf("take-disk of a disk that tells its serial: %+v", a)
	}
	serial := runTool(t, "lsblk", "-dno", "SERIAL", disks[0])
	for _, f := range []string{w.d.mark(), h.permit()} {
		if got := h.field(t, f, "serial"); serial == "" || got != serial {
			t.Errorf("%s has the serial %v; the disk tells %q", f, got, serial)
		}
	}
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
	b := h.call(t, "start", h.again(2))
	h.requireServes(t, b, 3)
	h.reboot(t, func() {
		w.d.unmount(t)
		runTool(t, "dd", "if="+disks[0], "of="+disks[1], "bs=4M", "conv=fsync", "status=none")
		w.d.loop = disks[1]
		w.d.mount(t)
	})
	poll(t, time.Minute, "list never says that the disk has another serial", func() bool {
		l, err := h.list()
		if err != nil {
			t.Fatal(err)
		}
		return len(l.Disks) == 1 && l.Disks[0].State == "serial differs"
	})
	h.requireNothing(t, a.Address, "on a copy of the disk")
	if got := h.call(t, "start", h.again(3)); got.Outcome != "refused" || got.Reason != "serial_differs" {
		t.Errorf("a start on a copy of the disk: %+v; want refused as serial_differs", got)
	}
	h.reboot(t, func() {
		w.d.unmount(t)
		w.d.loop = disks[0]
		w.d.mount(t)
	})
	poll(t, 2*time.Minute, "the disk itself is back and the volume does not serve", func() bool { return h.volume(t).State == "serving" })
}
