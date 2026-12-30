//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// WHAT BECOMES OF THE WISH. The copy of a volume is removed; its wish stays and says
// "gone", with the next number and no ports. It says where the volume lies on this
// server and which number is next, so nothing of before the removal fits it. It goes
// when the volume is deleted, by a call of the platform:
//
//	POST /drop-copy {volume}   "removed", "not_known", or "refused" and nothing is changed
//
// The removal is one job: the new name, a sync, the files, a sync, the wish, the empty
// directory, a sync. Until it is over the volume is at work and its room is taken.

// endOfWish is the call that ends the wish of a deleted volume.
func (h *hosted) endOfWish() map[string]any { return map[string]any{"volume": h.id.String()} }

func (h *hosted) wishDirectory() string { return filepath.Dir(h.file()) }

// portAt is an address with its port. A holder's name has a colon too, and after it
// a digit or a letter, by chance.
var portAt = regexp.MustCompile(`\d+\.\d+:\d+\b`)

// requireGone waits until the job is over: no copy, no name of a removal, and the wish.
func (h *hosted) requireGone(t *testing.T, n uint64, when string) {
	t.Helper()
	poll(t, 60*time.Second, fmt.Sprintf("the wish does not become number %d, gone, %s", n, when), func() bool {
		number, want := h.wishOf(t)
		return number == n && want == "gone"
	})
	h.requireRemoved(t, when)
	poll(t, 30*time.Second, "list does not show the volume as gone "+when, func() bool { v := h.volume(t); return v.State == "gone" && v.N == n })
	if v := h.volume(t); v.Want != "gone" || v.Address != "" || v.Disk != h.disk {
		t.Errorf("list %s: %+v; want gone, on disk %s, without an address", when, v, h.disk)
	}
	var w struct{ Args []string }
	b, err := os.ReadFile(h.file())
	if err == nil {
		err = json.Unmarshal(b, &w)
	}
	if err != nil || portAt.MatchString(strings.Join(w.Args, " ")) {
		t.Errorf("the wish %s: %v: %s; want no port in it", when, err, b)
	}
}

// requireNotBoth: a wish that says gone has no copy beside it.
func (h *hosted) requireNotBoth(t *testing.T, when string) {
	t.Helper()
	_, want := h.wishOf(t)
	if _, err := os.Lstat(h.copyDir()); want == "gone" && !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("%s the wish says gone and the copy is there: %v", when, err)
	}
}

// requireAtWork: neither this volume, for this reason, nor a new one starts, and no
// other wish is written.
func (h *hosted) requireAtWork(t *testing.T, reason, when string) {
	t.Helper()
	n, want := h.wishOf(t)
	if a := h.call(t, "start", h.atRecord(t)); a.Reason != reason {
		t.Errorf("a start of the volume %s: %+v; want %s", when, a, reason)
	}
	h.requireWish(t, n, want)
	h.requireNoNewVolume(t)
}

// requireAnswerBeside: a start is refused as at_work while strace withholds the syncs of
// this place, so many of them. That answer, or that there is none, counts only when those
// very calls, all of them, were withheld in the living program from before the start until
// after it.
func (h *hosted) requireAnswerBeside(t *testing.T, tracer *daemon, at string, count int) {
	t.Helper()
	pid := h.m.proc.Pid
	withheld := func() string { // the threads, and their calls with all arguments, the stack and the place in the program
		var all []string
		for _, thread := range h.allInSyncOf(t, at) {
			dir := fmt.Sprintf("/proc/%d/task/%d/", pid, thread)
			call, err := os.ReadFile(dir + "syscall")
			status, err2 := os.ReadFile(dir + "status")
			if err != nil || err2 != nil || !strings.Contains(string(status), fmt.Sprintf("\nTracerPid:\t%d\n", tracer.proc.Pid)) {
				return ""
			}
			all = append(all, fmt.Sprintf("thread %d: %s", thread, strings.TrimSpace(string(call))))
		}
		if len(all) != count {
			return ""
		}
		return strings.Join(all, "; ")
	}
	var before string
	poll(t, 60*time.Second, fmt.Sprintf("NOT VALID: not %d syncs of %s are withheld", count, at), func() bool { before = withheld(); return before != "" })
	n, want := h.wishOf(t)
	began := time.Now()
	a, err := h.tryCall("start", h.atRecord(t))
	after, took := withheld(), time.Since(began).Round(time.Second)
	select {
	case <-h.m.done:
		t.Fatalf("NOT VALID: the program ended during the start: %v; %v", h.m.err, err)
	default:
	}
	if after != before || err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("NOT VALID: the start: %+v, %v; withheld before it: %q, after it: %q", a, err, before, after)
	}
	if err == nil {
		if a.Outcome != "refused" || a.Reason != "at_work" || a.code != 409 {
			t.Errorf("the first start beside the withheld sync: %+v; want refused as at_work", a)
		}
		h.requireWish(t, n, want)
		return
	}
	t.Fatalf("NO ANSWER BESIDE A WITHHELD SYNC: a start waited %s; the program, pid %d, lives, and its sync of %s was withheld all that time: %s", took, pid, at, before)
}

// slept has a volume that served and was detached, with its program ended and its stop
// written down: the next program begins the removal, and writes no other wish.
func slept(t *testing.T) (h *hosted, fail, heal func()) {
	t.Helper()
	h, fail, heal = onADiskToFail(t)
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	h.servedOnce(t, a, 6, fill("before-the-sleep"))
	h.detached(t, 1)
	h.m.kill(t)
	h.changed(t, h.file(), "want", "stopped")
	h.changed(t, h.file(), "n", 2)
	h.changed(t, h.file(), "boot", anotherBoot) // else the next program first writes it again to have it safe
	return h, fail, heal
}

// requireWakes starts the volume at its record, with the number after the last one,
// and reads what it had.
func (h *hosted) requireWakes(t *testing.T, n uint64, when string) hostAnswer {
	t.Helper()
	a := h.call(t, "start", h.atRecord(t))
	if a.Outcome != "serving" || a.N != n {
		t.Fatalf("the volume wakes %s: %+v; want serving, number %d; the program's log ends:\n%s", when, a, n, h.m.tail(20))
	}
	g := dialed(t, a)
	defer g.close()
	if got := g.read(t, 6, 4096); !bytes.Equal(got, fill("before-the-sleep")) {
		t.Errorf("%s the block reads as %.20q", when, got)
	}
	return a
}

// deleted deletes the volume in the store.
func (h *hosted) deleted(t *testing.T) {
	t.Helper()
	p := h.w.p
	at := fmt.Sprintf("%s,%d", h.id, h.record(t).Gen)
	if out, errOut, code := p.h.run(t, "ops", "chunk", "named-delete", "--chunk-filer", p.env.cluster.filerGRPC, "--chunk-path", p.env.chunkPath, "--name", h.name, "--at", at); code != 0 || !strings.Contains(out, "DELETED") {
		t.Fatalf("the delete: exit %d: %s %s", code, out, errOut)
	}
}

// The program is killed at a step of the job, and the power is cut there. The next
// program ends the job, and the volume wakes.
func TestBlock13Host_AJobThatIsCutOff(t *testing.T) {
	for _, c := range []struct {
		name, calls, killed string
		at                  func(h *hosted) string
	}{
		{"at the new name", "renameat2", `renameat2\(`, func(h *hosted) string { return h.w.d.root() }},
		{"at the sync of the empty directory", syncs, `f(data)?sync\(`, func(h *hosted) string { return h.removal(t) }},
		{"at the sync of the wish", syncs, `f(data)?sync\(`, func(h *hosted) string { return filepath.Join(h.wishDirectory(), "."+h.id.String()+".new") }},
		{"at the name of the wish", "rename,renameat,renameat2", `rename\w*\(`, func(h *hosted) string { return h.wishDirectory() }},
	} {
		t.Run(c.name, func(t *testing.T) {
			h, fail, heal := slept(t)
			at := c.at(h)
			var tracer *daemon
			h.beginUnder(t, func() { tracer = h.inject(t, c.calls, "signal=KILL:when=1", at) })
			h.killedIn(t, tracer, c.killed+`.*`+regexp.QuoteMeta(at))
			if _, err := os.Lstat(h.copyDir()); c.calls != "renameat2" && !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("the control: the program was killed before the copy had its new name: %v", err)
			}
			h.requireNotBoth(t, "after the kill")
			fail()
			heal()
			h.requireNotBoth(t, "after the power cut")
			h.start(t)
			h.requireGone(t, 3, "after the program's next start")
			h.requireWakes(t, 4, "after the cut job")
		})
	}
}

// removal is the name that the copy gets.
func (h *hosted) removal(t *testing.T) string {
	t.Helper()
	return filepath.Join(h.w.d.root(), fmt.Sprintf(".removed-%s-%s", h.id, h.record(t).ClaimID))
}

// A sync of the job fails or hangs. Nothing starts and nothing new comes; the same
// program goes on when the disk does, or the next one.
func TestBlock13Host_AJobWhoseSyncIsNotGood(t *testing.T) {
	places := []struct {
		name string
		at   func(h *hosted) string
		seen bool // the wish has its name, and nobody knows if that is safe
		hang int  // so many syncs of it are withheld when the disk hangs
	}{
		{"of the place of the copies", func(h *hosted) string { return h.w.d.root() }, false, 2}, // the removal's, and the one of the disk's worker after each start
		{"of the empty directory", func(h *hosted) string { return h.removal(t) }, false, 1},
		{"of the wish", func(h *hosted) string { return filepath.Join(h.wishDirectory(), "."+h.id.String()+".new") }, false, 1},
		{"of the name of the wish", func(h *hosted) string { return h.wishDirectory() }, true, 1},
	}
	for _, c := range places {
		for _, hangs := range []bool{false, true} {
			t.Run(fmt.Sprintf("the sync %s hangs: %t", c.name, hangs), func(t *testing.T) {
				h, _, _ := slept(t)
				at, ports := c.at(h), h.portsInWish(t)
				what := map[bool]string{false: "error=EIO", true: "delay_enter=600s"}[hangs]
				tracer := h.startInjected(t, syncs, what, at)
				defer tracer.kill(t) // before the cleanup kills the program, which strace would hold
				poll(t, 60*time.Second, "the control: no such sync came", func() bool { return strings.Contains(tracer.text(t), "sync(") })
				if hangs {
					removed := h.removal(t)
					poll(t, 60*time.Second, "NOT VALID: the removal has not come to its sync of "+at, func() bool {
						_, err := os.Lstat(removed)
						return err == nil && len(h.allInSyncOf(t, at)) == c.hang
					})
				}
				n, want := uint64(2), "stopped"
				if c.seen {
					n, want = 3, "gone"
					poll(t, 60*time.Second, "the control: the wish never has its new name", func() bool { now, _ := h.wishOf(t); return now == n })
				}
				if hangs {
					h.requireAnswerBeside(t, tracer, at, c.hang)
				}
				reason := "at_work"
				if c.seen && !hangs { // the job has given the turn back, and the start makes the wish safe first
					reason = "wish_not_safe"
				}
				h.requireAtWork(t, reason, "while the sync is not good")
				h.requireWish(t, n, want)
				h.requireOtherPorts(t, ports)
				if reason == "wish_not_safe" {
					h.takenOnceAfter(t, func() { tracer.kill(t) })
					return
				}
				if hangs { // the program dies in it, and another one ends the job
					h.killedInHeldSync(t, tracer, at, c.hang)
				}
				tracer.kill(t)
				if hangs {
					h.m.kill(t)
					h.start(t)
				}
				h.requireGone(t, 3, "after the disk goes on")
				h.requireWakes(t, 4, "after the job")
			})
		}
	}
}

// takenOnceAfter: the wish is seen and perhaps not safe, and nobody is told its number.
// When the disk syncs again the same start is taken, with the next number, and once.
func (h *hosted) takenOnceAfter(t *testing.T, heal func()) {
	t.Helper()
	n, want := h.wishOf(t)
	same := h.atRecord(t)
	h.requireNotKnown(t, h.call(t, "start", same), n)
	h.requireWish(t, n, want)
	heal()
	var a hostAnswer
	poll(t, 90*time.Second, "the same start is not taken after the disk syncs again", func() bool {
		a = h.call(t, "start", same)
		return a.Reason != "at_work"
	})
	h.requireServes(t, a, n+1)
	g := dialed(t, a)
	defer g.close()
	if got := g.read(t, 6, 4096); !bytes.Equal(got, fill("before-the-sleep")) {
		t.Errorf("after the disk syncs again the block reads as %.20q", got)
	}
	h.requireRefused(t, "start", same, "another_number")
}

func (h *hosted) portsInWish(t *testing.T) []string {
	t.Helper()
	b, err := os.ReadFile(h.file())
	ports := portAt.FindAllString(string(b), -1)
	if err != nil || len(ports) == 0 {
		t.Fatalf("the control: the wish has no port: %v: %s", err, b)
	}
	return ports
}

// requireOtherPorts: a new volume on another disk of the server starts, and gets none
// of these ports.
func (h *hosted) requireOtherPorts(t *testing.T, ports []string) {
	t.Helper()
	disk := h.disk + "-b"
	h.secondDisk(t, disk)
	other := h.beside(t, "n5")
	other.disk = disk
	a := other.call(t, "start", other.first(0))
	if a.Outcome != "serving" {
		t.Fatalf("a new volume on another disk: %+v; want serving", a)
	}
	for _, p := range ports {
		if strings.HasSuffix(a.Address, p) {
			t.Errorf("a new volume on another disk has %s, and the wish that says gone is not safe; it had %v", a.Address, ports)
		}
	}
	if s := other.call(t, "stop", other.seen(1)); s.Outcome != "stopped" {
		t.Errorf("the stop of the new volume: %+v", s)
	}
}

// Whatever the wish says: while the name of a removal is there the program starts
// the volume neither by itself nor for a call, and touches nothing of it. When the name
// is gone, the copy starts.
func TestBlock13Host_ARemovalBesideAWishThatRuns(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	h.servedOnce(t, a, 6, fill("before-the-sleep"))
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
	h.m.kill(t)
	h.changed(t, h.file(), "want", "run")
	removed := filepath.Join(h.w.d.root(), fmt.Sprintf(".removed-%s-%s", h.id, strings.Repeat("0", 32)))
	if err := os.Mkdir(removed, 0o700); err != nil {
		t.Fatal(err)
	}
	was, calls := h.contents(t), h.starts(t)
	h.start(t)
	poll(t, 60*time.Second, "list does not show the volume as at work", func() bool { return h.volume(t).Reason == "at_work" })
	h.requireRefused(t, "start", h.again(2), "at_work")
	h.staysAsItIs(t, removed)
	h.requireSameCopy(t, was, "beside the name of a removal")
	if now := h.starts(t); now != calls {
		t.Errorf("the program started or stopped %d units beside the name of a removal:\n%s", now-calls, h.calls(t))
	}
	if err := os.Remove(removed); err != nil {
		t.Fatal(err)
	}
	poll(t, 90*time.Second, "the volume does not start after the name is gone", func() bool { return h.volume(t).State == "serving" })
}

// staysAsItIs: the program has tried to end the removal, said why it cannot, and the
// name is still there.
func (h *hosted) staysAsItIs(t *testing.T, removed string) {
	t.Helper()
	poll(t, 60*time.Second, "the program does not say why the removal stays", func() bool { return h.m.has("is wanted to run and .removed-") })
	if _, err := os.Lstat(removed); err != nil {
		t.Errorf("the name of the removal: %v; want it as it was", err)
	}
}

// The empty directory is deleted and nobody has synced that. The next program does
// not see it, and starts the volume only after a sync of its own; so after a power cut
// the name is not back beside a copy that is in use.
func TestBlock13Host_AGoneVolumeWaitsForTheSync(t *testing.T) {
	h, fail, heal := slept(t)
	h.start(t)
	h.requireGone(t, 3, "before the control")
	h.m.kill(t)
	removed := h.removal(t)
	if err := os.Mkdir(removed, 0o700); err != nil {
		t.Fatal(err)
	}
	runTool(t, "sync", "-f", removed) // it is safe, and its deletion is not
	if err := os.Remove(removed); err != nil {
		t.Fatal(err)
	}
	tracer := h.startInjected(t, syncs, "error=EIO", h.w.d.root())
	defer tracer.kill(t) // before the cleanup kills the program, which strace would hold
	h.requireAtWork(t, "at_work", "while no sync was good")
	h.requireWish(t, 3, "gone")
	tracer.kill(t)
	poll(t, 90*time.Second, "the volume does not wake after the disk syncs again", func() bool { return h.call(t, "start", h.atRecord(t)).Outcome == "serving" })
	h.requireWish(t, 4, "run")
	h.killNow(t, 4)
	h.reboot(t, func() { fail(); heal() })
	if _, err := os.Lstat(removed); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("after the power cut the name of the removal is back beside a copy in use: %v", err)
	}
	a := h.call(t, "start", h.again(4))
	if a.Outcome != "serving" {
		t.Fatalf("the volume after the power cut: %+v; want serving", a)
	}
	if got := dialed(t, a).read(t, 6, 4096); !bytes.Equal(got, fill("before-the-sleep")) {
		t.Errorf("after the power cut the block reads as %.20q", got)
	}
}

// Only the record of a deleted volume ends the wish, and only a call asks.
func TestBlock13Host_AGoneWishEndsWithItsVolume(t *testing.T) {
	h, _, _ := slept(t)
	h.start(t)
	h.requireGone(t, 3, "after the sleep")
	h.requireRefused(t, "drop-copy", h.endOfWish(), "not_deleted")

	filer := h.w.p.env.cluster.procs["filer"].cmd.Process
	if err := filer.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = filer.Signal(syscall.SIGCONT) })
	if a := h.call(t, "drop-copy", h.endOfWish()); a.Outcome != "refused" || a.Reason != "record_not_known" {
		t.Errorf("drop-copy while the store is away: %+v; want refused as record_not_known", a)
	}
	if err := filer.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	h.requireWish(t, 3, "gone")

	h.wokenElsewhere(t)
	h.requireRefused(t, "drop-copy", h.endOfWish(), "not_deleted")

	other := h.beside(t, "n2") // deleted, and its record is of another volume than the wish
	other.deleted(t)
	h.m.kill(t)
	back := h.rewritten(t, h.file(), func(b []byte) []byte {
		as := bytes.Replace(b, []byte(`"--named-volume","n1"`), []byte(`"--named-volume","n2"`), 1)
		if bytes.Equal(as, b) {
			t.Fatalf("the wish does not name the volume: %s", b)
		}
		return as
	})
	h.start(t)
	was, err := os.ReadFile(h.file())
	if err != nil {
		t.Fatal(err)
	}
	h.requireRefused(t, "drop-copy", h.endOfWish(), "record_not_known")
	for _, when := range []string{"after the refusal", "after the program's end"} {
		if now, err := os.ReadFile(h.file()); err != nil || !bytes.Equal(now, was) {
			t.Fatalf("%s the wish is %s, %v; want it as it was: %s", when, now, err, was)
		}
		h.m.kill(t)
	}
	back()
	h.start(t)
	h.requireWish(t, 3, "gone")

	h.deleted(t)
	if a := h.call(t, "drop-copy", h.endOfWish()); a.Outcome != "removed" {
		t.Fatalf("drop-copy of a deleted volume: %+v; want removed", a)
	}
	if n, want := h.wishOf(t); want != "" {
		t.Errorf("after removed the wish is there: %d, %s", n, want)
	}
	if v := h.volume(t); v.ID != "" {
		t.Errorf("list still shows %+v", v)
	}
	for name, args := range map[string]map[string]any{"stop": h.seen(1), "start": h.first(1)} {
		if a := h.call(t, name, args); a.Outcome != "refused" {
			t.Errorf("a late %s after the end of the wish: %+v; want refused", name, a)
		}
	}
	h.requireRefused(t, "start", h.first(0), "not_at_version") // the very first call once more: the volume is new here again, and its record says deleted
	h.requireRefused(t, "stop", h.seen(1), "no_wish")          // it would fit a wish that the call before had left
	h.requireNothing(t, "", "after the late calls")
}

// wokenElsewhere has the detached volume serve on another server and be detached there.
func (h *hosted) wokenElsewhere(t *testing.T) {
	t.Helper()
	p, base := h.w.p, t.TempDir()
	root := filepath.Join(base, "root")
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	a := bvAddrs{data: handoffAddress(t), ctrl: handoffAddress(t), status: handoffAddress(t), nvme: handoffAddress(t)}
	args := p.args("s2", root, a)
	args[slices.Index(args, "--at")+1] = fmt.Sprintf("%s,%d", h.id, h.record(t).Gen)
	v := h.onAnotherServer(t, args)
	p.serve(t, v, a.nvme).close()
	h.requireRefused(t, "drop-copy", h.endOfWish(), "not_deleted") // it is live there
	h.detachAt(t, a.status)
	if err := v.wait(60 * time.Second); err != nil {
		t.Fatalf("the detached process elsewhere: %v; its log ends:\n%s", err, v.tail(20))
	}
}

// The wish of a deleted volume is deleted, and only a good sync says so. A power
// cut before that may bring it back: it starts nothing, and the same call ends it.
func TestBlock13Host_TheEndOfAWishNeedsItsSync(t *testing.T) {
	const (
		fails = "the sync fails"
		hangs = "the sync hangs and the program is killed in it"
		dies  = "the program is killed at the sync"
	)
	for _, c := range []struct{ name, what string }{{fails, "error=EIO"}, {hangs, "delay_enter=600s"}, {dies, "signal=KILL:when=1"}} {
		t.Run(c.name, func(t *testing.T) {
			h, fail, heal := slept(t)
			h.start(t)
			h.requireGone(t, 3, "after the sleep")
			h.deleted(t)
			tracer := h.inject(t, syncs, c.what, h.wishDirectory())
			call := h.later("drop-copy", h.endOfWish())
			switch c.name {
			case fails:
				for _, when := range []string{"the first call", "a call that finds no wish"} {
					if a := answered(t, call, time.Minute, when); a.Outcome != "not_known" {
						t.Errorf("%s while no sync is good: %+v; want not_known", when, a)
					}
					call = h.later("drop-copy", h.endOfWish())
				}
				_ = answered(t, call, time.Minute, "the last call")
				h.m.kill(t) // before the disk syncs again
			case hangs:
				h.killedInHeldSync(t, tracer, h.wishDirectory(), 1)
			case dies:
				h.killedIn(t, tracer, `f(data)?sync\(.*`+regexp.QuoteMeta(h.wishDirectory()))
			}
			if n, want := h.wishOf(t); want != "" {
				t.Fatalf("NOT VALID: the program was killed before it had deleted the wish: %d, %q", n, want)
			}
			t.Log("the wish has no name, its sync was not good, the program is dead: now the power cut")
			fail()
			tracer.kill(t)
			h.m.kill(t)
			if c.name != fails {
				if a := answered(t, call, time.Minute, "the call of a killed program"); a.Outcome == "removed" {
					t.Errorf("a call without a good sync: %+v", a)
				}
			}
			heal()
			n, want := h.wishOf(t)
			t.Logf("after the power cut the wish is: %d, %q", n, want)
			if want != "" && (n != 3 || want != "gone") {
				t.Errorf("after the power cut the wish says %d, %q; want 3 and gone, or nothing", n, want)
			}
			h.start(t)
			h.requireNothing(t, "", "after the power cut")
			if a := h.call(t, "drop-copy", h.endOfWish()); a.Outcome != "removed" && (want != "" || a.Reason != "no_wish") {
				t.Errorf("the same call again: %+v; want removed, or no_wish if it was not back", a)
			}
			if n, want := h.wishOf(t); want != "" {
				t.Errorf("the wish is there after the last call: %d, %q", n, want)
			}
		})
	}
}

// killedInHeldSync kills the program while strace withholds its syncs of this place, so
// many of them, and returns when the program has ended but for the threads in them, which
// strace never lets go, and no sync has been made. It is for the caller to end strace,
// after the power cut.
func (h *hosted) killedInHeldSync(t *testing.T, tracer *daemon, at string, count int) {
	t.Helper()
	var withheld []int
	poll(t, 60*time.Second, fmt.Sprintf("the control: not %d syncs of %s came", count, at), func() bool { withheld = h.allInSyncOf(t, at); return len(withheld) == count })
	pid := h.m.proc.Pid
	if err := h.m.proc.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	var states []string
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	err := waits.Poll(ctx, "the end of all but the withheld threads", 50*time.Millisecond, func(context.Context) (bool, error) {
		states = nil
		others, held := true, 0
		files, _ := filepath.Glob(fmt.Sprintf("/proc/%d/task/*/status", pid))
		for _, f := range files {
			b, err := os.ReadFile(f)
			if err != nil {
				continue // gone meanwhile
			}
			m := regexp.MustCompile(`(?m)^(?:State|TracerPid):\s+(\S+)`).FindAllStringSubmatch(string(b), -1)
			if len(m) != 2 {
				return false, fmt.Errorf("%s: %s", f, b)
			}
			thread, state, by := filepath.Base(filepath.Dir(f)), m[0][1], m[1][1]
			states = append(states, fmt.Sprintf("thread %s: state %s, tracer %s", thread, state, by))
			if id, _ := strconv.Atoi(thread); slices.Contains(withheld, id) {
				if (state == "t" || state == "Z") && by == strconv.Itoa(tracer.proc.Pid) {
					held++
				}
			} else if state != "Z" {
				others = false
			}
		}
		return others && held == count, nil
	})
	if err != nil {
		t.Fatalf("NOT VALID: the killed program is not left with the threads %d alone: %q (%v)", withheld, states, err)
	}
	log := tracer.text(t)
	if regexp.MustCompile(`sync\(.*= 0|sync resumed.*= 0`).MatchString(log) {
		t.Fatalf("NOT VALID: a sync of %s was made:\n%s", at, log)
	}
	t.Logf("the program was killed in its withheld sync; its threads: %q; strace says:\n%s", states, log)
}

// A start and a stop of before the removal that systemd still has, and calls of
// before it, come after it, and once more beside a new start of the volume.
func TestBlock13Host_WhatIsLateFitsNoLaterWish(t *testing.T) {
	for _, renewed := range []bool{false, true} {
		t.Run(map[bool]string{false: "after the removal", true: "beside a new start"}[renewed], func(t *testing.T) {
			h := newHosted(t, newWished(t), true)
			a := h.call(t, "start", h.first(0))
			h.requireServes(t, a, 1)
			h.servedOnce(t, a, 6, fill("before-the-sleep"))
			h.detached(t, 1)
			h.at(t, "hold", "^systemd-run ")
			_ = h.later("start", h.atRecord(t))
			h.waitHeld(t)
			h.m.kill(t) // the call to systemd is still to come
			h.changed(t, h.file(), "want", "stopped")
			h.changed(t, h.file(), "n", 3)
			h.start(t)
			h.requireGone(t, 4, "with a start job on its way")
			n, want := uint64(4), "gone"
			var run aRun
			if renewed {
				h.requireWakes(t, 5, "beside a late start job")
				n, want, run = 5, "run", h.running(t, 5)
			}
			record := h.recordBytes(t)
			h.letGo(t)
			unit := unitName(h.id.String(), 2)
			poll(t, 60*time.Second, "the late unit never came to its end", func() bool { return strings.Contains(h.said(t, unit), "exiting status=") })
			if text := h.said(t, unit); strings.Contains(text, "nvme-listening") {
				t.Errorf("the late unit served:\n%s", text)
			}
			for _, old := range []uint64{1, 2} {
				runTool(t, "sh", "-c", "systemctl stop "+unitName(h.id.String(), old)+" || true") // the late stop job
			}
			late := func(name string, args map[string]any) {
				t.Helper()
				h.requireRefused(t, name, args, "another_number")
			}
			for _, seen := range []uint64{1, 2, 3} {
				late("stop", h.seen(seen))
				late("start", h.first(seen))
			}
			late("start", h.first(0)) // the very first call
			if !bytes.Equal(h.recordBytes(t), record) {
				t.Error("what came late changed the record")
			}
			h.requireWish(t, n, want)
			if renewed {
				h.requireSameRun(t, run)
			} else if left := h.copies(t); len(left) > 0 {
				t.Errorf("what came late left %v; want nothing", left)
			}
		})
	}
}

// A gone volume has no copy, so a restart is refused; it lies on its disk and on no
// other of this server; and it wakes there with the next number.
func TestBlock13Host_AGoneVolumeWakesOnItsDisk(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	h.secondDisk(t, h.disk+"-b")
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	h.servedOnce(t, a, 6, fill("before-the-sleep"))
	h.detached(t, 1)
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
	h.requireGone(t, 3, "after the sleep")
	h.requireRefused(t, "start", h.again(3), "no_copy_here")
	elsewhere := h.atRecord(t)
	elsewhere["disk"] = h.disk + "-b"
	h.requireRefused(t, "start", elsewhere, "on_another_disk")
	b := h.requireWakes(t, 4, "on its own disk")
	if v := h.volume(t); v.Address != b.Address || v.State != "serving" {
		t.Errorf("list after the wake: %+v; want serving at %s", v, b.Address)
	}
	h.detached(t, 4) // and once more
	h.requireStopped(t, h.call(t, "stop", h.seen(4)), 5, b.Address)
	h.requireGone(t, 6, "after the second sleep")
	h.requireWakes(t, 7, "for the second time")
}

// No directory is there, and that proves nothing: the first opening is still on
// its way, and lands.
func TestBlock13Host_AMissingDirectoryProvesNothing(t *testing.T) {
	w, f := newWishedWithFaults(t)
	h := newHosted(t, w, true)
	f.arm(slices.Repeat([]headFault{faultHoldLate}, 50)...)
	start := h.later("start", h.first(0))
	poll(t, 60*time.Second, "no opening comes to the store", func() bool { return len(f.heldRequests()) > 0 })
	h.killNow(t, 1)
	f.arm()
	_ = answered(t, start, 3*time.Minute, "the start whose process was killed")
	if err := os.Rename(h.copyDir(), filepath.Join(h.w.d.at, "taken-away")); err != nil {
		t.Fatal(err)
	}
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, "")
	nothing := h.drop(strings.Repeat("0", 32), true)
	h.requireRefused(t, "drop-copy", nothing, "copy_not_known")
	h.requireRefused(t, "drop-copy", h.endOfWish(), "copy_not_known")
	if late := f.releaseHeld(); len(late) == 0 || late[0] != nil {
		t.Fatalf("the control: the late opening does not land: %v", late)
	}
	if rec := h.record(t); rec.State != layout.StateLive {
		t.Fatalf("the control: the record is %s after the late opening; want live", layout.StateName(rec.State))
	}
	h.requireRefused(t, "drop-copy", nothing, "copy_not_known")
	h.staysWithoutACopy(t, 2)
}

// staysWithoutACopy: the wish is still there, and list says that its copy is not known.
func (h *hosted) staysWithoutACopy(t *testing.T, n uint64) {
	t.Helper()
	poll(t, 60*time.Second, "list does not say that the volume's copy is not known", func() bool {
		l, err := h.list()
		if err != nil {
			return false
		}
		for i, v := range l.Volumes {
			var c hostCopy
			if v.ID == h.id.String() && json.Unmarshal(l.raw[i], &c) == nil {
				return strings.Contains(c.Stays, "copy_not_known")
			}
		}
		return false
	})
	h.requireWish(t, n, "stopped")
}

// A limit: the first start is refused by the record after its wish was written.
// No copy was made, and nobody can prove that here: the wish stays.
func TestBlock13Host_AWishWithoutACopyStays(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	h.at(t, "hold", "^systemd-run ")
	start := h.later("start", h.first(0))
	h.waitHeld(t)
	h.deleted(t)
	h.letGo(t)
	if a := answered(t, start, 3*time.Minute, "the start of the deleted volume"); a.Outcome == "serving" {
		t.Fatalf("the start of the deleted volume: %+v", a)
	}
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, "")
	if left := h.copies(t); len(left) > 0 {
		t.Fatalf("the control: the refused start left %v", left)
	}
	h.requireRefused(t, "drop-copy", h.drop(strings.Repeat("0", 32), true), "copy_not_known")
	h.requireRefused(t, "drop-copy", h.endOfWish(), "copy_not_known")
	h.staysWithoutACopy(t, 2)
}
