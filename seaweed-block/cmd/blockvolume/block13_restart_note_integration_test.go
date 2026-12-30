//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// A PLANNED RESTART KEEPS THE RIGHT. The clean stop of a process leaves a note
// on a memory file system, the next start takes it away and goes on: the same
// host with the same name, or the same save. After anything else the right has
// ended. Every row here that must end with "ended" first shows one restart that
// goes on, so that it says nothing about a program that never does.

// restartNoteFlag: leave a note and use one. It lies beside the volume's lock.
const restartNoteFlag = "-restart-note"

type noted struct {
	*attachProc
	a    bvAddrs
	more []string
	runs int
	v    *daemon
}

// newNoted has the locks, and so the notes, in dir, or in a directory of its own in memory.
func newNoted(t *testing.T, dir string, more ...string) *noted {
	t.Helper()
	if dir == "" {
		var err error
		if dir, err = os.MkdirTemp("/dev/shm", "swblock-note-"); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(dir) }) // made above
	}
	p := newAttachProc(t)
	p.locks = dir
	return &noted{attachProc: p, a: p.own(), more: append(more, scheduleOff...)}
}

// flags are those of a program that keeps the right. One without the flag is
// started without it, to show what it does.
func (n *noted) flags(t *testing.T) []string {
	t.Helper()
	usage, _ := exec.Command(n.h.volume, "-h").CombinedOutput()
	flags := append(n.attachFlag(t), n.more...)
	if bytes.Contains(usage, []byte(restartNoteFlag)) {
		return append(flags, "-"+restartNoteFlag)
	}
	t.Logf("this program has no -%s", restartNoteFlag)
	return flags
}

func (n *noted) args(t *testing.T) []string {
	t.Helper()
	return n.attachProc.args("s1", n.base, n.a, n.flags(t)...)
}

func (n *noted) name() string { n.runs++; return fmt.Sprintf("restart-%d", n.runs) }

func (n *noted) start(t *testing.T) {
	t.Helper()
	n.v = n.up(t, n.name(), n.a, n.args(t))
}

func (n *noted) stop(t *testing.T) { t.Helper(); cleanStop(t, n.v) }

// cleanStop: after a stop that went wrong a missing note would show nothing.
func cleanStop(t *testing.T, v *daemon) {
	t.Helper()
	v.term(t, 60*time.Second)
	if err := v.wait(time.Second); err != nil || !strings.Contains(v.line("blockvolume: exiting status="), "stop_covered") {
		t.Fatalf("NOT VALID: %s did not stop clean (%v); its log ends:\n%s", v.name, err, v.tail(15))
	}
}

// files are those beside the locks.
func (n *noted) files(t *testing.T) (all []string) {
	t.Helper()
	if err := filepath.WalkDir(n.locks, func(path string, e fs.DirEntry, err error) error {
		if err == nil && !e.IsDir() && filepath.Ext(path) != ".lock" {
			all = append(all, path)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return all
}

// note is the one note that a clean stop has left.
func (n *noted) note(t *testing.T) string {
	t.Helper()
	all := n.files(t)
	if len(all) != 1 {
		t.Fatalf("after a clean stop the notes are %q; want one", all)
	}
	return all[0]
}

const (
	noteTaken = "note taken"
	noNote    = "no note, the right has ended"
)

func (n *noted) said(t *testing.T, want string) {
	t.Helper()
	other := noNote
	if want == noNote {
		other = noteTaken
	}
	if !n.v.has(want) || n.v.has(other) {
		t.Errorf("%s does not say %q and only that", n.v.name, want)
	}
	if all := n.files(t); len(all) != 0 {
		t.Errorf("the notes %q are still there while %s serves", all, n.v.name)
	}
}

// goesOn: h is the host of before the stop, and its login is good again.
func (n *noted) goesOn(t *testing.T, h attachHost) *nvmeInitiator {
	t.Helper()
	n.said(t, noteTaken)
	n.mustShow(t, n.a, h.Right, "open")
	return h.mustDial(t, n.a)
}

// ended: the VM of h has to boot.
func (n *noted) ended(t *testing.T, h attachHost, when string) {
	t.Helper()
	n.said(t, noNote)
	n.mustShow(t, n.a, h.Right, "ended")
	h.mustRefuse(t, n.a, "the host of before, "+when)
}

// first starts the volume, gives it to a host, and shows that one clean restart
// goes on: without that no row here says anything.
func (n *noted) first(t *testing.T) (attachHost, *nvmeInitiator) {
	t.Helper()
	n.start(t)
	h := n.mustAttach(t, n.a, "none", "vm-a")
	c := h.mustDial(t, n.a)
	c.write(t, 100, block("before-the-stop!"))
	c.close()
	n.stop(t)
	n.start(t)
	return h, n.goesOn(t, h)
}

// cold attaches the next host and reads what was flushed.
func (n *noted) cold(t *testing.T, h attachHost, want map[uint64][]byte) {
	t.Helper()
	c := n.mustAttach(t, n.a, h.Right, "vm-a").mustDial(t, n.a)
	defer c.close()
	for lba, b := range want {
		if !bytes.Equal(c.read(t, lba, 4096), b) {
			t.Errorf("block %d does not hold its flushed write", lba)
		}
	}
}

// injected starts strace on the running process, which acts at the next of
// these calls that names path.
func (n *noted) injected(t *testing.T, calls, what, path string) (tracer *daemon) {
	t.Helper()
	return n.injectedAt(t, n.v.proc.Pid, calls, what, path)
}

func (n *noted) injectedAt(t *testing.T, pid int, calls, what, path string) *daemon {
	t.Helper()
	tracer := n.h.start(t, "strace-"+n.name(), "strace", "-f", "-y", "-p", strconv.Itoa(pid), "-e", "trace="+calls, "-e", "inject="+calls+":"+what, "-P", path)
	poll(t, 30*time.Second, "strace does not follow the program", func() bool {
		select {
		case <-tracer.done:
			t.Fatalf("strace ended: %v: %s", tracer.err, tracer.tail(5))
		default:
		}
		return followed(pid)
	})
	return tracer
}

// begin starts the volume with strace there before its first call.
func (n *noted) begin(t *testing.T, calls, what, path string) {
	t.Helper()
	gate := filepath.Join(n.h.dir, "gate-"+n.name())
	if err := os.WriteFile(gate, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	n.v = n.h.start(t, n.name(), "sh", append([]string{"-c", `while [ -e "$0" ]; do sleep 0.05; done; exec "$@"`, gate, n.h.volume}, n.args(t)...)...)
	n.logs = append(n.logs, n.v)
	n.injectedAt(t, n.v.proc.Pid, calls, what, path)
	if err := os.Remove(gate); err != nil {
		t.Fatal(err)
	}
}

// killedAt waits until the process was killed.
func (n *noted) killedAt(t *testing.T, what string) {
	t.Helper()
	var exit *exec.ExitError
	if err := n.v.wait(90 * time.Second); !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatalf("the process was not killed %s, but ended with: %v", what, err)
	}
}

func (n *noted) store() string { return filepath.Join(n.base, n.id.String(), "n1.bin") }

// Without a kernel: the same host goes on after each stop, and
// every answered write is there, also one without a flush. The last act before
// the stop is nothing at all, a write, a flush or a checkpoint.
func TestBlock13Restart_TheHostGoesOn(t *testing.T) {
	n := newNoted(t, "")
	n.start(t)
	h := n.mustAttach(t, n.a, "none", "vm-a")
	wrote := map[uint64][]byte{}
	for i, last := range []string{"nothing", "a write", "a flush", "a checkpoint", "nothing", "a write"} {
		c := h.mustDial(t, n.a)
		if last != "nothing" {
			lba := uint64(16 * (i + 1))
			wrote[lba] = block(fmt.Sprintf("restart-%07d\n", i))
			c.write(t, lba, wrote[lba])
		}
		switch last {
		case "a flush":
			c.flush(t)
		case "a checkpoint":
			c.flush(t)
			if out, errOut, code := n.env.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "n1", "--status-addr", n.a.status, "--at", startIncarnation(t, n.v), "--timeout", "60s"); code != 0 {
				t.Fatalf("the checkpoint: exit %d: %s %s", code, out, errOut)
			}
		}
		began := time.Now()
		n.stop(t)
		c.close()
		n.start(t)
		d := n.goesOn(t, h)
		t.Logf("last act %s: %.1f s from the stop until the host was in again", last, time.Since(began).Seconds())
		for lba, b := range wrote {
			if !bytes.Equal(d.read(t, lba, 4096), b) {
				t.Errorf("after stop %d, last act %s: block %d does not hold its answered write", i, last, lba)
			}
		}
		d.close()
	}
	n.requireNoNames(t, n.a.status)
}

// A machine that sleeps keeps its memory image over a restart.
func TestBlock13Restart_TheSaveGoesOn(t *testing.T) {
	n := newNoted(t, "")
	n.start(t)
	h := n.mustAttach(t, n.a, "none", "vm-a")
	c := h.mustDial(t, n.a)
	tag := block("asleep-and-back!")
	c.write(t, 16, tag)
	n.mustSave(t, n.a, h.Right)
	c.close()
	n.stop(t)
	n.start(t)
	n.said(t, noteTaken)
	n.mustShow(t, n.a, h.Right, "saved")
	h.mustRefuse(t, n.a, "the name from before the sleep")
	w := n.wake(t, n.a, h.Right, "vm-a")
	if w.status != http.StatusOK || w.Right == h.Right || w.HostNQN == h.HostNQN {
		t.Fatalf("wake after the restart: %d %s; want it granted with a new right", w.status, w.body)
	}
	d := w.mustDial(t, n.a)
	defer d.close()
	if !bytes.Equal(d.read(t, 16, 4096), tag) {
		t.Error("after the wake the block is not the one of the save")
	}
	n.requireNoNames(t, n.a.status)
}

// A kill ends the right, also of a process that went on by a note.
func TestBlock13Restart_AKillEndsTheRight(t *testing.T) {
	n := newNoted(t, "")
	h, c := n.first(t)
	tag := block("flushed-before-k")
	c.write(t, 16, tag)
	c.flush(t)
	n.v.kill(t)
	c.close()
	n.start(t)
	n.ended(t, h, "after a kill")
	n.cold(t, h, map[uint64][]byte{16: tag})
}

// Every start takes the note away, also one that has no use for it. A
// note that stayed would speak again after that process was killed: nobody attached
// and nobody wrote, so every number in it still fits.
func TestBlock13Restart_AnyStartEndsTheNote(t *testing.T) {
	for name, without := range map[string][]string{
		"without the note":  {"-" + restartNoteFlag},
		"without the right": {"-" + restartNoteFlag, "--attach-rights"},
	} {
		t.Run(name, func(t *testing.T) {
			n := newNoted(t, "")
			h, c := n.first(t)
			tag := block("flushed-before-m")
			c.write(t, 16, tag)
			c.flush(t)
			c.close()
			n.stop(t)
			n.note(t)
			n.v = n.up(t, n.name(), n.a, slices.DeleteFunc(n.args(t), func(arg string) bool { return slices.Contains(without, arg) }))
			if all := n.files(t); len(all) != 0 {
				t.Errorf("the notes %q are still there while a process without the note serves", all)
			}
			n.v.kill(t)
			n.start(t)
			n.ended(t, h, "after a process without the note was killed")
			n.cold(t, h, map[uint64][]byte{16: tag})
		})
	}
}

// After a detach nothing goes on in this place.
func TestBlock13Restart_ADetachLeavesNoNote(t *testing.T) {
	n := newNoted(t, "")
	_, c := n.first(t)
	c.close()
	n.detach(t, n.v, n.a) // it ends by itself, without an error
	if all := n.files(t); len(all) != 0 {
		t.Errorf("the notes %q are there after a detach", all)
	}
}

// A kill at each step of the note. The host goes on only if the note
// had its name, and never twice.
func TestBlock13Restart_AKillAtEachStep(t *testing.T) {
	const names = "rename,renameat,renameat2,link,linkat"
	for _, c := range []struct {
		name string
		kill func(t *testing.T, n *noted, note string)
		on   bool
	}{
		{"before the note has its name", func(t *testing.T, n *noted, note string) {
			n.start(t)
			n.injected(t, names, "signal=KILL", note)
			_ = n.v.proc.Signal(syscall.SIGTERM)
			n.killedAt(t, "in the naming of the note")
		}, false},
		{"at a start before the note is taken away", func(t *testing.T, n *noted, note string) {
			n.start(t)
			n.stop(t)
			n.begin(t, "unlink,unlinkat,"+names, "signal=KILL", note)
			n.killedAt(t, "in the taking away of the note")
		}, true},
		{"at a start after it", func(t *testing.T, n *noted, note string) {
			n.start(t)
			n.stop(t)
			n.begin(t, "fsync,fdatasync,pwrite64,write", "signal=KILL", n.store())
			n.killedAt(t, "in its first write or sync of the store")
			if all := n.files(t); len(all) != 0 {
				t.Fatalf("the first write of the store came before the note was taken away: %q", all)
			}
		}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			n := newNoted(t, "")
			h, d := n.first(t)
			d.close()
			n.stop(t)
			note := n.note(t)
			c.kill(t, n, note)
			n.start(t)
			if c.on {
				n.goesOn(t, h).close()
				n.v.kill(t)
				n.start(t)
			}
			n.ended(t, h, "after a kill")
		})
	}
}

// A write or a sync that failed, before the stop or in it, leaves no note.
func TestBlock13Restart_AnErrorLeavesNoNote(t *testing.T) {
	for _, when := range []string{"before the stop", "in the stop"} {
		t.Run(when, func(t *testing.T) {
			n := newNoted(t, "")
			h, c := n.first(t)
			c.write(t, 16, block("flushed-and-kept"))
			c.flush(t)
			c.write(t, 17, block("answered-not-syn"))
			tracer := n.injected(t, "fsync,fdatasync", "error=EIO", n.store())
			if when == "before the stop" {
				if err := c.tryFlush(); err == nil {
					t.Fatal("the control: a flush whose sync failed was answered as good")
				}
			}
			_ = n.v.proc.Signal(syscall.SIGTERM)
			if err := n.v.wait(90 * time.Second); err != nil {
				t.Logf("the process ended with: %v", err)
			}
			c.close()
			if tracer.line("(INJECTED)") == "" {
				t.Fatal("no sync failed: the test shows nothing")
			}
			if all := n.files(t); len(all) != 0 {
				t.Errorf("the notes %q are there after a failed sync", all)
			}
			n.start(t)
			n.ended(t, h, "after a failed sync "+when)
			n.cold(t, h, map[uint64][]byte{16: block("flushed-and-kept")})
		})
	}
}

// Through the program that starts the volumes: the close of a stop and the
// end of its time exclude each other. If the close is late there is no note, and the
// guard refuses the next start. If the store was closed in time, the note is written
// only when the guard is gone, and the stop does not wait longer because that hangs:
// the held call has no result when the end is decided, and never gets one.
func TestBlock13Restart_AStopAndItsLimit(t *testing.T) {
	theStore := func(h *hosted, _ string) string { return h.copyFile() }
	theGuard := func(h *hosted, _ string) string { return h.w.guard() }
	theNote := func(_ *hosted, note string) string { return note }
	for _, c := range []struct {
		name, call, how string
		at              func(h *hosted, note string) string
		result          string // of the call; "": it is held until the process has ended
		ends            string
		guard, note     bool
	}{
		{"the close is over in time", "close", "delay_enter=2s", theStore, "0 (DELAYED)", "status=0 reason=stop_covered", false, true},
		{"the close is held over the limit", "close", "delay_enter=600s", theStore, "", "status=75 reason=not_clean", true, false},
		{"to take the guard away hangs", "unlinkat", "delay_enter=600s", theGuard, "", "status=0 reason=stop_covered", true, false},
		{"the guard cannot be taken away", "unlinkat", "error=EACCES", theGuard, "-1 EACCES (Permission denied) (INJECTED)", "status=0 reason=stop_covered", true, false},
		{"to name the note hangs", "renameat", "delay_enter=600s", theNote, "", "status=0 reason=stop_covered", false, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHosted(t, newWished(t), true)
			h.upWithRights(t)
			a := h.attached(t, "attach", h.attachCall(1, "none"))
			g, tag := a.mustDial(t), block("flushed-and-kept")
			g.write(t, 16, tag)
			g.flush(t)
			g.close()
			note := filepath.Join(durable.HostVolumeLockDir, h.id.String()+".note")
			left := func(when string) {
				t.Helper()
				h.requireGuard(t, c.guard, when)
				if _, err := os.Lstat(note); c.note && err != nil || !c.note && !errors.Is(err, os.ErrNotExist) {
					t.Errorf("%s the note: %v; want it there: %t", when, err, c.note)
				}
			}
			run, path := h.running(t, 1), c.at(h, note)
			tracer := h.slowed(t, run.pid, []string{path}, c.call+":"+c.how)
			met := func() (last straceCall, is bool) { // the last such call with this very file
				for _, s := range straceCalls(tracer.text(t)) {
					if name := filepath.Base(path); s.name == c.call && (strings.Contains(s.args, "/"+name+`"`) || strings.Contains(s.args, "/"+name+">")) {
						last, is = s, true
					}
				}
				return last, is
			}
			const end = "blockvolume: exiting "
			stop := h.later("stop", h.seen(1))
			if c.result == "" {
				var held straceCall
				poll(t, 60*time.Second, "NOT VALID: no "+c.call+" of "+path+" is held", func() (is bool) { held, is = met(); return is })
				began := time.Now()
				poll(t, 9*time.Second, "the stop waits for the "+c.call+" that hangs", func() bool { return strings.Contains(h.said(t, run.unit), end) })
				t.Logf("the end was decided %.1f s after the call began", time.Since(began).Seconds())
				if time.Since(began) < 3*time.Second {
					t.Errorf("the stop did not give the %s its time", c.call)
				}
				// The process ends right after its last words, and strace then says "?" of the
				// call: it never came back.
				if now, _ := met(); now.line != held.line || now.result != "" && now.result != "?" {
					t.Fatalf("NOT VALID: the call did not hang until the end was decided: %+v, was %+v", now, held)
				}
				left("when the end was decided")
				h.onlyAtItsExit(t, run.pid, tracer, held.thread)
				if now, _ := met(); now.line != held.line || now.result != "" && now.result != "?" {
					t.Fatalf("NOT VALID: the call was not withheld until the process had ended: %+v, was %+v", now, held)
				}
				tracer.kill(t)
			}
			h.requireStopped(t, answered(t, stop, 60*time.Second, "the stop"), 2, a.Address)
			if c.result != "" {
				if s, is := met(); !is || s.result != c.result {
					t.Fatalf("NOT VALID: the %s of %s: %+v, %t; want the result %q", c.call, path, s, is, c.result)
				}
			}
			said := h.said(t, run.unit)
			_, last, _ := strings.Cut(said, end)
			last, _, _ = strings.Cut(last, "\n")
			if strings.Count(said, end) != 1 || !strings.HasPrefix(last, c.ends+" ") || strings.Contains(last, "guard_remains") != (c.guard && strings.HasPrefix(c.ends, "status=0 ")) {
				t.Errorf("the last words are %q; want %s, and guard_remains only if a clean close left the guard", last, c.ends)
			}
			left("after the stop")
			r := h.call(t, "start", h.again(2))
			if c.guard {
				if r.Outcome == "serving" || r.Reason != "unclean_end" {
					t.Errorf("a start beside the guard: %+v; want a no as unclean_end", r)
				}
				return
			}
			if r.Outcome != "serving" || r.N != 3 || r.Address == "" {
				t.Fatalf("the start after the stop: %+v; want serving, number 3, with its address", r)
			}
			h.requireWish(t, 3, "run")
			if c.note {
				h.shows(t, 10*time.Second, a.Right, "open")
			} else {
				h.shows(t, 10*time.Second, a.Right, "ended")
				a.mustNotDial(t, "after a stop that left no note")
				a = h.attached(t, "attach", h.attachCall(3, a.Right))
			}
			d := a.mustDial(t)
			defer d.close()
			if !bytes.Equal(d.read(t, 16, 4096), tag) {
				t.Error("the block does not hold its flushed write")
			}
		})
	}
}

// A restore in the same place takes the note away before it changes the
// disk, and gives the host of before nothing.
func TestBlock13Restart_ARestoreEndsTheRight(t *testing.T) {
	n := newNoted(t, "")
	h, c := n.first(t)
	guestWriteAndCut(t, n.namedProc, n.v, c, n.a.status, 5)
	c.close()
	n.stop(t)
	n.note(t)
	at := n.record(t)
	restore := func() []string {
		return append(n.restoreArgs("s1", n.base, n.locks, n.a, fmt.Sprintf("%s,%d,%d", n.id, at.Gen, at.History()), "s1/r1", "off"), n.flags(t)...)
	}
	// Over the copy that the record names it is refused, and it was a start.
	n.refused(t, restore(), "a restore is never run on it")
	n.start(t)
	n.ended(t, h, "after a restore that was refused")

	h = n.mustAttach(t, n.a, h.Right, "vm-a")
	n.stop(t)
	n.note(t)
	at = n.record(t)
	if err := os.Rename(filepath.Dir(n.store()), filepath.Join(n.h.dir, "before-the-restore")); err != nil {
		t.Fatal(err)
	}
	n.v = n.up(t, n.name(), n.a, restore())
	if n.v.has(noteTaken) || len(n.files(t)) != 0 {
		t.Errorf("the restore goes on by the note, or left it: %q", n.files(t))
	}
	h.mustRefuse(t, n.a, "the host of before the restore")
	r := n.call(t, http.MethodGet, n.a.status, nil)
	if r.Door != "ended" && r.Right != "none" {
		t.Errorf("show after the restore: %d %s; want no right, or ended", r.status, r.body)
	}
	d := n.mustAttach(t, n.a, r.Right, "vm-b").mustDial(t, n.a)
	defer d.close()
	if !bytes.Equal(d.read(t, 5, 4096), block("first-guest-wr!!")) {
		t.Error("the restored volume does not hold the block of its checkpoint")
	}
}

// refused: a start with args ends for good, says why, and has taken the note away.
func (n *noted) refused(t *testing.T, args []string, why string) {
	t.Helper()
	v := n.h.start(t, n.name(), n.h.volume, args...)
	if code := exited(t, v, 90*time.Second, "a start that is refused"); code != 78 || !strings.Contains(v.line("blockvolume: exiting status="), why) {
		t.Fatalf("NOT VALID: the start ended with %d; want 78 and %q; its log ends:\n%s", code, why, v.tail(15))
	}
	if all := n.files(t); len(all) != 0 {
		t.Errorf("the notes %q are there after a start that was refused", all)
	}
}

// On a disk a note could outlive a loss of power, so there is none.
func TestBlock13Restart_NoNoteOnADisk(t *testing.T) {
	dir := t.TempDir()
	var s unix.Statfs_t
	if err := unix.Statfs(dir, &s); err != nil || s.Type == unix.TMPFS_MAGIC || s.Type == unix.RAMFS_MAGIC {
		t.Fatalf("%s must be on a disk for this test (type %#x, %v)", dir, s.Type, err)
	}
	newNoted(t, "").first(t) // in memory it goes on
	n := newNoted(t, dir)
	n.start(t)
	h := n.mustAttach(t, n.a, "none", "vm-a")
	n.stop(t)
	if all := n.files(t); len(all) != 0 {
		t.Errorf("the notes %q are on a disk", all)
	}
	n.start(t)
	n.ended(t, h, "with the place of the notes on a disk")
	if l := n.v.line(noNote); !strings.Contains(l, "memory file system") {
		t.Errorf("the start does not say why: %q", l)
	}
}

// The note is about one state of the disk. The same copy in another
// state is refused by the number of the next write.
func TestBlock13Restart_AnotherStateOfTheDisk(t *testing.T) {
	t.Run("an older one is put back", func(t *testing.T) {
		n := newNoted(t, "")
		h, c := n.first(t)
		c.close()
		n.stop(t)
		dir, older, newer := filepath.Dir(n.store()), filepath.Join(n.h.dir, "older"), filepath.Join(n.h.dir, "newer")
		copyTree(t, dir, older)
		n.start(t)
		c = n.goesOn(t, h)
		c.write(t, 16, block("after-the-copy!!"))
		c.close()
		n.stop(t)
		n.note(t)
		if err := errors.Join(os.Rename(dir, newer), os.Rename(older, dir)); err != nil {
			t.Fatal(err)
		}
		// The stop has published its writes, so the older disk is not opened at all.
		n.refused(t, n.args(t), "an old copy of this lineage")
		if err := errors.Join(os.Rename(dir, older), os.Rename(newer, dir)); err != nil {
			t.Fatal(err)
		}
		n.start(t)
		n.ended(t, h, "after a start over an older disk")
	})
	t.Run("a program that does not know the note wrote in between", func(t *testing.T) {
		n := newNoted(t, "")
		h, c := n.first(t)
		c.close()
		n.stop(t)
		note := n.note(t)
		b, err := os.ReadFile(note)
		if err != nil {
			t.Fatal(err)
		}
		v := n.h.start(t, "without-rights", n.h.volume, append(n.namedProc.args("s1", n.base, n.a), scheduleOff...)...)
		d := n.serve(t, v, n.a.nvme)
		d.write(t, 16, block("not-by-the-host!"))
		d.close()
		cleanStop(t, v)
		// This one takes the note away. A version before the note leaves it there.
		if err := os.WriteFile(note, b, 0o600); err != nil {
			t.Fatal(err)
		}
		n.start(t)
		n.ended(t, h, "after a program that does not know the note")
	})
}

// A new build that does not start. Before it has taken the note the
// old one goes on, after that the right has ended and no flushed write is lost.
func TestBlock13Restart_ANewBuildThatFails(t *testing.T) {
	tag := block("flushed-before-n")
	for _, c := range []struct {
		name  string
		fail  func(t *testing.T, n *noted) []string // more arguments
		taken bool
	}{
		{"before the note", func(*testing.T, *noted) []string { return []string{"--no-such-flag"} }, false},
		{"after the note", func(t *testing.T, n *noted) []string {
			ln, err := net.Listen("tcp", n.a.nvme) // its own listener comes after the store
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = ln.Close() })
			return nil
		}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			n := newNoted(t, "")
			h, d := n.first(t)
			d.write(t, 16, tag)
			d.flush(t)
			d.close()
			n.stop(t)
			note := n.note(t)
			t.Run("the new build", func(t *testing.T) { // its end frees the port
				v := n.h.start(t, n.name(), n.h.volume, append(n.args(t), c.fail(t, n)...)...)
				var exit *exec.ExitError
				if err := v.wait(90 * time.Second); !errors.As(err, &exit) {
					t.Fatalf("the new build did not end with an error: %v", err)
				}
				if _, err := os.Lstat(note); (err != nil) != c.taken {
					t.Fatalf("it failed at another place: the note: %v; want it taken: %t", err, c.taken)
				}
			})
			if len(n.files(t)) != 0 && c.taken {
				t.Errorf("a build that never served left the notes %q", n.files(t))
			}
			n.start(t)
			if !c.taken {
				e := n.goesOn(t, h)
				defer e.close()
				if !bytes.Equal(e.read(t, 16, 4096), tag) {
					t.Error("the flushed write is gone")
				}
				return
			}
			n.ended(t, h, "after a build that took the note and failed")
			n.cold(t, h, map[uint64][]byte{16: tag})
		})
	}
}

// A note that is not whole is none; one that cannot be taken away ends
// the start.
func TestBlock13Restart_ABadNote(t *testing.T) {
	for name, damage := range map[string]func([]byte) []byte{
		"empty":        func([]byte) []byte { return nil },
		"half":         func(b []byte) []byte { return b[:len(b)/2] },
		"not a note":   func([]byte) []byte { return []byte("{}") },
		"another copy": func(b []byte) []byte { return flipHex(b) },
		"with a tail":  func(b []byte) []byte { return append(bytes.Clone(b), "{}"...) },
	} {
		t.Run(name, func(t *testing.T) {
			n := newNoted(t, "")
			h, c := n.first(t)
			c.close()
			n.stop(t)
			note := n.note(t)
			b, err := os.ReadFile(note)
			if err != nil {
				t.Fatal(err)
			}
			bad := damage(b)
			if bytes.Equal(b, bad) {
				t.Fatal("the note was not damaged")
			}
			if err := os.WriteFile(note, bad, 0o600); err != nil {
				t.Fatal(err)
			}
			n.start(t)
			n.ended(t, h, "with a damaged note")
		})
	}
	t.Run("it cannot be taken away", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Fatal("run it as another user than root: the mode of the directory must hold")
		}
		n := newNoted(t, "")
		h, c := n.first(t)
		c.close()
		n.stop(t)
		dir := filepath.Dir(n.note(t))
		if err := os.Chmod(dir, 0o500); err != nil {
			t.Fatal(err)
		}
		defer os.Chmod(dir, 0o700)
		v := n.h.start(t, n.name(), n.h.volume, n.args(t)...)
		if err := v.wait(90 * time.Second); err == nil {
			t.Error("the start ended without an error; want it refused")
		}
		if err := os.Chmod(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		n.start(t)
		n.goesOn(t, h).close()
	})
}

// flipHex changes the first long run of hex digits: the name of the copy.
func flipHex(b []byte) []byte {
	b = bytes.Clone(b)
	run := 0
	for i, c := range b {
		if !strings.ContainsRune("0123456789abcdef", rune(c)) {
			run = 0
			continue
		}
		if run++; run == 16 {
			b[i] ^= 1 // still a hex digit for each but '9', 'a' and 'f'
			if !strings.ContainsRune("0123456789abcdef", rune(b[i])) {
				b[i] = '0'
			}
			break
		}
	}
	return b
}

// With a login the secret is in the note and nowhere else.
func TestBlock13Restart_TheSecretIsOnlyInTheNote(t *testing.T) {
	n := newNoted(t, "", "--nvme-login")
	n.start(t)
	r := n.attach(t, n.a, "none", "vm-a")
	var secret struct {
		Text string `json:"dhchapSecret"`
	}
	decode(t, r.body, &secret)
	parts := strings.Split(secret.Text, ":")
	if len(parts) < 3 {
		t.Fatalf("the attach gave no secret: %d", r.status)
	}
	raw, err := base64.StdEncoding.DecodeString(parts[2])
	if err != nil || len(raw) != 36 {
		t.Fatalf("the secret has %d bytes, %v; want 32 and a checksum", len(raw), err)
	}
	raw = raw[:32]
	holds := func(b []byte) bool {
		for _, s := range []string{string(raw), hex.EncodeToString(raw), strings.ToUpper(hex.EncodeToString(raw)), base64.StdEncoding.EncodeToString(raw)[:42], parts[2][:42]} {
			if bytes.Contains(b, []byte(s)) {
				return true
			}
		}
		return false
	}
	n.stop(t)
	note := n.note(t)
	b, err := os.ReadFile(note)
	if err != nil || !holds(b) {
		t.Errorf("the note does not hold the secret (%v)", err)
	}
	for path, want := range map[string]fs.FileMode{note: 0o600, filepath.Dir(note): 0o700} {
		if s, err := os.Stat(path); err != nil || s.Mode().Perm() != want {
			t.Errorf("%s: %v, %v; want mode %o", path, s.Mode(), err, want)
		}
	}
	n.start(t)
	n.said(t, noteTaken)
	n.mustShow(t, n.a, r.Right, "open")
	if err := filepath.WalkDir(n.h.dir, func(path string, e fs.DirEntry, err error) error {
		if err != nil || !e.Type().IsRegular() {
			return err
		}
		b, err := os.ReadFile(path)
		if holds(b) {
			t.Errorf("%s holds the secret", path)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if holds(n.recordBytes(t)) {
		t.Error("the record holds the secret")
	}
	for _, page := range []string{"/status", "/status/chunk", "/status/nvme", "/status/guests", "/status/durable", "/metrics"} {
		if holds([]byte(httpText(t, "http://"+n.a.status+page+"?volume=n1"))) {
			t.Errorf("%s holds the secret", page)
		}
	}
	if holds([]byte(strings.Join(n.texts, "\n"))) {
		t.Error("an answer that is not an attach holds the secret")
	}
	n.requireNoNames(t, n.a.status)
}

func decode(t *testing.T, text string, v any) {
	t.Helper()
	if err := json.Unmarshal([]byte(text), v); err != nil {
		t.Fatal(err)
	}
}

func httpText(t *testing.T, url string) string {
	t.Helper()
	r, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	b, err := io.ReadAll(r.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
