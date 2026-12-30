//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// A VOLUME'S PROCESS THAT IS STARTED FOR ONE NUMBER OF A WISH. The node
// manager writes what it wants of a volume into a file; the process serves
// only while that file still has its number and says "run". A guard on a
// memory file system stays behind a process that did not close its local
// store: that volume is not opened again before the server was rebooted. By
// itself such a start can only restart, never claim, restore or create.
//
// Real XFS, the real binaries, a real filer, as the tests of the data disk:
// root only, on a disposable host, SWBLOCK_DISK_MARK_ROW=1.

const guardPlace = "/run/sw-block/guard"

// wished is one named volume on a data disk, with its wish file.
type wished struct {
	d *dataDisk
	p *namedProc
	a bvAddrs

	unitWrites []string // what its unit may write beside the locks and the guards; nil: the disk
	unitFirst  []string // a command that runs the volume's in the same unit

	opener int // atOpen: the process whose opening is held
}

func newWished(t *testing.T) *wished {
	t.Helper()
	d := newDataDisk(t)
	return wishedOn(t, d, newNamedProc(t))
}

func newWishedWithFaults(t *testing.T) (*wished, *faultFiler) {
	t.Helper()
	d := newDataDisk(t)
	p, f := newNamedProcWithFaults(t)
	return wishedOn(t, d, p), f
}

func wishedOn(t *testing.T, d *dataDisk, p *namedProc) *wished {
	t.Helper()
	for _, dir := range []string{guardPlace, holdPlace, filepath.Join(d.at, "wish")} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	w := &wished{d: d, p: p, a: p.own()}
	t.Cleanup(func() { w.reboot(t) })
	return w
}

func (w *wished) file() string  { return filepath.Join(w.d.at, "wish", w.p.id.String()+".json") }
func (w *wished) guard() string { return filepath.Join(guardPlace, w.p.id.String()) }

// args are the volume's arguments as the wish holds them: no position.
func (w *wished) args(server string) []string {
	args := w.p.args(server, w.d.root(), w.a, scheduleOff...)
	i := slices.Index(args, "--at")
	return slices.Delete(args, i, i+2)
}

// first is the position on the command line of a call's own first start.
func (w *wished) first() []string { return []string{"--at", w.p.at} }

func (w *wished) wish(t *testing.T, n uint64, want string, args []string) {
	t.Helper()
	b, err := json.Marshal(map[string]any{"n": n, "want": want, "args": args})
	if err == nil {
		err = w.put(string(b))
	}
	if err != nil {
		t.Fatal(err)
	}
}

// put gives the wish file new content as the manager does: another file,
// synced, then renamed.
func (w *wished) put(content string) error {
	f, err := os.Create(w.file() + ".new")
	if err != nil {
		return err
	}
	_, err = f.WriteString(content)
	if err = errors.Join(err, f.Sync(), f.Close()); err != nil {
		return err
	}
	return os.Rename(w.file()+".new", w.file())
}

// start starts the process for number n; direct is what the manager adds on
// the command line for a call's own work.
func (w *wished) start(t *testing.T, name string, n uint64, direct ...string) *daemon {
	t.Helper()
	return w.p.h.start(t, name, w.p.h.volume, w.command(t, w.args("s1"), n, direct...)...)
}

// command is the command line for number n. A process that knows no wish gets
// args, those of the wish, directly, as its unit would: the test is red in any
// case and shows what it does.
func (w *wished) command(t *testing.T, args []string, n uint64, direct ...string) []string {
	t.Helper()
	usage, _ := exec.Command(w.p.h.volume, "-h").CombinedOutput() // the usage goes with a non-zero exit
	if !bytes.Contains(usage, []byte("-durable-root")) {
		t.Fatalf("%s -h does not list its flags: %s", w.p.h.volume, usage)
	}
	disk := w.d.flags(t, w.p.h.volume)
	if !bytes.Contains(usage, []byte("-wish-number")) {
		t.Error("this process has no --wish: started without it, to show what it does")
		if len(direct) == 0 {
			direct = w.first()
		}
		return slices.Concat(args, disk, direct)
	}
	return slices.Concat([]string{"--wish", w.file(), "--wish-number", fmt.Sprint(n)}, disk, direct)
}

// byHand starts the volume as in 1.2, without a wish.
func (w *wished) byHand(t *testing.T, name string) *daemon {
	t.Helper()
	return w.p.h.start(t, name, w.p.h.volume, slices.Concat(w.args("s1"), w.d.flags(t, w.p.h.volume), w.first())...)
}

// reboot is what a reboot does to the guard: its place is in memory.
func (w *wished) reboot(t *testing.T) {
	t.Helper()
	if err := os.Remove(w.guard()); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Error(err)
	}
}

func (w *wished) requireGuard(t *testing.T, want bool, when string) {
	t.Helper()
	_, err := os.Lstat(w.guard())
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if (err == nil) != want {
		t.Errorf("%s: there is a guard: %t; want %t", when, err == nil, want)
	}
}

// files lists what lies on the data disk beside the wishes and the record of the
// volume's last exit: a refused start may leave that one, and no start reads it.
func (w *wished) files(t *testing.T) []string {
	t.Helper()
	digest := sha256.Sum256([]byte("n1"))
	lastExit := "volumes/.last-exit-" + hex.EncodeToString(digest[:16]) + ".json"
	return slices.DeleteFunc(w.d.made(t), func(name string) bool {
		return name == "wish" || strings.HasPrefix(name, "wish/") || name == lastExit
	})
}

// requireRefused: v ended with code for reason, opened nothing, and left the
// files, the record and the guard as they were.
func (w *wished) requireRefused(t *testing.T, v *daemon, code int, reason string, files []string, record []byte, guard bool) {
	t.Helper()
	w.p.requireNotOpened(t, v, w.a.nvme, code, func() []string { return w.files(t) }, files, record)
	if !v.has("reason=" + reason + " ") {
		t.Errorf("the start was not refused as %s: %s", reason, v.line("blockvolume: exiting status="))
	}
	w.requireGuard(t, guard, "after the refused start")
}

// serveAndWrite waits until v serves, writes one block and flushes it.
func (w *wished) serveAndWrite(t *testing.T, v *daemon, lba uint64, block []byte) {
	t.Helper()
	c := w.p.serve(t, v, w.a.nvme)
	c.write(t, lba, block)
	c.flush(t)
	c.close()
	w.requireGuard(t, true, "while the volume serves")
}

func (w *wished) requireServes(t *testing.T, v *daemon, lba uint64, block []byte) {
	t.Helper()
	c := w.p.serve(t, v, w.a.nvme)
	defer c.close()
	if got := c.read(t, lba, len(block)); !bytes.Equal(got, block) {
		t.Fatal("the volume serves, but the acknowledged block does not read back")
	}
}

// fill is one block of 4096 bytes; a shorter one would leave the target waiting for the rest.
func fill(s string) []byte {
	if 4096%len(s) != 0 {
		panic(fmt.Sprintf("%q does not fill a block", s))
	}
	return bytes.Repeat([]byte(s), 4096/len(s))
}

// The wish does not say that this process shall run. Each start has the
// right position on its command line: only the wish can keep it from serving.
func TestBlock13Wish_ItDoesNotSayRunForThisNumber(t *testing.T) {
	const big = 1<<53 + 1 // two numbers that are one number as a float
	for _, c := range []struct {
		name   string
		n      uint64 // the start's
		code   int
		reason string
		put    func(t *testing.T, w *wished)
	}{
		{"a higher number", 1, 78, "wish_changed", func(t *testing.T, w *wished) { w.wish(t, 2, "run", w.args("s1")) }},
		{"a lower number", 2, 78, "wish_changed", func(t *testing.T, w *wished) { w.wish(t, 1, "run", w.args("s1")) }},
		{"a large number one apart", big - 1, 78, "wish_changed", func(t *testing.T, w *wished) { w.wish(t, big, "run", w.args("s1")) }},
		{"stopped", 1, 78, "wish_changed", func(t *testing.T, w *wished) { w.wish(t, 1, "stopped", w.args("s1")) }},
		{"missing", 1, 75, "wish_unknown", func(*testing.T, *wished) {}},
		{"a read error", 1, 75, "wish_unknown", func(t *testing.T, w *wished) {
			w.wish(t, 1, "run", w.args("s1"))
			w.d.failReads(t, w.file())
		}},
		{"cut short", 1, 78, "wish_not_understood", func(t *testing.T, w *wished) { w.raw(t, `{"n":1,"want":"run","args":[`) }},
		{"an unknown field", 1, 78, "wish_not_understood", func(t *testing.T, w *wished) { w.edit(t, "later", true) }},
		{"an unknown want", 1, 78, "wish_not_understood", func(t *testing.T, w *wished) { w.edit(t, "want", "asleep") }},
		{"no number", 1, 78, "wish_not_understood", func(t *testing.T, w *wished) { w.edit(t, "n", nil) }},
		{"a number with a fraction", 1, 78, "wish_not_understood", func(t *testing.T, w *wished) { w.edit(t, "n", 1.5) }},
		{"a position among the arguments", 1, 78, "wish_not_understood", func(t *testing.T, w *wished) { w.wish(t, 1, "run", append(w.args("s1"), w.first()...)) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newWished(t)
			c.put(t, w)
			before := w.p.recordBytes(t)
			w.requireRefused(t, w.start(t, "wish", c.n, w.first()...), c.code, c.reason, nil, before, false)
		})
	}
}

func (w *wished) raw(t *testing.T, content string) {
	t.Helper()
	if err := w.put(content); err != nil {
		t.Fatal(err)
	}
}

// edit writes a good wish with one field changed, or taken out (nil).
func (w *wished) edit(t *testing.T, field string, v any) {
	t.Helper()
	m := map[string]any{"n": 1, "want": "run", "args": w.args("s1")}
	if m[field] = v; v == nil {
		delete(m, field)
	}
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	w.raw(t, string(b))
}

// The file has the name of another volume than its arguments.
func TestBlock13Wish_TheFileOfAnotherVolume(t *testing.T) {
	w := newWished(t)
	w.wish(t, 1, "run", w.args("s1"))
	own := w.p.id
	other, err := layout.ParseVolumeID(strings.Map(func(r rune) rune { // the same id with other digits
		if r == 'a' {
			return 'b'
		}
		return 'a'
	}, own.String()))
	if err != nil {
		t.Fatal(err)
	}
	from := w.file()
	w.p.id = other
	err = os.Rename(from, w.file())
	before := w.p.recordBytes(t)
	if err != nil {
		t.Fatal(err)
	}
	v := w.start(t, "wish-of-another", 1, w.first()...)
	w.requireRefused(t, v, 78, "wish_not_understood", nil, before, false)
	w.p.id = own
	w.requireGuard(t, false, "after the refused start, under its own id")
}

// atOpen calls at(n) at each opening of file by another process,
// n = 1 for the first, before that opening is answered: the reader waits. A
// file that at renames into place is watched too. stop returns the number of
// openings.
func (w *wished) atOpen(t *testing.T, file string, at func(n int) error) (stop func() int) {
	t.Helper()
	fd, err := unix.FanotifyInit(unix.FAN_CLASS_CONTENT|unix.FAN_CLOEXEC|unix.FAN_NONBLOCK, unix.O_RDONLY|unix.O_LARGEFILE)
	if err != nil {
		t.Fatalf("fanotify: %v", err)
	}
	mask := uint64(unix.FAN_OPEN_PERM)
	if st, err := os.Stat(file); err == nil && st.IsDir() {
		mask |= unix.FAN_EVENT_ON_CHILD // the files in it, also one that the opening makes
	}
	watch := func() error { return unix.FanotifyMark(fd, unix.FAN_MARK_ADD, mask, unix.AT_FDCWD, file) }
	if err := watch(); err != nil {
		_ = unix.Close(fd)
		t.Fatalf("fanotify: %v", err)
	}
	quit, done := make(chan struct{}), make(chan struct{})
	n, failed := 0, error(nil)
	go func() {
		defer close(done)
		buf := make([]byte, 4096)
		for {
			select {
			case <-quit:
				return
			default:
			}
			if _, err := unix.Poll([]unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}, 100); err != nil && !errors.Is(err, unix.EINTR) {
				failed = errors.Join(failed, err)
				return
			}
			got, err := unix.Read(fd, buf)
			if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EINTR) {
				continue
			}
			if err != nil {
				failed = errors.Join(failed, err)
				return
			}
			for b := buf[:got]; len(b) >= int(unsafe.Sizeof(unix.FanotifyEventMetadata{})); {
				ev := *(*unix.FanotifyEventMetadata)(unsafe.Pointer(&b[0]))
				b = b[ev.Event_len:]
				n++
				w.opener = int(ev.Pid)
				failed = errors.Join(failed, at(n), watch())
				var answer [8]byte
				binary.NativeEndian.PutUint32(answer[:], uint32(ev.Fd))
				binary.NativeEndian.PutUint32(answer[4:], unix.FAN_ALLOW)
				_, err := unix.Write(fd, answer[:])
				failed = errors.Join(failed, err, unix.Close(int(ev.Fd)))
			}
		}
	}()
	stopped := false
	stop = func() int {
		if !stopped {
			stopped = true
			close(quit)
			<-done
			if err := errors.Join(failed, unix.Close(fd)); err != nil {
				t.Errorf("the watch of %s: %v", file, err)
			}
		}
		return n
	}
	t.Cleanup(func() { stop() })
	return stop
}

// The wish changes after the process has read its arguments and before it
// decides. The first opening is held while the new file is put in place: the
// first reading still gets the old one.
func TestBlock13Wish_ItChangesBetweenTheTwoReadings(t *testing.T) {
	for name, change := range map[string]func(w *wished) (n uint64, want, server string){
		"another number":  func(*wished) (uint64, string, string) { return 2, "run", "s1" },
		"stopped":         func(*wished) (uint64, string, string) { return 1, "stopped", "s1" },
		"other arguments": func(*wished) (uint64, string, string) { return 1, "run", "s2" },
	} {
		t.Run(name, func(t *testing.T) {
			w := newWished(t)
			w.wish(t, 1, "run", w.args("s1"))
			n, want, server := change(w)
			next, err := json.Marshal(map[string]any{"n": n, "want": want, "args": w.args(server)})
			if err != nil {
				t.Fatal(err)
			}
			before := w.p.recordBytes(t)
			stop := w.atOpen(t, w.file(), func(n int) error {
				if n > 1 {
					return nil
				}
				return w.put(string(next))
			})
			v := w.start(t, "wish-changes", 1, w.first()...)
			w.requireRefused(t, v, 78, "wish_changed", nil, before, false)
			if got := stop(); got < 2 {
				t.Errorf("the process opened its wish %d times; want 2: for its arguments, and for its decision", got)
			}
		})
	}
}

// The reading that decides comes when the process holds the volume's lock on
// this host, and before it has made anything on the data disk, the volume's
// directory included.
func TestBlock13Wish_TheLastReadingIsUnderTheLock(t *testing.T) {
	w := newWished(t)
	w.wish(t, 1, "run", w.args("s1"))
	type moment struct {
		locked bool
		made   []string
	}
	var at []moment
	stop := w.atOpen(t, w.file(), func(int) error {
		m := moment{made: w.files(t)}
		f, err := os.Open(filepath.Join(w.p.locks, "n1.lock"))
		if err == nil {
			err = unix.Flock(int(f.Fd()), unix.LOCK_SH|unix.LOCK_NB)
			m.locked = errors.Is(err, unix.EWOULDBLOCK)
			_ = f.Close()
		} else if errors.Is(err, os.ErrNotExist) {
			err = nil
		}
		at = append(at, m)
		if m.locked {
			return nil
		}
		return err
	})
	w.serveAndWrite(t, w.start(t, "wish-lock", 1, w.first()...), 1, fill("under-the-lock-!"))
	stop()
	if len(at) < 2 {
		t.Fatalf("the process opened its wish %d times; want 2", len(at))
	}
	if last := at[len(at)-1]; !last.locked || len(last.made) != 0 {
		t.Errorf("at the last opening of the wish the volume's own lock was held: %t, and the data disk held %v; want true and nothing", last.locked, last.made)
	}
}

// kill -9 while serving. The volume stays closed, also for a start by hand,
// until the server is rebooted.
func TestBlock13Guard_AKilledVolumeStaysClosed(t *testing.T) {
	w := newWished(t)
	block := fill("before-the-kill!")
	w.wish(t, 1, "run", w.args("s1"))
	v := w.start(t, "guard-first", 1, w.first()...)
	w.serveAndWrite(t, v, 3, block)
	v.kill(t)
	files, before := w.files(t), w.p.recordBytes(t)

	w.requireRefused(t, w.start(t, "guard-again", 1), 78, "unclean_end", files, before, true)
	w.requireRefused(t, w.byHand(t, "guard-by-hand"), 78, "unclean_end", files, before, true)

	w.reboot(t)
	w.requireServes(t, w.start(t, "guard-rebooted", 1), 3, block)
}

// Killed while it only read its copy: nobody is there to take the guard
// away, so the volume stays closed as after any kill.
func TestBlock13Guard_KilledWhileItOnlyRead(t *testing.T) {
	w := newWished(t)
	block := fill("before-the-read!")
	w.wish(t, 1, "run", w.args("s1"))
	v := w.start(t, "read-first", 1, w.first()...)
	w.serveAndWrite(t, v, 16, block)
	v.term(t, 60*time.Second)
	w.requireGuard(t, false, "after a clean stop")
	files, before := w.files(t), w.p.recordBytes(t)

	started := make(chan *daemon, 1)
	stop := w.atOpen(t, filepath.Join(w.d.root(), w.p.id.String(), "n1.bin"), func(n int) error {
		if n > 1 {
			return errors.New("the store was opened again after the kill")
		}
		v := <-started
		if err := v.proc.Kill(); err != nil {
			return err
		}
		select {
		case <-v.done:
			return nil
		case <-time.After(30 * time.Second):
			return errors.New("the killed process did not end")
		}
	})
	v = w.start(t, "read-killed", 1)
	started <- v
	exited(t, v, 120*time.Second, "the process that is killed at its first look at the store")
	if n := stop(); n != 1 {
		t.Fatalf("the store was opened %d times; want 1", n)
	}
	w.requireGuard(t, true, "after the kill")
	w.requireRefused(t, w.start(t, "read-again", 1), 78, "unclean_end", files, before, true)
	w.reboot(t)
	w.requireServes(t, w.start(t, "read-rebooted", 1), 16, block)
}

// The guard's place cannot be written: nobody could see a later kill.
func TestBlock13Guard_ItsPlaceCannotBeWritten(t *testing.T) {
	w := newWished(t)
	w.wish(t, 1, "run", w.args("s1"))
	if err := unix.Mount("tmpfs", guardPlace, "tmpfs", unix.MS_RDONLY, ""); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := unix.Unmount(guardPlace, 0); err != nil {
			t.Error(err)
		}
	})
	before := w.p.recordBytes(t)
	w.requireRefused(t, w.start(t, "guard-read-only", 1, w.first()...), 75, "guard_unknown", nil, before, false)
}

// After a clean stop the volume opens again, and the record of
// the exit says which run it was.
func TestBlock13Guard_ACleanStopTakesItAway(t *testing.T) {
	w := newWished(t)
	block := fill("before-the-stop!")
	w.wish(t, 7, "run", w.args("s1"))
	v := w.start(t, "stop-first", 7, w.first()...)
	w.serveAndWrite(t, v, 4, block)
	v.term(t, 60*time.Second)
	if v.err != nil {
		t.Fatalf("the clean stop ended with %v; its log ends:\n%s", v.err, v.tail(20))
	}
	w.requireGuard(t, false, "after a clean stop")

	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		t.Fatal(err)
	}
	if run := runOf(t, v); run.WishNumber != 7 || run.BootID != strings.TrimSpace(string(boot)) {
		t.Errorf("the exit record names number %d and boot %q; want 7 and %q", run.WishNumber, run.BootID, strings.TrimSpace(string(boot)))
	}
	w.requireServes(t, w.start(t, "stop-again", 7), 4, block)
}

// exitRun is what the record of an exit says about which run it was.
type exitRun struct {
	WishNumber   uint64 `json:"wish_number"`
	BootID       string `json:"boot_id"`
	InvocationID string `json:"invocation_id"`
}

func runOf(t *testing.T, v *daemon) exitRun {
	t.Helper()
	var rec struct {
		Facts exitRun `json:"facts"`
	}
	_, text, _ := strings.Cut(v.line("blockvolume: exiting status="), "record=")
	if err := json.Unmarshal([]byte(text), &rec); err != nil {
		t.Errorf("the exit record does not decode: %v: %q", err, text)
	}
	return rec.Facts
}

// forUnits gives the volume's files to the user of its units and returns the
// arguments for them. The guard's place is made by nobody's unit: a
// RuntimeDirectory= would go with its unit, and so with a killed process.
func (w *wished) forUnits(t *testing.T) []string {
	t.Helper()
	places := []string{durable.HostVolumeLockDir, guardPlace, holdPlace}
	for _, dir := range places {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(filepath.Dir(guardPlace), 0o755); err != nil { // as the shipped tmpfiles entry has it: the unit's user goes through it
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Dir(holdPlace), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { runTool(t, "chown", slices.Concat([]string{"-R", "root:root"}, places)...) })
	runTool(t, "chown", slices.Concat([]string{"-R", "daemon:daemon", w.d.at, filepath.Join(filepath.Dir(w.d.at), "state")}, places)...)
	for dir := filepath.Dir(w.d.at); dir != filepath.Clean(os.TempDir()); dir = filepath.Dir(dir) { // the test's own directories
		if err := os.Chmod(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	args := w.args("s1")
	i := slices.Index(args, "--volume-lock-dir-test-only") // refused in a unit: the product's own place is used
	return slices.Delete(args, i, i+2)
}

// inUnit starts number 1 as a unit with the settings of the shipped ones; of
// the host's files it may write only the disk, the locks and the guards.
func (w *wished) inUnit(t *testing.T, name string, args []string, direct ...string) (*daemon, string) {
	t.Helper()
	return w.inUnitAt(t, name, args, 1, direct...)
}

func (w *wished) inUnitAt(t *testing.T, name string, args []string, number uint64, direct ...string) (*daemon, string) {
	t.Helper()
	unit := fmt.Sprintf("sw-wish-%d-%s", os.Getpid(), name)
	writes := w.unitWrites
	if writes == nil {
		writes = []string{w.d.at}
	}
	run := []string{"--unit=" + unit, "--quiet", "--collect", "--wait", "--pipe"}
	for _, p := range []string{"User=daemon", "Group=daemon", "NoNewPrivileges=true", "ProtectSystem=strict", "ProtectHome=true", "PrivateTmp=true",
		"PrivateDevices=true", "ProtectKernelTunables=true", "ProtectKernelModules=true", "ProtectControlGroups=true", "RestrictSUIDSGID=true",
		"ReadWritePaths=" + strings.Join(append([]string{durable.HostVolumeLockDir, guardPlace, holdPlace}, writes...), " ")} {
		run = append(run, "-p", p)
	}
	t.Cleanup(func() { _ = exec.Command("systemctl", "stop", unit).Run() }) // gone already after a good run
	return w.p.h.start(t, unit, "systemd-run", slices.Concat(run, w.unitFirst, []string{w.p.h.volume}, w.command(t, args, number, direct...))...), unit
}

// In such a unit: a kill, and a disk that failed before a stop, leave
// the guard, and the end of the unit does not take it away. The clean stop is
// in the next test.
func TestBlock13Guard_StaysAfterAnUncleanEndOfAUnit(t *testing.T) {
	block := fill("written-in-unit!")
	for _, how := range []string{"killed", "failed-disk"} {
		t.Run(how, func(t *testing.T) {
			w := newWished(t)
			fail, heal := w.d.throughMapping(t)
			args := w.forUnits(t)
			w.wish(t, 1, "run", args)
			runTool(t, "chown", "daemon:daemon", w.file())
			v, unit := w.inUnit(t, how, args, w.first()...)
			w.serveAndWrite(t, v, 17, block)
			if how == "killed" {
				runTool(t, "systemctl", "kill", "--kill-whom=main", "-s", "KILL", unit) // the unit has no other process
			} else {
				w.failUnder(t, v, fail)
				_ = exec.Command("systemctl", "stop", unit).Run() // it may have ended by itself
			}
			t.Logf("the unit ended with %d", exited(t, v, 120*time.Second, "the unit"))
			if how == "failed-disk" {
				heal()
			}
			w.requireGuard(t, true, "after the unit's end")
			files, before := w.files(t), w.p.recordBytes(t)
			again, _ := w.inUnit(t, how+"-again", args)
			w.requireRefused(t, again, 78, "unclean_end", files, before, true)
			if how == "killed" {
				w.reboot(t)
				back, _ := w.inUnit(t, how+"-rebooted", args)
				w.requireServes(t, back, 17, block)
			}
		})
	}
}

// failUnder makes the disk fail under the serving v: the guest is told.
func (w *wished) failUnder(t *testing.T, v *daemon, fail func()) {
	t.Helper()
	c := w.p.serve(t, v, w.a.nvme)
	defer c.close()
	fail()
	err := errors.Join(c.tryWrite(7, fill("after-the-error!")), c.tryFlush())
	if err == nil {
		t.Fatal("the control: a write and a flush on the failed disk were answered as good")
	}
	t.Logf("the guest's answer: %v", err)
}

// Two runs under one number, each a unit of the service manager. The
// record of each exit has the id that the service manager gave to that run.
func TestBlock13Exit_ItNamesTheRunOfItsUnit(t *testing.T) {
	w := newWished(t)
	args := w.forUnits(t)
	w.wish(t, 1, "run", args)
	seen := map[string]bool{}
	for run := range 2 {
		var direct []string
		if run == 0 {
			direct = w.first()
		}
		v, unit := w.inUnit(t, fmt.Sprint("run", run), args, direct...)
		runUser := runTool(t, "systemctl", "show", "-p", "User", "--value", unit)
		if runUser != "daemon" {
			t.Fatalf("the control: the unit runs as %q", runUser)
		}
		w.serveAndWrite(t, v, 15, fill("run-of-its-unit!"))
		id := runTool(t, "systemctl", "show", "-p", "InvocationID", "--value", unit)
		runTool(t, "systemctl", "stop", unit)
		if code := exited(t, v, 60*time.Second, "the stopped unit"); code != 0 {
			t.Fatalf("the clean stop of the unit ended with %d; its log ends:\n%s", code, v.tail(20))
		}
		if got := runOf(t, v); got.WishNumber != 1 || id == "" || got.InvocationID != id {
			t.Errorf("the exit record names number %d and invocation %q; want 1 and %q", got.WishNumber, got.InvocationID, id)
		}
		seen[id] = true
	}
	if len(seen) != 2 {
		t.Fatalf("the control: two runs have the ids %v", seen)
	}
}

// With a wish the command line takes only the disk and the position of
// a call's own work. A second value for anything else is refused.
func TestBlock13Wish_OtherFlagsBesideItAreRefused(t *testing.T) {
	for _, extra := range [][]string{{"--server-id", "s9"}, {"--chunk-snapshot-schedule", "off"}, {"--named-volume", "n1"}} {
		t.Run(strings.TrimLeft(extra[0], "-"), func(t *testing.T) {
			w := newWished(t)
			w.wish(t, 1, "run", w.args("s1"))
			before := w.p.recordBytes(t)
			v := w.start(t, "wish-and-flag", 1, slices.Concat(w.first(), extra)...)
			w.requireRefused(t, v, 2, "invalid_arguments", nil, before, false)
		})
	}
}

// The opening write is refused, so the process ends although its local
// store was open. It closed that store: the next start opens.
func TestBlock13Guard_ARefusedOpeningTakesItAway(t *testing.T) {
	w, f := newWishedWithFaults(t)
	w.wish(t, 1, "run", w.args("s1"))
	f.arm(faultRefuseNotFound)
	v := w.start(t, "opening-refused", 1, w.first()...)
	if code := exited(t, v, 120*time.Second, "the start whose opening write is refused"); code != 75 || !v.has("opening_stopped") {
		t.Fatalf("the refused opening write ended the start with %d; want 75 opening_stopped; the front saw %v; its log ends:\n%s", code, f.log(), v.tail(20))
	}
	w.requireGuard(t, false, "after a refused opening")
	w.serveAndWrite(t, w.start(t, "opening-again", 1, w.first()...), 5, fill("opened-again-ok!"))
}

// The disk fails under a serving volume, then the process ends by itself or
// by a stop. What it had told the guest is not known to be on the disk: the
// volume stays closed, although the disk works again.
func TestBlock13Guard_ASyncErrorLeavesIt(t *testing.T) {
	w := newWished(t)
	fail, heal := w.d.throughMapping(t)
	w.wish(t, 1, "run", w.args("s1"))
	v := w.start(t, "sync-error", 1, w.first()...)
	w.serveAndWrite(t, v, 6, fill("before-the-error"))
	w.failUnder(t, v, fail)
	select {
	case <-v.done:
	default:
		if err := v.proc.Signal(syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) {
			t.Fatal(err)
		}
	}
	t.Logf("the process ended with %d", exited(t, v, 120*time.Second, "the volume on the failed disk"))
	heal()
	w.requireGuard(t, true, "after a sync error")
	files, before := w.files(t), w.p.recordBytes(t)
	w.requireRefused(t, w.start(t, "sync-error-again", 1), 78, "unclean_end", files, before, true)
}

// throughMapping mounts the disk again through a mapping: fail makes every
// access an error; heal makes it work again and mounts it anew.
func (d *dataDisk) throughMapping(t *testing.T) (fail, heal func()) {
	t.Helper()
	d.unmount(t)
	loop, mapping := d.loop, "swb-guard-"+filepath.Base(d.loop)
	good := "0 " + runTool(t, "blockdev", "--getsz", loop) + " linear " + loop + " 0"
	bad := strings.Split(good, " linear ")[0] + " error"
	load := func(table string) {
		runTool(t, "dmsetup", "suspend", mapping)
		runTool(t, "dmsetup", "load", mapping, "--table", table)
		runTool(t, "dmsetup", "resume", mapping)
	}
	runTool(t, "dmsetup", "create", mapping, "--table", good)
	d.loop = "/dev/mapper/" + mapping
	t.Cleanup(func() {
		for d.mounted(t) {
			d.unmount(t)
		}
		runTool(t, "dmsetup", "remove", mapping)
		d.loop = loop
	})
	d.mount(t)
	return func() { load(bad) }, func() {
		d.unmount(t) // before the table: the failed file system is not used again
		load(good)
		d.mount(t)
	}
}

// No position on the command line: the start can only restart. Everything
// but a live record of this holder with its copy here is refused.
func TestBlock13Wish_WithoutAPositionItOnlyRestarts(t *testing.T) {
	block := fill("live-and-ours-ok")
	live := func(t *testing.T, w *wished) {
		w.wish(t, 1, "run", w.args("s1"))
		v := w.start(t, "restart-first", 1, w.first()...)
		w.serveAndWrite(t, v, 8, block)
		v.term(t, 60*time.Second)
	}
	refused := func(t *testing.T, w *wished) {
		files, before := w.files(t), w.p.recordBytes(t)
		w.requireRefused(t, w.start(t, "restart-only", 1), 78, "named_open_refused", files, before, false)
	}
	t.Run("detached at exactly the old position", func(t *testing.T) {
		w := newWished(t)
		if rec := w.p.record(t); rec.State != layout.StateDetached || rec.Gen != 1 {
			t.Fatalf("the new volume is %s at generation %d; want detached at 1", layout.StateName(rec.State), rec.Gen)
		}
		w.wish(t, 1, "run", w.args("s1"))
		refused(t, w)
	})
	t.Run("live and no copy here", func(t *testing.T) {
		w := newWished(t)
		live(t, w)
		if err := os.Rename(filepath.Join(w.d.root(), w.p.id.String()), filepath.Join(w.d.at, "aside")); err != nil {
			t.Fatal(err)
		}
		refused(t, w)
	})
	t.Run("live and a directory without a store", func(t *testing.T) {
		w := newWished(t)
		live(t, w)
		dir := filepath.Join(w.d.root(), w.p.id.String())
		if err := errors.Join(os.Rename(dir, filepath.Join(w.d.at, "aside")), os.Mkdir(dir, 0o700)); err != nil {
			t.Fatal(err)
		}
		refused(t, w)
	})
	t.Run("live with another holder", func(t *testing.T) {
		w := newWished(t)
		live(t, w)
		w.wish(t, 1, "run", w.args("s2"))
		refused(t, w)
	})
	t.Run("live and ours", func(t *testing.T) {
		w := newWished(t)
		live(t, w)
		w.requireServes(t, w.start(t, "restart-ours", 1), 8, block)
	})
}

// The first claim landed, but the process was killed before it had the
// answer, so its copy is not marked. After a reboot a restart serves.
func TestBlock13Wish_KilledAfterItsClaimLanded(t *testing.T) {
	w, f := newWishedWithFaults(t)
	w.wish(t, 1, "run", w.args("s1"))
	f.arm(faultApplyLoseReply)
	v := w.start(t, "claim-landed", 1, w.first()...)
	poll(t, 90*time.Second, "the claim did not land", func() bool {
		select {
		case <-v.done:
			t.Fatalf("the process ended before it was killed (%v); its log ends:\n%s", v.err, v.tail(20))
		default:
		}
		return w.p.record(t).State == layout.StateLive
	})
	v.kill(t)
	if c, err := dialNVMeErr(w.a.nvme, plannedHandoffNQN); err == nil {
		c.close()
		t.Fatal("the port still answers after the kill")
	}
	for _, l := range headWritesOf(t, v, w.p.id) {
		if strings.Contains(l, "level=INFO") {
			t.Fatalf("the process had the answer of its claim, this is not the case of the test: %s", l)
		}
	}
	w.requireGuard(t, true, "after the kill")
	epoch := w.p.record(t).Epoch
	w.reboot(t)
	w.serveAndWrite(t, w.start(t, "claim-restart", 1), 9, fill("claimed-and-back"))
	if now := w.p.record(t).Epoch; now != epoch {
		t.Errorf("the epoch went from %d to %d; want the same: a restart is no second claim", epoch, now)
	}
}

// protection is the status's answer to: may this server go away now?
type protection struct {
	Covered *bool
	Since   *time.Time // nil: unknown
	Bytes   *uint64
}

func (w *wished) protection(t *testing.T) protection {
	t.Helper()
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Get("http://" + w.a.status + "/status?volume=n1")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var s map[string]json.RawMessage
	if err := json.NewDecoder(resp.Body).Decode(&s); err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("status: %d, %v", resp.StatusCode, err)
	}
	var out protection
	for name, to := range map[string]any{"covered": &out.Covered, "unprotectedSince": &out.Since, "unprotectedBytes": &out.Bytes} {
		if s[name] == nil {
			t.Fatalf("the status does not show %s", name)
		}
		if err := json.Unmarshal(s[name], to); err != nil {
			t.Fatalf("%s: %v: %s", name, err, s[name])
		}
	}
	if out.Covered == nil || out.Bytes == nil {
		t.Fatalf("covered and unprotectedBytes are never null: %s, %s", s["covered"], s["unprotectedBytes"])
	}
	return out
}

func (w *wished) cutArgs(t *testing.T, v *daemon, timeout string) []string {
	return []string{"ops", "chunk", "cut", "--volume", "n1", "--status-addr", w.a.status, "--at", startIncarnation(t, v), "--timeout", timeout}
}

func (w *wished) cut(t *testing.T, v *daemon, timeout string) int {
	t.Helper()
	_, _, code := w.p.env.h.cutRetryingBusy(t, w.cutArgs(t, v, timeout)...)
	return code
}

// cutFails asks for a checkpoint that must not succeed: it is answered with an
// error, or not at all within a minute.
func (w *wished) cutFails(t *testing.T, v *daemon) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	out, _, code, err := w.p.env.h.runCtx(ctx, t, w.cutArgs(t, v, "30s")...)
	if err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the checkpoint's command did not run: %v", err)
	}
	if code == 0 {
		t.Fatalf("the control: the checkpoint succeeded: %s", out)
	}
	t.Logf("the checkpoint: exit %d, %v: %s", code, err, out)
}

// The three facts, after a checkpoint, after a write, and after a
// checkpoint that failed because the store takes no data.
func TestBlock13Status_ProtectionFollowsTheCheckpoints(t *testing.T) {
	w := newWished(t)
	w.wish(t, 1, "run", w.args("s1"))
	v := w.start(t, "facts", 1, w.first()...)
	began := time.Now()
	w.serveAndWrite(t, v, 10, fill("covered-block-ok"))
	if code := w.cut(t, v, "60s"); code != 0 {
		t.Fatalf("the first checkpoint: exit %d", code)
	}
	cut := w.protection(t)
	if !*cut.Covered || *cut.Bytes != 0 || cut.Since == nil || cut.Since.Before(began.Add(-time.Second)) || cut.Since.After(time.Now()) {
		t.Errorf("after a checkpoint and no write: covered %t, %d bytes, since %v; want true, 0, the time of the checkpoint", *cut.Covered, *cut.Bytes, cut.Since)
	}
	requireLoss := func(when string, least uint64) {
		t.Helper()
		now := w.protection(t)
		if *now.Covered || *now.Bytes < least || now.Since == nil || cut.Since == nil || !now.Since.Equal(*cut.Since) {
			t.Errorf("%s: covered %t, %d bytes, since %v; want false, at least %d, unchanged %v", when, *now.Covered, *now.Bytes, now.Since, least, cut.Since)
		}
	}
	w.serveAndWrite(t, v, 11, fill("not-covered-yet!"))
	requireLoss("after a write", 4096)

	w.p.env.cluster.stopProc(t, "volume")
	w.cutFails(t, v) // the store takes no data
	requireLoss("after a checkpoint that failed", 4096)
	w.p.env.cluster.restartProc(t, "volume")
}

// The checkpoint's commit is sent and not answered.
func TestBlock13Status_AnUnansweredCommitIsNotCovered(t *testing.T) {
	w, f := newWishedWithFaults(t)
	w.wish(t, 1, "run", w.args("s1"))
	v := w.start(t, "facts-commit", 1, w.first()...)
	w.serveAndWrite(t, v, 12, fill("commit-unanswer!"))
	f.armCommit(faultApplyLoseReply)
	f.holdReadsAtFault(true)
	w.cutFails(t, v)
	f.requireFinalCommitAimed(t)
	if now := w.protection(t); *now.Covered {
		t.Errorf("a commit waits for its answer, and the status says covered (%d bytes)", *now.Bytes)
	}
	f.holdReadsAtFault(false)
	f.setHoldReads(false)
}

func (p *faultFiler) holdReadsAtFault(on bool) {
	p.mu.Lock()
	p.holdRdAtFault = on
	p.mu.Unlock()
}

// A restore has just put a base in place. Nothing is unprotected by the
// count of bytes, but this copy has made no checkpoint yet.
func TestBlock13Status_ANewBaseIsNotCovered(t *testing.T) {
	w := newWished(t)
	block := fill("base-of-restore!")
	w.wish(t, 1, "run", w.args("s1"))
	v := w.start(t, "facts-old", 1, w.first()...)
	w.serveAndWrite(t, v, 13, block)
	if code := w.cut(t, v, "60s"); code != 0 {
		t.Fatalf("the checkpoint: exit %d", code)
	}
	v.kill(t)
	rec := w.p.record(t)
	w.reboot(t)
	if err := os.Rename(filepath.Join(w.d.root(), w.p.id.String()), filepath.Join(w.d.at, "aside")); err != nil {
		t.Fatal(err)
	}
	w.wish(t, 2, "run", w.args("s1"))
	v = w.start(t, "facts-restored", 2, "--restore", fmt.Sprintf("%s,%d,%d", w.p.id, rec.Gen, rec.History()), "--restore-from", rec.Holder, "--restore-fenced", "off")
	w.requireServes(t, v, 13, block)
	if now := w.protection(t); *now.Covered || *now.Bytes != 0 || now.Since != nil {
		t.Errorf("before the first checkpoint on a new base: covered %t, %d bytes, since %v; want false although it is 0, and an unknown time", *now.Covered, *now.Bytes, now.Since)
	}
	// A write, so that the checkpoint commits a new image and is not a no-op:
	// the time is that of this copy's own checkpoint.
	w.serveAndWrite(t, v, 14, fill("first-on-the-bas"))
	base, asked := w.p.record(t), time.Now()
	if code := w.cut(t, v, "60s"); code != 0 {
		t.Fatalf("the first checkpoint on the new base: exit %d", code)
	}
	if after := w.p.record(t); after.Position == base.Position || sameRoot(after.Current, base.Current) {
		t.Fatalf("the control: the record shows no new checkpoint: position %d, image %v", after.Position, after.Current)
	}
	if now := w.protection(t); !*now.Covered || now.Since == nil || now.Since.Before(asked) || now.Since.After(time.Now()) {
		t.Errorf("after the first checkpoint on the new base: covered %t, since %v; want true, and a time after %v", *now.Covered, now.Since, asked)
	}
}
