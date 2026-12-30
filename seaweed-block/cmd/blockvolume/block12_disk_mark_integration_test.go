//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// AN EMPTY DISK IS A LOST COPY, NEVER A NEW ONE. A volume's durable root lies
// on a data disk of its own that carries a mark; the volume's process is told
// which disk it is. When that disk is not mounted, the place looks empty: the
// process must create nothing there and leave the record alone.
//
// Real XFS on loop devices, the real binaries, a real filer. Root only, on a
// disposable host: SWBLOCK_DISK_MARK_ROW=1.

const (
	diskID     = "disk-a"
	diskSerial = "serial-a"
	permitNo   = "7301"
	notDisk    = "this is not disk"
)

// dataDisk is one XFS file system on a loop device and the place where it is
// mounted. The place itself is a directory on the system disk.
type dataDisk struct {
	loop, at, permit string
}

func runTool(t *testing.T, name string, args ...string) string {
	t.Helper()
	out, err := exec.Command(name, args...).CombinedOutput()
	if err != nil {
		t.Fatalf("%s %s: %v: %s", name, strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

// newDataDisk makes a file system in a file of the test's own directory,
// mounts it and writes the disk's mark and permit.
func newDataDisk(t *testing.T) *dataDisk {
	t.Helper()
	if os.Getenv("SWBLOCK_DISK_MARK_ROW") != "1" {
		t.Skip("SWBLOCK_DISK_MARK_ROW=1 runs it: root, on a disposable host")
	}
	if os.Geteuid() != 0 {
		t.Fatal("SWBLOCK_DISK_MARK_ROW=1 needs root for the loop device and the mounts")
	}
	dir := t.TempDir()
	image := filepath.Join(dir, "disk.img")
	d := &dataDisk{at: filepath.Join(dir, "data"), permit: filepath.Join(dir, "state", "disks", diskID)}
	for _, p := range []string{d.at, filepath.Dir(d.permit)} {
		if err := os.MkdirAll(p, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	runTool(t, "truncate", "-s", "8G", image) // a server takes the sizes of its volumes from it: twenty, of 256 MiB and a log each
	d.loop = runTool(t, "losetup", "--find", "--show", image)
	t.Cleanup(func() { runTool(t, "losetup", "-d", d.loop) })
	runTool(t, "mkfs.xfs", "-q", "-f", d.loop)
	d.mount(t)
	t.Cleanup(func() {
		for d.mounted(t) {
			d.unmount(t)
		}
	})
	if err := os.Mkdir(d.root(), 0o700); err != nil {
		t.Fatal(err)
	}
	d.write(t, d.mark(), map[string]any{"format": 1, "id": diskID, "server": "s1", "serial": diskSerial, "number": permitNo, "by": "take"})
	d.write(t, d.permit, map[string]any{"format": 1, "id": diskID, "serial": diskSerial, "number": permitNo})
	return d
}

func (d *dataDisk) write(t *testing.T, path string, v map[string]any) {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

func (d *dataDisk) mount(t *testing.T) {
	t.Helper()
	if err := d.mountOn(d.at); err != nil {
		t.Fatal(err)
	}
}

func (d *dataDisk) mountOn(at string) error {
	if err := unix.Mount(d.loop, at, "xfs", 0, ""); err != nil {
		return fmt.Errorf("mount %s at %s: %w", d.loop, at, err)
	}
	return nil
}

func (d *dataDisk) unmount(t *testing.T) {
	t.Helper()
	if err := unix.Unmount(d.at, 0); err != nil {
		t.Fatalf("unmount %s: %v", d.at, err)
	}
}

// mounted: the place is another file system than its parent directory.
func (d *dataDisk) mounted(t *testing.T) bool {
	t.Helper()
	var at, parent unix.Stat_t
	if err := errors.Join(unix.Stat(d.at, &at), unix.Stat(filepath.Dir(d.at), &parent)); err != nil {
		t.Fatal(err)
	}
	return at.Dev != parent.Dev
}

func (d *dataDisk) mark() string { return filepath.Join(d.at, "sw-block-disk.json") }

// root is the volumes' durable root on this disk.
func (d *dataDisk) root() string { return filepath.Join(d.at, "volumes") }

// flags are the arguments that name the disk, for a process that knows them.
// One that does not is started without: the test fails and shows what it does.
func (d *dataDisk) flags(t *testing.T, volume string) []string {
	t.Helper()
	usage, _ := exec.Command(volume, "-h").CombinedOutput() // the usage goes with a non-zero exit
	if !bytes.Contains(usage, []byte("-durable-root")) {
		t.Fatalf("%s -h does not list its flags: %s", volume, usage)
	}
	if !bytes.Contains(usage, []byte("-disk-root")) {
		// Never green: a flag that is missing or renamed is not the rule.
		t.Error("this process has no --disk-root: started without it, to show what it does")
		return nil
	}
	return []string{"--disk-root", d.at, "--disk-permit", d.permit + "," + permitNo}
}

// systemDiskFiles lists what lies in the place while the disk is not mounted.
func (d *dataDisk) systemDiskFiles(t *testing.T) []string {
	t.Helper()
	if d.mounted(t) {
		t.Fatal("the data disk is mounted: this would list the disk, not the place under it")
	}
	return filesBelow(t, d.at)
}

// made lists what lies on the mounted disk beside its mark and the empty
// durable root, which the start needs.
func (d *dataDisk) made(t *testing.T) []string {
	t.Helper()
	return slices.DeleteFunc(filesBelow(t, d.at), func(name string) bool { return name == "volumes" })
}

// filesBelow lists everything below dir except a disk's mark at its top.
func filesBelow(t *testing.T, dir string) []string {
	t.Helper()
	var names []string
	if err := filepath.WalkDir(dir, func(p string, _ fs.DirEntry, err error) error {
		if name := strings.TrimPrefix(p, dir+"/"); err == nil && p != dir && name != "sw-block-disk.json" {
			names = append(names, name)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return names
}

// ended waits until v ends or serves; one that serves is killed.
func ended(t *testing.T, v *daemon, nvme string) (served bool) {
	t.Helper()
	poll(t, 120*time.Second, "the process neither ended nor served", func() bool {
		select {
		case <-v.done:
			return true
		default:
		}
		if c, err := dialNVMeErr(nvme, plannedHandoffNQN); err == nil {
			c.close()
			served = true
		}
		return served
	})
	if served {
		v.kill(t)
	}
	return served
}

// requireRefusedUntouched: v ends with exit 78 and says that this is not the
// disk; nothing was created in the place and the record did not change.
func (p *namedProc) requireRefusedUntouched(t *testing.T, d *dataDisk, v *daemon, nvme string, before []byte) {
	t.Helper()
	served := ended(t, v, nvme)
	files, changed := d.systemDiskFiles(t), !bytes.Equal(p.recordBytes(t), before)
	if served {
		t.Fatalf("the data disk is not mounted and the volume SERVES from the system disk: files there %v; the record changed: %t", files, changed)
	}
	if code := exited(t, v, time.Second, "the start without the data disk"); code != 78 {
		t.Errorf("the start without the data disk ended with %d; want 78; its log ends:\n%s", code, v.tail(20))
	}
	if len(files) != 0 || changed {
		t.Errorf("the refused start left files on the system disk %v; the record changed: %t; want none and unchanged", files, changed)
	}
	detail := exitDetail(t, v)
	if !strings.Contains(detail, notDisk) || !strings.Contains(detail, diskID) {
		t.Errorf("the refusal does not say that this is not disk %s: %s", diskID, detail)
	}
	if strings.Contains(detail, "or recover it") {
		t.Errorf("the refusal advises to recover the volume while its copy may lie on the disk that is not mounted: %s", detail)
	}
}

// The record is Detached and --at is right.
func TestBlock12Disk_NotMountedADetachedVolumeIsNotCreated(t *testing.T) {
	d := newDataDisk(t)
	p := newNamedProc(t)
	a := p.own()
	before := p.recordBytes(t)
	if rec := p.record(t); rec.State != layout.StateDetached {
		t.Fatalf("the new volume's record is %s; want detached", layout.StateName(rec.State))
	}
	args := p.args("s1", d.root(), a, d.flags(t, p.h.volume)...)
	d.unmount(t)
	v := p.h.start(t, "disk-away-detached", p.h.volume, args...)
	p.requireRefusedUntouched(t, d, v, a.nvme, before)
}

// An old mark with the right id, and a durable root, lie under the mount
// point. In a hardened unit the place is bound onto itself and looks like a mount.
func TestBlock12Disk_AnOldMarkUnderTheMountPointIsRefused(t *testing.T) {
	for _, unit := range []bool{false, true} {
		t.Run(fmt.Sprintf("unit=%t", unit), func(t *testing.T) {
			d := newDataDisk(t)
			p := newNamedProc(t)
			a := p.own()
			before := p.recordBytes(t)
			args := append([]string{p.h.volume}, p.args("s1", d.root(), a, d.flags(t, p.h.volume)...)...)
			d.unmount(t)
			d.write(t, d.mark(), map[string]any{"format": 1, "id": diskID, "server": "s1", "serial": diskSerial, "number": permitNo, "by": "take"})
			if err := os.Mkdir(d.root(), 0o700); err != nil {
				t.Fatal(err)
			}
			if unit {
				name := fmt.Sprintf("sw-disk-row-%d", os.Getpid())
				t.Cleanup(func() { _ = exec.Command("systemctl", "stop", name).Run() }) // gone already if it was refused
				args = append([]string{"systemd-run", "--unit=" + name, "--quiet", "--collect", "--wait", "--pipe",
					"-p", "ProtectSystem=strict", "-p", "ReadWritePaths=" + d.at, "-p", "ReadWritePaths=" + p.h.dir, "-p", "ReadWritePaths=" + p.locks,
					"env", "-u", "INVOCATION_ID"}, args...) // with it the test's own lock directory is refused
			}
			v := p.h.start(t, "disk-old-mark", args[0], args[1:]...)
			p.requireNotOpened(t, v, a.nvme, 78, func() []string { return d.made(t) }, nil, before)
			if detail := exitDetail(t, v); !strings.Contains(detail, "not the root of a mounted file system") {
				t.Errorf("the refusal does not say that the disk is not mounted: %s", detail)
			}
		})
	}
}

// The place is a directory inside the mounted disk; the durable root is
// not there.
func TestBlock12Disk_ADirectoryInsideTheDiskOrNoDurableRootIsRefused(t *testing.T) {
	for _, inside := range []bool{true, false} {
		t.Run(fmt.Sprintf("inside=%t", inside), func(t *testing.T) {
			d := newDataDisk(t)
			p := newNamedProc(t)
			a := p.own()
			want, files := "has no directory "+d.root(), []string(nil)
			if inside {
				in := *d // the disk itself is still unmounted at the end
				in.at = filepath.Join(d.at, "inside")
				d = &in
				if err := os.MkdirAll(d.root(), 0o700); err != nil {
					t.Fatal(err)
				}
				d.write(t, d.mark(), map[string]any{"format": 1, "id": diskID, "server": "s1", "serial": diskSerial, "number": permitNo, "by": "take"})
				want, files = "not the root of a mounted file system", []string{"volumes"}
			} else if err := os.Remove(d.root()); err != nil {
				t.Fatal(err)
			}
			before := p.recordBytes(t)
			v := p.h.start(t, "disk-inside", p.h.volume, p.args("s1", d.root(), a, d.flags(t, p.h.volume)...)...)
			p.requireNotOpened(t, v, a.nvme, 78, func() []string { return filesBelow(t, d.at) }, files, before)
			if detail := exitDetail(t, v); !strings.Contains(detail, want) {
				t.Errorf("the refusal does not say %q: %s", want, detail)
			}
		})
	}
}

// The same with a restore of a volume whose holder is gone.
func TestBlock12Disk_NotMountedARestoreIsNotMade(t *testing.T) {
	d := newDataDisk(t)
	p := newNamedProc(t)
	a := p.own()
	holder := p.h.start(t, "disk-holder", p.h.volume, p.args("s1", p.base, a)...)
	c := p.serve(t, holder, a.nvme)
	guestWriteAndCut(t, p, holder, c, a.status, 5)
	c.close()
	holder.kill(t)
	dead, before := p.record(t), p.recordBytes(t)
	if dead.State != layout.StateLive || dead.Holder != "s1/r1" {
		t.Fatalf("after the kill the record is %s held by %q; want live, s1/r1", layout.StateName(dead.State), dead.Holder)
	}
	locks := filepath.Join(p.h.dir, "disk-restore-locks")
	if err := os.Mkdir(locks, 0o700); err != nil {
		t.Fatal(err)
	}
	b := bvAddrs{data: handoffAddress(t), ctrl: handoffAddress(t), status: handoffAddress(t), nvme: handoffAddress(t)}
	args := append(p.restoreArgs("s2", d.root(), locks, b, fmt.Sprintf("%s,%d,%d", p.id, dead.Gen, dead.History()), "s1/r1", "off"), d.flags(t, p.h.volume)...)
	d.unmount(t)
	v := p.h.start(t, "disk-away-restore", p.h.volume, args...)
	p.requireRefusedUntouched(t, d, v, b.nvme, before)
}

// The record is Live and held here. The refusal must not advise to go back
// to the last checkpoint; with the disk mounted again the volume serves, the
// writes after that checkpoint included.
func TestBlock12Disk_NotMountedALiveVolumeWaitsForItsDisk(t *testing.T) {
	d := newDataDisk(t)
	p := newNamedProc(t)
	a := p.own()
	args := append(p.args("s1", d.root(), a, d.flags(t, p.h.volume)...), scheduleOff...)
	v := p.h.start(t, "disk-first", p.h.volume, args...)
	c := p.serve(t, v, a.nvme)
	guestWriteAndCut(t, p, v, c, a.status, 5)
	newer := bytes.Repeat([]byte("after-the-cut-!!"), 4096/16)
	c.write(t, 6, newer)
	c.flush(t)
	c.close()
	v.kill(t)
	before := p.recordBytes(t)
	d.unmount(t)

	away := p.h.start(t, "disk-away-live", p.h.volume, args...)
	p.requireRefusedUntouched(t, d, away, a.nvme, before)

	d.mount(t)
	back := p.h.start(t, "disk-back", p.h.volume, args...)
	c = p.serve(t, back, a.nvme)
	got := c.read(t, 6, len(newer))
	c.close()
	resp, err := http.Get("http://" + a.status + "/status?volume=n1")
	if err != nil {
		t.Fatal(err)
	}
	status, err := io.ReadAll(resp.Body)
	if err = errors.Join(err, resp.Body.Close()); err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("status: %d, %v: %s", resp.StatusCode, err, status)
	}
	back.kill(t) // before the disk is unmounted
	if bytes.Contains(status, []byte("/proc/self/fd")) {
		t.Errorf("the status shows a path that means nothing outside the process: %s", status)
	}
	if !back.has("the volume's directory " + filepath.Join(d.root(), p.id.String()) + " is held as /proc/self/fd/") {
		t.Errorf("the log does not name the volume's directory; it ends:\n%s", back.tail(20))
	}
	if !bytes.Equal(got, newer) {
		t.Fatal("with its disk mounted again the volume does not read back the write after the last checkpoint")
	}
}

// requireNotOpened: the process v refused: it never served, ended with code,
// left files (what look lists) as they were and did not change the record.
func (p *namedProc) requireNotOpened(t *testing.T, v *daemon, nvme string, code int, look func() []string, files []string, record []byte) {
	t.Helper()
	served := ended(t, v, nvme)
	now, changed := look(), !bytes.Equal(p.recordBytes(t), record)
	if served {
		t.Fatalf("not refused: the volume SERVES; files %v (before: %v); the record changed: %t", now, files, changed)
	}
	if got := exited(t, v, time.Second, "the refused start"); got != code {
		t.Errorf("the start ended with %d; want %d; its log ends:\n%s", got, code, v.tail(20))
	}
	if strings.Join(now, "\n") != strings.Join(files, "\n") || changed {
		t.Errorf("the refused start left files %v; before: %v; the record changed: %t", now, files, changed)
	}
}

// What is mounted is not the disk that the start names.
func TestBlock12Disk_AnotherMarkIsRefused(t *testing.T) {
	for name, mark := range map[string]map[string]any{
		"another disk":      {"format": 1, "id": "disk-b", "server": "s1", "serial": diskSerial, "number": permitNo, "by": "take"},
		"an unknown format": {"format": 2, "id": diskID, "server": "s1", "serial": diskSerial, "number": permitNo, "by": "take"},
		"no mark":           nil,
	} {
		t.Run(name, func(t *testing.T) {
			d := newDataDisk(t)
			p := newNamedProc(t)
			a := p.own()
			if mark == nil {
				if err := os.Remove(d.mark()); err != nil {
					t.Fatal(err)
				}
			} else {
				d.write(t, d.mark(), mark)
			}
			before := p.recordBytes(t)
			v := p.h.start(t, "disk-other-mark", p.h.volume, p.args("s1", d.root(), a, d.flags(t, p.h.volume)...)...)
			p.requireNotOpened(t, v, a.nvme, 78, func() []string { return d.made(t) }, nil, before)
			detail := exitDetail(t, v)
			if !strings.Contains(detail, notDisk) || !strings.Contains(detail, diskID) || (name == "another disk" && !strings.Contains(detail, "disk-b")) {
				t.Errorf("the refusal does not name the disk that was asked for and the one that is here: %s", detail)
			}
		})
	}
}

var xfsExtent = regexp.MustCompile(`(?m)^\s*0: \[0\.\.\d+\]: (\d+)\.\.(\d+)`)

// failReads mounts the disk again with an I/O error where file lies.
func (d *dataDisk) failReads(t *testing.T, file string) {
	t.Helper()
	// The disk again, through a mapping that can fail one place.
	d.unmount(t)
	size, mapping := runTool(t, "blockdev", "--getsz", d.loop), "swb-mark-"+filepath.Base(d.loop)
	runTool(t, "dmsetup", "create", mapping, "--table", "0 "+size+" linear "+d.loop+" 0")
	loop := d.loop
	d.loop = "/dev/mapper/" + mapping
	t.Cleanup(func() {
		for d.mounted(t) {
			d.unmount(t)
		}
		runTool(t, "dmsetup", "remove", mapping)
		d.loop = loop
	})
	d.mount(t)
	m := xfsExtent.FindStringSubmatch(runTool(t, "xfs_bmap", file))
	if m == nil {
		t.Fatalf("xfs_bmap does not show where the file lies: %s", runTool(t, "xfs_bmap", file))
	}
	var first, last, total int
	if _, err := fmt.Sscan(m[1]+" "+m[2]+" "+size, &first, &last, &total); err != nil {
		t.Fatal(err)
	}
	table := fmt.Sprintf("0 %d linear %s 0\n%d %d error\n%d %d linear %s %d\n", first, loop, first, last-first+1, last+1, total-last-1, loop, last+1)
	runTool(t, "dmsetup", "suspend", mapping)
	runTool(t, "dmsetup", "load", mapping, "--table", table)
	runTool(t, "dmsetup", "resume", mapping)
	if err := os.WriteFile("/proc/sys/vm/drop_caches", []byte("3"), 0o200); err != nil {
		t.Fatal(err)
	}
	if _, err := os.ReadFile(file); !errors.Is(err, unix.EIO) {
		t.Fatalf("the control: reading the file gives %v; want an I/O error", err)
	}
}

// The mark cannot be read. That says nothing about the disk: restartable,
// and nothing is created.
func TestBlock12Disk_AReadErrorOnTheMarkIsNotKnown(t *testing.T) {
	d := newDataDisk(t)
	p := newNamedProc(t)
	a := p.own()
	d.failReads(t, d.mark())
	before := p.recordBytes(t)
	v := p.h.start(t, "disk-mark-unreadable", p.h.volume, p.args("s1", d.root(), a, d.flags(t, p.h.volume)...)...)
	p.requireNotOpened(t, v, a.nvme, 75, func() []string { return d.made(t) }, nil, before)
}

// The mount changes while the process opens the volume: at the
// record's first read (the mark was read, nothing local exists) and at its
// last read before its first write (the local store exists). No file may
// appear on the system disk or on the other disk, and the record must stay.
func TestBlock12Disk_TheMountChangesDuringTheOpening(t *testing.T) {
	for _, how := range []string{"unmounted lazily", "another disk over it", "another disk over it, the first one also elsewhere"} {
		for _, read := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s, at read %d", how, read), func(t *testing.T) {
				d, other := newDataDisk(t), newDataDisk(t)
				other.write(t, other.mark(), map[string]any{"format": 1, "id": "disk-b", "server": "s1", "serial": "serial-b", "number": permitNo, "by": "take"})
				other.unmount(t)
				elsewhere := filepath.Join(t.TempDir(), "elsewhere")
				if err := os.Mkdir(elsewhere, 0o700); err != nil {
					t.Fatal(err)
				}
				p, f := newNamedProcWithFaults(t)
				a := p.own()
				args := p.args("s1", d.root(), a, d.flags(t, p.h.volume)...)
				before := p.recordBytes(t)
				var mu sync.Mutex
				var reads, writesBefore int
				var storeErr error
				store := filepath.Join(d.root(), p.id.String(), "n1.bin")
				var changeErr error
				writes := func() int { return len(f.log()) }
				f.setAtRead(func(n int) {
					mu.Lock()
					defer mu.Unlock()
					if reads = n; n != read {
						return
					}
					writesBefore = writes()
					_, storeErr = os.Stat(store)
					switch how {
					case "unmounted lazily":
						changeErr = unix.Unmount(d.at, unix.MNT_DETACH)
					case "another disk over it":
						changeErr = other.mountOn(d.at)
					default:
						changeErr = errors.Join(d.mountOn(elsewhere), other.mountOn(d.at))
					}
				})
				logged := writes()
				v := p.h.start(t, "disk-changes", p.h.volume, args...)
				served := ended(t, v, a.nvme)
				f.setAtRead(nil)
				mu.Lock()
				defer mu.Unlock()
				if changeErr != nil || reads < read {
					t.Fatalf("the mount was not changed at read %d of the record (%d reads, %v): the test shows nothing; the log ends:\n%s", read, reads, changeErr, v.tail(20))
				}
				if writesBefore != logged {
					t.Fatalf("%d writes to the record had been sent when the mount changed: too late for this test", writesBefore-logged)
				}
				if made := storeErr == nil; made != (read == 2) || (!made && !errors.Is(storeErr, fs.ErrNotExist)) {
					t.Fatalf("at read %d of the record the volume's store file was there: %t (%v); want it at read 2 only: the reads mean something else now", read, made, storeErr)
				}
				var onOther []string
				if how == "unmounted lazily" {
					other.mount(t)
					onOther = other.made(t)
				} else {
					onOther = d.made(t)
				}
				if how == "another disk over it, the first one also elsewhere" {
					if err := unix.Unmount(elsewhere, 0); err != nil {
						t.Fatal(err)
					}
				}
				for d.mounted(t) {
					d.unmount(t)
				}
				onSystem, sent := d.systemDiskFiles(t), writes()-logged
				refused := !served && len(onSystem) == 0 && len(onOther) == 0 && sent == 0 && bytes.Equal(p.recordBytes(t), before)
				if !refused {
					t.Errorf("not refused: served %t; files on the system disk %v, on the other disk %v; %d writes to the record were sent; its state is %s", served, onSystem, onOther, sent, layout.StateName(p.record(t).State))
				}
				if read == 2 {
					// The right disk is back: the same start serves.
					d.mount(t)
					back := p.h.start(t, "disk-back-again", p.h.volume, args...)
					if !ended(t, back, a.nvme) {
						t.Errorf("with the right disk mounted again the start does not serve; its log ends:\n%s", back.tail(20))
					} else {
						t.Logf("with the right disk mounted again the same start serves; the record's generation is %d", p.record(t).Gen)
					}
				}
				if !refused {
					return
				}
				if code := exited(t, v, time.Second, "the start during which the mount changed"); code != 78 {
					t.Errorf("the start ended with %d; want 78; its log ends:\n%s", code, v.tail(20))
				}
			})
		}
	}
}

// Before the opening: a directory on the way to the volume leads to
// another file system.
func TestBlock12Disk_ADirectoryThatLeadsAwayIsRefused(t *testing.T) {
	for _, c := range []struct{ name, what string }{
		{"the durable root is a link", "root"}, {"the volume's directory is a link", "volume"}, {"the volume's directory is a mount", "mount"},
	} {
		t.Run(c.name, func(t *testing.T) {
			d := newDataDisk(t)
			p := newNamedProc(t)
			a := p.own()
			away := filepath.Join(t.TempDir(), "away")
			if err := os.Mkdir(away, 0o700); err != nil {
				t.Fatal(err)
			}
			volume := filepath.Join(d.root(), p.id.String())
			var err error
			switch c.what {
			case "root":
				err = errors.Join(os.Remove(d.root()), os.Symlink(away, d.root()))
			case "volume":
				err = os.Symlink(away, volume)
			case "mount":
				if err = errors.Join(os.Mkdir(volume, 0o700), unix.Mount(away, volume, "", unix.MS_BIND, "")); err == nil {
					t.Cleanup(func() {
						if err := unix.Unmount(volume, 0); err != nil {
							t.Error(err)
						}
					})
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			before := p.recordBytes(t)
			v := p.h.start(t, "disk-leads-away", p.h.volume, p.args("s1", d.root(), a, d.flags(t, p.h.volume)...)...)
			p.requireNotOpened(t, v, a.nvme, 78, func() []string { return filesBelow(t, away) }, nil, before)
		})
	}
}

// A file of the copy: each file that a volume keeps on its disk, replaced
// by a link to the same file on the system disk, stops the next start.
func TestBlock12Disk_AFileThatLeadsAwayIsRefused(t *testing.T) {
	d := newDataDisk(t)
	p := newNamedProc(t)
	a := p.own()
	args := append(p.args("s1", d.root(), a, d.flags(t, p.h.volume)...), scheduleOff...)
	v := p.h.start(t, "disk-files", p.h.volume, args...)
	c := p.serve(t, v, a.nvme)
	guestWriteAndCut(t, p, v, c, a.status, 5)
	c.close()
	v.kill(t)
	volume, away := filepath.Join(d.root(), p.id.String()), t.TempDir()
	tried := 0
	for i, name := range filesBelow(t, volume) {
		file := filepath.Join(volume, name)
		if st, err := os.Lstat(file); err != nil {
			t.Fatal(err)
		} else if !st.Mode().IsRegular() {
			continue
		}
		tried++
		target := filepath.Join(away, fmt.Sprint(i))
		runTool(t, "cp", "--sparse=always", file, target)
		kept := file + ".kept"
		if err := errors.Join(os.Rename(file, kept), os.Symlink(target, file)); err != nil {
			t.Fatal(err)
		}
		next := p.h.start(t, fmt.Sprintf("disk-file-%d", i), p.h.volume, args...)
		if ended(t, next, a.nvme) {
			t.Errorf("not refused: %s is a link to the system disk and the volume SERVES", name)
		} else if code := exited(t, next, time.Second, "the start with "+name+" linked away"); code != 78 {
			t.Errorf("%s linked away: the start ended with %d; want 78; its log ends:\n%s", name, code, next.tail(10))
		}
		// The file as it was before this round; a start that served wrote
		// through the link, so its state is carried back.
		if err := os.Remove(file); err != nil {
			t.Fatal(err)
		}
		runTool(t, "cp", "--sparse=always", target, file)
		if err := os.Remove(kept); err != nil {
			t.Fatal(err)
		}
	}
	if tried == 0 {
		t.Fatalf("the volume keeps no file below %s: the test shows nothing", volume)
	}
	t.Logf("%d files of the copy were each replaced by a link", tried)
}

// Others may write to the volume's directory.
func TestBlock12Disk_ADirectoryThatOthersMayWriteIsRefused(t *testing.T) {
	d := newDataDisk(t)
	p := newNamedProc(t)
	a := p.own()
	volume := filepath.Join(d.root(), p.id.String())
	if err := errors.Join(os.MkdirAll(volume, 0o700), os.Chmod(volume, 0o770)); err != nil {
		t.Fatal(err)
	}
	before := p.recordBytes(t)
	v := p.h.start(t, "disk-writable", p.h.volume, p.args("s1", d.root(), a, d.flags(t, p.h.volume)...)...)
	p.requireNotOpened(t, v, a.nvme, 78, func() []string { return filesBelow(t, volume) }, nil, before)
}

// The disk goes away after the last check, while the restart's write to
// the record is on its way; the write lands later. The copy stays whole on its
// disk: a start without the disk refuses, one with it serves every
// acknowledged write.
func TestBlock12Disk_TheMountGoesAfterTheLastCheck(t *testing.T) {
	d := newDataDisk(t)
	p, f := newNamedProcWithFaults(t)
	a := p.own()
	args := append(p.args("s1", d.root(), a, d.flags(t, p.h.volume)...), scheduleOff...)
	v := p.h.start(t, "disk-served", p.h.volume, args...)
	c := p.serve(t, v, a.nvme)
	guestWriteAndCut(t, p, v, c, a.status, 5)
	newer := bytes.Repeat([]byte("after-the-cut-!!"), 4096/16)
	c.write(t, 6, newer)
	c.flush(t)
	c.close()
	v.kill(t)

	f.arm(faultHoldLate)
	again := p.h.start(t, "disk-write-held", p.h.volume, args...)
	poll(t, 60*time.Second, "the restart never sent its write to the record", func() bool { return len(f.heldRequests()) == 1 })
	if err := unix.Unmount(d.at, unix.MNT_DETACH); err != nil {
		t.Fatal(err)
	}
	again.kill(t)
	for _, err := range f.releaseHeld() {
		t.Logf("the held write was delivered: %v", err)
	}
	before := p.recordBytes(t)

	away := p.h.start(t, "disk-gone", p.h.volume, args...)
	p.requireRefusedUntouched(t, d, away, a.nvme, before)

	d.mount(t)
	back := p.h.start(t, "disk-here-again", p.h.volume, args...)
	c = p.serve(t, back, a.nvme)
	got := c.read(t, 6, len(newer))
	c.close()
	back.kill(t)
	if !bytes.Equal(got, newer) {
		t.Fatal("with its disk mounted again the volume does not read back the acknowledged write")
	}
}

// The permit is missing, or does not belong to this disk and this start.
func TestBlock12Disk_AWrongPermitIsRefused(t *testing.T) {
	for name, permit := range map[string]map[string]any{
		"missing":           nil,
		"another number":    {"format": 1, "id": diskID, "serial": diskSerial, "number": "7302"},
		"another id":        {"format": 1, "id": "disk-b", "serial": diskSerial, "number": permitNo},
		"another serial":    {"format": 1, "id": diskID, "serial": "serial-b", "number": permitNo},
		"an unknown format": {"format": 2, "id": diskID, "serial": diskSerial, "number": permitNo},
	} {
		t.Run(name, func(t *testing.T) {
			d := newDataDisk(t)
			p := newNamedProc(t)
			a := p.own()
			if permit == nil {
				if err := os.Remove(d.permit); err != nil {
					t.Fatal(err)
				}
			} else {
				d.write(t, d.permit, permit)
			}
			before := p.recordBytes(t)
			v := p.h.start(t, "disk-permit", p.h.volume, p.args("s1", d.root(), a, d.flags(t, p.h.volume)...)...)
			p.requireNotOpened(t, v, a.nvme, 78, func() []string { return d.made(t) }, nil, before)
		})
	}
}

// The right disk and a permit that agrees with the start, but the mark has
// the number of another taking: the disk was given to a server again since.
func TestBlock12Disk_AMarkWithAnotherNumberIsRefused(t *testing.T) {
	for name, number := range map[string]string{"another number": "7302", "no number": ""} {
		t.Run(name, func(t *testing.T) {
			d := newDataDisk(t)
			p := newNamedProc(t)
			a := p.own()
			mark := map[string]any{"format": 1, "id": diskID, "server": "s1", "serial": diskSerial, "by": "adopt"}
			if number != "" {
				mark["number"] = number
			}
			d.write(t, d.mark(), mark)
			before := p.recordBytes(t)
			v := p.h.start(t, "disk-mark-number", p.h.volume, p.args("s1", d.root(), a, d.flags(t, p.h.volume)...)...)
			p.requireNotOpened(t, v, a.nvme, 78, func() []string { return d.made(t) }, nil, before)
			if detail := exitDetail(t, v); !strings.Contains(detail, "this permit is old") {
				t.Errorf("the refusal does not say that the permit is old: %s", detail)
			}
		})
	}
}

// The permit cannot be read. That says nothing about the disk: restartable.
func TestBlock12Disk_AReadErrorOnThePermitIsNotKnown(t *testing.T) {
	d, state := newDataDisk(t), newDataDisk(t)
	p := newNamedProc(t)
	a := p.own()
	d.permit = filepath.Join(state.at, "permit")
	d.write(t, d.permit, map[string]any{"format": 1, "id": diskID, "serial": diskSerial, "number": permitNo})
	state.failReads(t, d.permit)
	before := p.recordBytes(t)
	v := p.h.start(t, "disk-permit-unreadable", p.h.volume, p.args("s1", d.root(), a, d.flags(t, p.h.volume)...)...)
	p.requireNotOpened(t, v, a.nvme, 75, func() []string { return d.made(t) }, nil, before)
}

// lockPermit opens the permit and asks for its exclusive lock without waiting.
func (d *dataDisk) lockPermit(t *testing.T) (*os.File, error) {
	t.Helper()
	f, err := os.Open(d.permit)
	if err != nil {
		t.Fatal(err)
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return f, nil
}

// A volume that serves holds the permit until its process has ended.
func TestBlock12Disk_AServingVolumeHoldsThePermit(t *testing.T) {
	d := newDataDisk(t)
	p := newNamedProc(t)
	a := p.own()
	v := p.h.start(t, "disk-held", p.h.volume, p.args("s1", d.root(), a, d.flags(t, p.h.volume)...)...)
	c := p.serve(t, v, a.nvme)
	defer c.close()
	f, err := d.lockPermit(t)
	if err == nil {
		t.Error("the volume serves, and its disk can be given up: the exclusive lock on the permit was given")
		_ = f.Close()
	} else if !errors.Is(err, unix.EWOULDBLOCK) {
		t.Fatalf("the exclusive lock while the volume serves: %v", err)
	}
	v.kill(t)
	if f, err = d.lockPermit(t); err != nil {
		t.Fatalf("the process has ended, but the exclusive lock on the permit is refused: %v", err)
	}
	_ = f.Close()
}

// The disk is being given up: the start does not wait for the permit, and
// when the permit is gone the next start is refused for good. Neither opens
// anything.
func TestBlock12Disk_APermitThatIsHeldThenGone(t *testing.T) {
	d := newDataDisk(t)
	p := newNamedProc(t)
	a := p.own()
	f, err := d.lockPermit(t)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	before := p.recordBytes(t)
	args := p.args("s1", d.root(), a, d.flags(t, p.h.volume)...)
	v := p.h.start(t, "disk-permit-held", p.h.volume, args...)
	p.requireNotOpened(t, v, a.nvme, 75, func() []string { return d.made(t) }, nil, before)
	if err := errors.Join(os.Remove(d.permit), f.Close()); err != nil {
		t.Fatal(err)
	}
	v = p.h.start(t, "disk-permit-gone", p.h.volume, args...)
	p.requireNotOpened(t, v, a.nvme, 78, func() []string { return d.made(t) }, nil, before)
}
