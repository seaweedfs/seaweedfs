//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"encoding/binary"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// A volume on a data disk in a transient unit with every protection setting
// of the shipped ones, and with its write paths given: not the shipped unit itself.
// It starts there, serves, and is stopped. Then the way from the disk's
// root to the volume's directory is changed so that it still leads to the good
// copy, or to a place that others may change: each start is refused, for that
// reason, and makes nothing. At the end, with everything as before, it serves.
func TestBlock13Disk_InATransientUnitWithTheShippedProtection(t *testing.T) {
	w := newWished(t)
	block := fill("in-the-1.2-unit!")
	args := w.forUnits(t)
	number := uint64(0)
	start := func(t *testing.T, name string, direct ...string) (*daemon, string) {
		t.Helper()
		number++
		w.wish(t, number, "run", args)
		runTool(t, "chown", "daemon:daemon", w.file())
		return w.inUnitAt(t, name, args, number, direct...)
	}
	stop := func(t *testing.T, v *daemon, unit string) {
		t.Helper()
		runTool(t, "systemctl", "stop", unit)
		if code := exited(t, v, 120*time.Second, "the stopped unit"); code != 0 {
			t.Fatalf("the stopped unit ended with %d; its log ends:\n%s", code, v.tail(20))
		}
		w.requireGuard(t, false, "after the clean stop")
	}

	v, unit := start(t, "good", w.first()...)
	w.serveAndWrite(t, v, 17, block)
	if f, err := w.hostLock(); !errors.Is(err, unix.EWOULDBLOCK) {
		_ = f.Close()
		t.Errorf("the volume serves and its host lock is not held: %v", err)
	}
	if f, err := w.d.lockPermit(t); !errors.Is(err, unix.EWOULDBLOCK) {
		_ = f.Close()
		t.Errorf("the volume serves and its permit is not held: %v", err)
	}
	stop(t, v, unit)

	const link, mount, others, owner = "is a link", "is a mount of its own", "others than its user may change it", "belongs to another user"
	root, volume := w.d.root(), filepath.Join(w.d.root(), w.p.id.String())
	for _, c := range []struct {
		name, at, want string
		change         func(t *testing.T, at string)
	}{
		{"root-link", root, link, linked}, {"volume-link", volume, link, linked},
		{"root-same-disk-mount", root, mount, boundOver}, {"volume-same-disk-mount", volume, mount, boundOver},
		{"root-other-disk", root, mount, otherDiskOver},
		{"disk-group-write-bit", w.d.at, others, groupWrites}, {"root-group-write-bit", root, others, groupWrites}, {"volume-group-write-bit", volume, others, groupWrites},
		{"root-others-write-bit", root, others, allWrite}, {"volume-others-write-bit", volume, others, allWrite},
		{"root-acl-writes", root, others, aclWrites}, {"root-of-another-user", root, owner, ofAnotherUser},
		{"mark-group-write-bit", w.d.mark(), others, groupWrites}, {"mark-others-write-bit", w.d.mark(), others, allWrite}, {"mark-of-another-user", w.d.mark(), owner, ofAnotherUser},
		{"permit-group-write-bit", w.d.permit, others, groupWrites}, {"permit-of-another-user", w.d.permit, owner, ofAnotherUser},
	} {
		t.Run(c.name, func(t *testing.T) {
			c.change(t, c.at)
			files, before := w.files(t), w.p.recordBytes(t)
			v, _ := start(t, c.name)
			w.requireRefused(t, v, 78, "disk_refused", files, before, false)
			if detail := exitDetail(t, v); !strings.Contains(detail, c.at) || !strings.Contains(detail, c.want) {
				t.Errorf("the refusal does not say that %s %s: %s", c.at, c.want, detail)
			}
		})
	}

	// naming starts the volume in a unit that may write only the paths given, and
	// returns the ids of the mounts that show the disk and the durable root there;
	// "": no mount of its own.
	naming := func(t *testing.T, name string, writes ...string) (v *daemon, unit, disk, durableRoot string) {
		t.Helper()
		script := filepath.Join(t.TempDir(), "mounts.sh")
		if err := errors.Join(os.WriteFile(script, []byte(mountsInUnit), 0o644), os.Chmod(filepath.Dir(script), 0o755), os.Chmod(filepath.Dir(filepath.Dir(script)), 0o755)); err != nil {
			t.Fatal(err)
		}
		w.unitWrites, w.unitFirst = writes, []string{"sh", script, w.d.at, root}
		defer func() { w.unitWrites, w.unitFirst = nil, nil }()
		v, unit = start(t, name)
		poll(t, 60*time.Second, "the unit did not say its mounts", func() bool { return v.has("mounts in the unit: ") })
		line := v.line("mounts in the unit: ")
		ids := regexp.MustCompile(`mounts in the unit: path (\d+), root (\d*)\.`).FindStringSubmatch(line)
		if ids == nil {
			t.Fatalf("not judged: the unit did not say its mounts: %q", line)
		}
		t.Logf("in the unit %s is mount %q and %s is mount %q", w.d.at, ids[1], root, ids[2])
		return v, unit, ids[1], ids[2]
	}

	// A unit that names only the durable root: systemd makes it a mount of its own.
	t.Run("the-unit-names-only-the-root", func(t *testing.T) {
		files, before := w.files(t), w.p.recordBytes(t)
		v, _, disk, own := naming(t, "root-named", root)
		if own == "" || own == disk {
			t.Fatal("not judged: the durable root is no mount of its own in this unit")
		}
		w.requireRefused(t, v, 78, "disk_refused", files, before, false)
		if detail := exitDetail(t, v); !strings.Contains(detail, root) || !strings.Contains(detail, mount) {
			t.Errorf("the refusal does not say that %s %s: %s", root, mount, detail)
		}
	})

	// One that names the disk as well: systemd drops the second name, and the
	// volume serves.
	t.Run("the-unit-names-the-disk-and-the-root", func(t *testing.T) {
		v, unit, _, own := naming(t, "both-named", w.d.at, root)
		if own != "" {
			t.Fatal("not judged: the durable root is a mount of its own in this unit")
		}
		w.requireServes(t, v, 17, block)
		stop(t, v, unit)
	})

	// Whoever moves a volume's directory does it under the volume's lock: the
	// start takes that lock before it looks at the way.
	t.Run("the-lock-comes-first", func(t *testing.T) {
		f, err := w.hostLock()
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		linked(t, root)
		files, before := w.files(t), w.p.recordBytes(t)
		v, _ := start(t, "locked")
		w.requireRefused(t, v, 1, "named_open_failed", files, before, false)
		if detail := exitDetail(t, v); !strings.Contains(detail, "already has a live process") {
			t.Errorf("the refusal is not that of the lock: %s", detail)
		}
	})

	v, unit = start(t, "good-again")
	w.requireServes(t, v, 17, block)
	stop(t, v, unit)
}

// mountsInUnit prints the ids of two mount points as its unit sees them, then
// runs the rest of its arguments in its own place.
const mountsInUnit = `awk -v p="$1" -v r="$2" '$5 == p {a = $1} $5 == r {b = $1} END {print "mounts in the unit: path " a ", root " b "."}' /proc/self/mountinfo
shift 2
exec "$@"
`

// hostLock takes the volume's host lock in the product's own place, as another
// process would.
func (w *wished) hostLock() (*os.File, error) {
	f, err := os.Open(filepath.Join(durable.HostVolumeLockDir, "n1.lock"))
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return f, nil
}

// aside moves the directory at to a name beside it, back at the end.
func aside(t *testing.T, at string) (kept string) {
	t.Helper()
	kept = at + ".kept"
	if err := os.Rename(at, kept); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := errors.Join(os.Remove(at), os.Rename(kept, at)); err != nil {
			t.Fatal(err)
		}
	})
	return kept
}

func linked(t *testing.T, at string) {
	t.Helper()
	if err := os.Symlink(aside(t, at), at); err != nil {
		t.Fatal(err)
	}
}

// emptyAside moves at aside and makes an empty directory of the unit's user in
// its place.
func emptyAside(t *testing.T, at string) (kept string) {
	t.Helper()
	kept = aside(t, at)
	if err := os.Mkdir(at, 0o700); err != nil {
		t.Fatal(err)
	}
	runTool(t, "chown", "daemon:daemon", at)
	return kept
}

func mountOver(t *testing.T, at, source, kind string, flags uintptr) {
	t.Helper()
	if err := unix.Mount(source, at, kind, flags, ""); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := unix.Unmount(at, 0); err != nil {
			t.Fatal(err)
		}
	})
}

func boundOver(t *testing.T, at string) {
	t.Helper()
	mountOver(t, at, emptyAside(t, at), "", unix.MS_BIND)
}

func otherDiskOver(t *testing.T, at string) {
	t.Helper()
	emptyAside(t, at)
	mountOver(t, at, "other", "tmpfs", 0)
	runTool(t, "chown", "daemon:daemon", at)
	runTool(t, "chmod", "0700", at)
}

func groupWrites(t *testing.T, at string) { addMode(t, at, 0o020) }

// allWrite sets the write bit of all others and not the one of the group.
func allWrite(t *testing.T, at string) { addMode(t, at, 0o002) }

func addMode(t *testing.T, at string, more os.FileMode) {
	t.Helper()
	st, err := os.Stat(at)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Chmod(at, st.Mode().Perm()); err != nil {
			t.Fatal(err)
		}
	})
	if err := os.Chmod(at, st.Mode().Perm()|more); err != nil {
		t.Fatal(err)
	}
}

// aclWrites gives one more user the right to write, by an access list alone.
func aclWrites(t *testing.T, at string) {
	t.Helper()
	const list = "system.posix_acl_access"
	st, err := os.Stat(at)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := errors.Join(unix.Removexattr(at, list), os.Chmod(at, st.Mode().Perm())); err != nil {
			t.Fatal(err)
		}
	})
	acl := binary.LittleEndian.AppendUint32(nil, 2) // the format's version
	for _, e := range []struct {
		tag, perm uint16
		id        uint32
	}{{1, 7, ^uint32(0)}, {2, 7, 65534}, {4, 0, ^uint32(0)}, {0x10, 7, ^uint32(0)}, {0x20, 0, ^uint32(0)}} { // owner, user 65534, group, mask, others
		acl = binary.LittleEndian.AppendUint32(binary.LittleEndian.AppendUint16(binary.LittleEndian.AppendUint16(acl, e.tag), e.perm), e.id)
	}
	if err := unix.Setxattr(at, list, acl, 0); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("setpriv", "--reuid=65534", "--regid=65534", "--clear-groups", "test", "-w", at).CombinedOutput(); err != nil {
		t.Fatalf("the control: user 65534 may not write to %s: %v: %s", at, err, out)
	}
}

func ofAnotherUser(t *testing.T, at string) {
	t.Helper()
	addMode(t, at, 0o055) // the unit's user still gets in
	t.Cleanup(func() { runTool(t, "chown", "daemon:daemon", at) })
	runTool(t, "chown", "nobody", at)
}
