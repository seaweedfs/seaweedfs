package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

const testMark = `{"format":1,"id":"disk-a","server":"s1","serial":"sa","number":"7","by":"take"}`

func newTestDisk(t *testing.T) *dataDisk {
	t.Helper()
	dir := t.TempDir()
	d := &dataDisk{root: filepath.Join(dir, "data"), permit: filepath.Join(dir, "permit"), number: "7", base: "volumes", fd: -1, baseFD: -1, volumeFD: -1}
	if err := os.MkdirAll(filepath.Join(d.root, d.base), 0o755); err != nil {
		t.Fatal(err)
	}
	put(t, filepath.Join(d.root, diskMarkName), testMark)
	put(t, d.permit, `{"format":1,"id":"disk-a","serial":"sa","number":"7"}`)
	return d
}

func put(t *testing.T, path, text string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
}

// openHere is open without the question for the mount: a test's directory is
// none, and making one needs root.
func (d *dataDisk) openHere(t *testing.T) error {
	t.Helper()
	if err := d.lockPermit(); err != nil {
		return err
	}
	fd, err := unix.Open(d.root, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	var st unix.Statx_t
	if err := unix.Statx(fd, "", unix.AT_EMPTY_PATH, unix.STATX_MNT_ID, &st); err != nil {
		t.Fatal(err)
	}
	d.mount = st.Mnt_id
	return d.hold(fd)
}

func (d *dataDisk) mustHold(t *testing.T) string {
	t.Helper()
	if err := d.openHere(t); err != nil {
		t.Fatal(err)
	}
	root, err := d.holdVolume("id1")
	if err != nil {
		t.Fatal(err)
	}
	return root
}

func TestDataDiskMarkAndPermit(t *testing.T) {
	for name, c := range map[string]struct {
		mark, permit string // "-": no file, "": as it should be
		want         error
	}{
		"both right":          {"", "", nil},
		"no mark":             {"-", "", errDiskRefused},
		"mark, other number":  {`{"format":1,"id":"disk-a","serial":"sa","number":"8"}`, "", errDiskRefused},
		"mark, no number":     {`{"format":1,"id":"disk-a","serial":"sa"}`, "", errDiskRefused},
		"mark of another id":  {`{"format":1,"id":"disk-b","serial":"sa","number":"7"}`, "", errDiskRefused},
		"another serial":      {`{"format":1,"id":"disk-a","serial":"sb","number":"7"}`, "", errDiskRefused},
		"mark cut short":      {testMark[:20], "", errDiskRefused},
		"mark format 2":       {`{"format":2,"id":"disk-a","serial":"sa","number":"7"}`, "", errDiskRefused},
		"no permit":           {"", "-", errDiskRefused},
		"a new permit":        {"", `{"format":1,"id":"disk-a","serial":"sa","number":"8"}`, errDiskRefused},
		"number not a string": {"", `{"format":1,"id":"disk-a","serial":"sa","number":7}`, errDiskRefused},
	} {
		t.Run(name, func(t *testing.T) {
			d := newTestDisk(t)
			for path, text := range map[string]string{filepath.Join(d.root, diskMarkName): c.mark, d.permit: c.permit} {
				if text == "-" {
					if err := os.Remove(path); err != nil {
						t.Fatal(err)
					}
				} else if text != "" {
					put(t, path, text)
				}
			}
			err := d.openHere(t)
			if (c.want == nil) != (err == nil) || !errors.Is(err, c.want) {
				t.Fatalf("open: %v; want %v", err, c.want)
			}
			if made, derr := os.ReadDir(filepath.Join(d.root, d.base)); derr != nil || len(made) != 0 {
				t.Errorf("open made %v (%v)", made, derr)
			}
			if err != nil && d.exitDir() != "" {
				t.Error("after a refusal the exit record still has a place on the disk")
			}
		})
	}
}

// A good mark, permit and durable root in a directory that is no mount.
func TestDataDiskNotMountedWithAGoodMark(t *testing.T) {
	d := newTestDisk(t)
	if err := d.open(); !errors.Is(err, errDiskRefused) || !strings.Contains(err.Error(), "not the root of a mounted file system") {
		t.Errorf("open: %v; want refused: not mounted", err)
	}
	if d.exitDir() != "" {
		t.Error("the exit record has a place in a directory that is no mount")
	}
}

func TestMountRoot(t *testing.T) {
	const mounts = "36 25 98:0 / /data rw,noatime shared:1 - xfs /dev/loop0 rw\n" +
		"136 25 8:1 /srv/data /srv/data rw - ext4 /dev/sda1 rw\n"
	for id, want := range map[uint64]string{36: "/", 136: "/srv/data", 3: "", 25: ""} {
		if got := mountRoot(mounts, id); got != want {
			t.Errorf("mount %d: %q; want %q", id, got, want)
		}
	}
}

// The durable root is made by whoever prepares the disk, not by a start.
func TestDataDiskWithoutTheDurableRoot(t *testing.T) {
	d := newTestDisk(t)
	base := filepath.Join(d.root, d.base)
	if err := os.Remove(base); err != nil {
		t.Fatal(err)
	}
	if err := d.openHere(t); !errors.Is(err, errDiskRefused) || !strings.Contains(err.Error(), base) {
		t.Errorf("open without the durable root: %v; want refused, with its path", err)
	}
	if _, err := os.Lstat(base); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the refused start made the durable root (%v)", err)
	}
	if d.exitDir() != "" {
		t.Error("the exit record has a place on a disk without the durable root")
	}
}

// The permit was taken back and given anew between the opening of its file and
// the lock: the name leads to another file, though with the same content.
func TestDataDiskPermitReplacedBeforeItsLock(t *testing.T) {
	d := newTestDisk(t)
	fd, err := unix.Open(d.permit, unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(d.permit)
	if err != nil {
		t.Fatal(err)
	}
	put(t, d.permit+".new", string(b))
	if err := os.Rename(d.permit+".new", d.permit); err != nil {
		t.Fatal(err)
	}
	if err := d.holdPermit(fd); !errors.Is(err, errDiskRefused) {
		t.Fatalf("a permit that was replaced: %v; want refused", err)
	}
}

func TestDataDiskPermitHeldByAnother(t *testing.T) {
	d := newTestDisk(t)
	other, err := os.Open(d.permit)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if err := unix.Flock(int(other.Fd()), unix.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	if err := d.openHere(t); !errors.Is(err, errDiskUnknown) {
		t.Fatalf("a permit that another process holds: %v; want not known, at once", err)
	}
}

func TestDataDiskFilesArePlainAndPrivate(t *testing.T) {
	for name, c := range map[string]struct {
		make func(dir string) error
		want error
	}{
		"plain files and a directory": {func(dir string) error {
			return errors.Join(os.WriteFile(filepath.Join(dir, "n1.bin"), nil, 0o644), os.Mkdir(filepath.Join(dir, "r"), 0o755))
		}, nil},
		"a link": {func(dir string) error { return os.Symlink("/etc/hostname", filepath.Join(dir, "n1.bin")) }, errDiskRefused},
		"a link to a file beside it": {func(dir string) error {
			return errors.Join(os.WriteFile(filepath.Join(dir, "a"), nil, 0o600), os.Symlink("a", filepath.Join(dir, "b")))
		}, errDiskRefused},
		"a link deeper": {func(dir string) error {
			return errors.Join(os.Mkdir(filepath.Join(dir, "r"), 0o700), os.Symlink("/etc", filepath.Join(dir, "r", "x")))
		}, errDiskRefused},
		"a pipe":                {func(dir string) error { return unix.Mkfifo(filepath.Join(dir, "p"), 0o600) }, errDiskRefused},
		"the directory, group":  {func(dir string) error { return os.Chmod(dir+"/.", 0o770) }, errDiskRefused},
		"the directory, others": {func(dir string) error { return os.Chmod(dir+"/.", 0o702) }, errDiskRefused},
		"a file that others may write": {func(dir string) error {
			return errors.Join(os.WriteFile(filepath.Join(dir, "a"), nil, 0o600), os.Chmod(filepath.Join(dir, "a"), 0o606))
		}, errDiskRefused},
	} {
		t.Run(name, func(t *testing.T) {
			d := newTestDisk(t)
			root := d.mustHold(t)
			if st, err := os.Stat(root); err != nil || st.Mode().Perm() != 0o700 {
				t.Fatalf("the volume's directory: %v, %v; want mode 0700", st, err)
			}
			if err := c.make(root); err != nil {
				t.Fatal(err)
			}
			if err := d.checkFiles(); (c.want == nil) != (err == nil) || !errors.Is(err, c.want) {
				t.Errorf("checkFiles: %v; want %v", err, c.want)
			}
		})
	}
}

type noView struct{}

func (noView) Projection() frontend.Projection { return frontend.Projection{} }

// Another file system comes over the disk's place while the store is
// being created: after the look at its files and before the first of them is
// there, or while the first one is being filled. All of them lie on the held
// disk, none on the other one, and the check before the record's write sees the
// change.
func TestBlock12Disk_TheMountChangesWhileTheStoreIsCreated(t *testing.T) {
	if os.Getenv("SWBLOCK_DISK_MARK_ROW") != "1" {
		t.Skip("SWBLOCK_DISK_MARK_ROW=1 runs it: root, on a disposable host")
	}
	for _, filling := range []bool{false, true} {
		t.Run(fmt.Sprintf("filling=%t", filling), func(t *testing.T) { mountChangesDuringCreate(t, filling) })
	}
}

func mountChangesDuringCreate(t *testing.T, filling bool) {
	d := newTestDisk(t)
	mounts := 0
	mount := func(name string) {
		t.Helper()
		if err := unix.Mount(name, d.root, "tmpfs", 0, "size=1g,mode=0755"); err != nil {
			t.Fatal(err)
		}
		mounts++
	}
	t.Cleanup(func() {
		for ; mounts > 0; mounts-- {
			if err := unix.Unmount(d.root, unix.MNT_DETACH); err != nil {
				t.Error(err)
			}
		}
	})
	mount("disk-a")
	put(t, filepath.Join(d.root, diskMarkName), testMark)
	if err := os.Mkdir(filepath.Join(d.root, d.base), 0o755); err != nil {
		t.Fatal(err)
	}
	root := d.mustHold(t)
	if err := errors.Join(d.mounted(d.fd), d.stillMounted()); err != nil {
		t.Fatalf("before the change: %v", err)
	}
	mf := chunkstore.NewMemFiler()
	cat, err := chunkstore.NewBCatalog(mf, mf.Blobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	res, err := cat.CreateNamed(context.Background(), "n1", layout.Geometry{SizeBytes: 16384 * 4096, BlockSize: 4096, ChunkBytes: durable.DefaultChunkBlocks * 4096})
	if err != nil {
		t.Fatal(err)
	}
	files := func(dir string) (names []string, bytes int64) {
		t.Helper()
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			var st unix.Stat_t
			if err := unix.Stat(filepath.Join(dir, e.Name()), &st); err != nil {
				t.Fatal(err)
			}
			names, bytes = append(names, e.Name()), bytes+st.Blocks*512
		}
		return names, bytes
	}
	var there []string // when the mount changed
	var filled int64
	change := func() {
		if mounts == 1 {
			there, filled = files(root)
			mount("disk-b")
		}
	}
	p, err := durable.NewDurableProvider(durable.ProviderConfig{
		Impl: durable.ImplWALStoreChunk, StorageRoot: root, BlockSize: 4096, NumBlocks: 16384, ChunkBlocks: durable.DefaultChunkBlocks,
		HostVolumeLock: true, VolumeLockDirTestOnly: filepath.Join(t.TempDir(), "locks"),
		ChunkLayoutHeadFor: func(string) (layout.StartStore, error) { return cat.Store(res.Ref) },
		ChunkLayoutRemoteFor: func(_ string, me layout.HolderID) (storage.ChunkRemote, error) {
			return chunkstore.NewLayoutRemote(cat, res.Ref, me)
		},
		CheckRoot: func() error {
			err := d.checkFiles()
			if err == nil && !filling {
				change()
			}
			return err
		},
		RecoveryProgress: func(storage.RecoveryPhase, uint64) { change() },
	}, noView{})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if _, err := p.EnsureStorage("n1"); err != nil {
		t.Fatal(err)
	}
	after, bytes := files(root)
	if mounts != 2 || (len(there) > 0) != filling {
		t.Fatalf("the mount did not change at the wanted moment (%d mounts, files then: %v)", mounts, there)
	}
	if len(after) == 0 || bytes <= filled {
		t.Errorf("the held directory: %v with %d bytes when the mount changed, %v with %d after; want more after", there, filled, after, bytes)
	}
	if other, _ := files(d.root); len(other) != 0 {
		t.Errorf("the other disk has %v; want nothing", other)
	}
	if err := d.stillMounted(); !errors.Is(err, errDiskRefused) {
		t.Errorf("the check before the record's write: %v; want refused", err)
	}
	t.Logf("when the mount changed: %v, %d bytes; at the end: %v, %d bytes", there, filled, after, bytes)
}

// Mark and permit decide which disk this is. A directory that nobody else
// may change does not keep others from writing to a file in it that they may
// write; no such file is longer than 64 KiB.
func TestDataDiskAMarkOrPermitThatIsNotTrusted(t *testing.T) {
	const others = "others than its user may change it"
	for what, c := range map[string]struct {
		change func(path string) error
		want   string
	}{
		"group writes":  {func(p string) error { return os.Chmod(p, 0o620) }, others},
		"others write":  {func(p string) error { return os.Chmod(p, 0o602) }, others},
		"64 KiB before": {func(p string) error { return pad(p, true) }, "longer than"},
		"64 KiB after":  {func(p string) error { return pad(p, false) }, "longer than"},
	} {
		for _, file := range []string{"mark", "permit"} {
			d := newTestDisk(t)
			path := d.permit
			if file == "mark" {
				path = filepath.Join(d.root, diskMarkName)
			}
			if err := c.change(path); err != nil {
				t.Fatal(err)
			}
			if err := d.openHere(t); !errors.Is(err, errDiskRefused) || !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), c.want) {
				t.Errorf("%s, %s: %v; want refused: %s", file, what, err, c.want)
			}
		}
	}
}

// pad puts 64 KiB of blanks before or after the file's text.
func pad(path string, before bool) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	text, blanks := string(b), strings.Repeat(" ", 64<<10)
	if before {
		text = blanks + text
	} else {
		text += blanks
	}
	return os.WriteFile(path, []byte(text), 0o600)
}

// What the kernel does not say is not taken for an answer: the field is 0, and
// that would read as root, as no write bit, or as another mount. It is left out
// of one answer at a time: every file and directory of a start is asked for it.
func TestDataDiskAFieldThatIsNotTold(t *testing.T) {
	t.Cleanup(func() { statx = unix.Statx })
	looks := 0
	statx = func(fd int, path string, flags, mask int, st *unix.Statx_t) error {
		looks++
		return unix.Statx(fd, path, flags, mask, st)
	}
	if err := newTestDisk(t).openHere(t); err != nil || looks < 4 {
		t.Fatalf("the control: %v after %d looks; want it open after the permit, the mark twice and the durable root", err, looks)
	}
	for name, field := range map[string]uint32{"type": unix.STATX_TYPE, "mode": unix.STATX_MODE, "owner": unix.STATX_UID, "mount id": unix.STATX_MNT_ID} {
		for at := range looks {
			d, n := newTestDisk(t), 0
			statx = func(fd int, path string, flags, mask int, st *unix.Statx_t) error {
				err := unix.Statx(fd, path, flags, mask, st)
				if n == at {
					st.Mask &^= field
				}
				n++
				return err
			}
			if err := d.openHere(t); !errors.Is(err, errDiskRefused) || !strings.Contains(err.Error(), "does not tell its "+name) {
				t.Errorf("look %d without the %s: %v; want refused for it", at+1, name, err)
			}
		}
	}
}

// The same for the question right before the record's write: is this still the
// directory that is held?
func TestDataDiskStillMountedNeedsTheInode(t *testing.T) {
	d := newTestDisk(t)
	d.mustHold(t)
	if err := d.stillMounted(); err != nil {
		t.Fatalf("the control: %v", err)
	}
	t.Cleanup(func() { statx = unix.Statx })
	statx = func(fd int, path string, flags, mask int, st *unix.Statx_t) error {
		err := unix.Statx(fd, path, flags, mask, st)
		st.Mask, st.Ino = st.Mask&^unix.STATX_INO, 0
		return err
	}
	if err := d.stillMounted(); !errors.Is(err, errDiskRefused) || !strings.Contains(err.Error(), "does not tell its inode") {
		t.Errorf("without inode numbers: %v; want refused for it", err)
	}
}
