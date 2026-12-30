//go:build !freebsd

package mount

import (
	"runtime"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// Another client renames a directory this mount knows. A lookup of the new name
// can reach the filer before the event of the rename reaches the mount: the new
// name then gets an inode number of its own, as the old name still has the
// directory's. With the event the old name's inode takes the new name over, and
// the kernel goes on with the one the lookup gave it for as long as it trusts
// that lookup. What it asks of that inode has to send it back to the name, which
// is there: ENOENT, or an unlink that reports success and removes nothing, is
// what the program would see instead.
func TestDirectoryFoundBeforeTheEventOfItsRenameIsResolvedAgain(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("only Linux resolves a name again on ESTALE")
	}
	const stored = 42
	oldPath, newPath := util.FullPath("/run/ckpt.tmp"), util.FullPath("/run/ckpt")

	for _, tc := range []struct {
		name string
		call func(wfs *WFS, dir uint64) fuse.Status
	}{
		{"lookup", func(wfs *WFS, dir uint64) fuse.Status {
			return wfs.Lookup(nil, &fuse.InHeader{NodeId: dir}, "f", &fuse.EntryOut{})
		}},
		{"stat", func(wfs *WFS, dir uint64) fuse.Status {
			return wfs.GetAttr(nil, &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: dir}}, &fuse.AttrOut{})
		}},
		{"opendir", func(wfs *WFS, dir uint64) fuse.Status {
			return wfs.OpenDir(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: dir}}, &fuse.OpenOut{})
		}},
		{"create", func(wfs *WFS, dir uint64) fuse.Status {
			return wfs.Create(nil, &fuse.CreateIn{InHeader: fuse.InHeader{NodeId: dir}, Mode: 0o644}, "f", &fuse.CreateOut{})
		}},
		{"mknod", func(wfs *WFS, dir uint64) fuse.Status {
			return wfs.Mknod(nil, &fuse.MknodIn{InHeader: fuse.InHeader{NodeId: dir}, Mode: fuse.S_IFREG | 0o644}, "f", &fuse.EntryOut{})
		}},
		{"mkdir", func(wfs *WFS, dir uint64) fuse.Status {
			return wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: fuse.InHeader{NodeId: dir}, Mode: 0o755}, "d", &fuse.EntryOut{})
		}},
		{"symlink", func(wfs *WFS, dir uint64) fuse.Status {
			return wfs.Symlink(nil, &fuse.InHeader{NodeId: dir}, "f", "l", &fuse.EntryOut{})
		}},
		{"unlink", func(wfs *WFS, dir uint64) fuse.Status {
			return wfs.Unlink(nil, &fuse.InHeader{NodeId: dir}, "f")
		}},
		{"rmdir", func(wfs *WFS, dir uint64) fuse.Status {
			return wfs.Rmdir(nil, &fuse.InHeader{NodeId: dir}, "d")
		}},
		{"rename out of it", func(wfs *WFS, dir uint64) fuse.Status {
			return wfs.Rename(nil, &fuse.RenameIn{InHeader: fuse.InHeader{NodeId: dir}, Newdir: 1}, "f", "g")
		}},
		{"rename into it", func(wfs *WFS, dir uint64) fuse.Status {
			return wfs.Rename(nil, &fuse.RenameIn{InHeader: fuse.InHeader{NodeId: 1}, Newdir: dir}, "f", "g")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			before := wfs.inodeToPath.Lookup(oldPath, 1, true, false, stored, true)
			found := wfs.inodeToPath.Lookup(newPath, 1, true, false, stored, true)
			if before == found {
				t.Fatal("both names got one inode: the case is gone")
			}

			wfs.onEntryInvalidation(meta_cache.EntryInvalidation{
				Path:         oldPath,
				RenamedTo:    newPath,
				WasDirectory: true,
				Inode:        stored,
				TsNs:         time.Now().UnixNano(),
			})
			if path, code := wfs.inodeToPath.GetPath(before); code != fuse.OK || path != newPath {
				t.Fatalf("the renamed directory is at %q (%v), want %s", path, code, newPath)
			}

			if code := tc.call(wfs, found); code != fuse.Status(syscall.ESTALE) {
				t.Errorf("%s in the inode the lookup gave out = %v, want ESTALE", tc.name, code)
			}
		})
	}
}

// The kernel does not redo a mkdir, mknod, symlink or link when the lookup of the
// new name in the directory ends with ESTALE, so the event has it drop the name
// of the directory as well: the next one looks the directory up again.
func TestRenameEventDropsTheKernelsLookupOfTheNewDirectoryName(t *testing.T) {
	const stored = 42
	oldPath, newPath := util.FullPath("/run/ckpt.tmp"), util.FullPath("/run/ckpt")
	event := meta_cache.EntryInvalidation{
		Path:         oldPath,
		RenamedTo:    newPath,
		WasDirectory: true,
		Inode:        stored,
	}

	for _, foundBefore := range []bool{true, false} {
		wfs := newInvalidateTestWFS(t)
		dropped := recordKernelDrops(t, wfs)
		wfs.inodeToPath.Lookup("/run", 1, true, false, 7, true)
		wfs.inodeToPath.Lookup(oldPath, 1, true, false, stored, true)
		if foundBefore {
			wfs.inodeToPath.Lookup(newPath, 1, true, false, stored, true)
		}
		event.TsNs = time.Now().UnixNano()
		wfs.onEntryInvalidation(event)
		if got := slices.Contains(dropped(), "ckpt"); got != foundBefore {
			t.Errorf("new name looked up before the event: %v; dropped in the kernel: %v", foundBefore, dropped())
		}
	}
}

// A directory that is gone keeps its answer: a program still in it finds
// nothing there.
func TestRemovedDirectoryHasNothingInIt(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	path := util.FullPath("/run/gone")
	inode := wfs.inodeToPath.Lookup(path, 1, true, false, 42, true)
	entry := flushConditionEntry(1)
	wfs.inodeToPath.RemovePath(path, func(inode uint64) { wfs.rememberRemovedDir(inode, entry) })

	if code := wfs.Lookup(nil, &fuse.InHeader{NodeId: inode}, "f", &fuse.EntryOut{}); code != fuse.ENOENT {
		t.Errorf("lookup in a removed directory = %v, want ENOENT", code)
	}
	if code := wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: fuse.InHeader{NodeId: inode}, Mode: 0o755}, "d", &fuse.EntryOut{}); code != fuse.ENOENT {
		t.Errorf("mkdir in a removed directory = %v, want ENOENT", code)
	}
}
