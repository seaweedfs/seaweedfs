//go:build !freebsd

package mount

import (
	"cmp"
	"context"
	"os"
	"runtime"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	oldDirName = util.FullPath("/run/ckpt.tmp")
	newDirName = util.FullPath("/run/ckpt")
	dirNumber  = 42
)

// peerRenamesDir applies the event of another client's rename of the directory
// stored with the number dirNumber.
func peerRenamesDir(wfs *WFS, from, to util.FullPath) {
	peerRenamesNumberedDir(wfs, from, to, dirNumber)
}

func peerRenamesNumberedDir(wfs *WFS, from, to util.FullPath, number uint64) {
	peerRenamedDirAt(wfs, from, to, number, time.Now().UnixNano())
}

// peerRenamedDirAt is peerRenamesNumberedDir for a rename with this commit stamp, 0
// from a filer that stamps none.
func peerRenamedDirAt(wfs *WFS, from, to util.FullPath, number uint64, renamedNs int64) {
	wfs.onEntryInvalidation(meta_cache.EntryInvalidation{
		Path: from, RenamedTo: to, WasDirectory: true, Inode: number, TsNs: cmp.Or(renamedNs, time.Now().UnixNano()), RenamedNs: renamedNs,
	})
}

// Another client renames a directory this mount knows. A lookup of the new name
// can reach the filer before the event of the rename reaches the mount: the new
// name then gets an inode of its own, as the old name still has the
// directory's. The kernel goes on with both, and the event must take the
// directory from neither: every request in it would fail with ENOENT, a listing
// would end at once without an error, and an unlink would report success.
func TestDirectoryFoundBeforeTheEventOfItsRenameKeepsBothInodes(t *testing.T) {
	const movedOn = util.FullPath("/run/ckpt-1")
	for name, tc := range map[string]struct {
		then func(wfs *WFS, before, found uint64)
		path util.FullPath // of the directory afterwards, empty if it has none
	}{
		"nothing more": {then: func(*WFS, uint64, uint64) {}, path: newDirName},
		"renamed here": {then: func(wfs *WFS, _, _ uint64) { wfs.inodeToPath.MovePath(newDirName, movedOn, 0) }, path: movedOn},
		"renamed by a peer again": {then: func(wfs *WFS, _, _ uint64) {
			peerRenamesDir(wfs, newDirName, movedOn)
		}, path: movedOn},
		"found and renamed by a peer again": {then: func(wfs *WFS, _, _ uint64) {
			wfs.inodeToPath.Lookup(movedOn, 1, true, false, dirNumber, true)
			peerRenamesDir(wfs, newDirName, movedOn)
		}, path: movedOn},
		"found and renamed back": {then: func(wfs *WFS, _, _ uint64) {
			wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
			peerRenamesDir(wfs, newDirName, oldDirName)
		}, path: oldDirName},
		"removed": {then: func(wfs *WFS, _, _ uint64) { wfs.inodeToPath.RemovePath(newDirName, nil) }},
	} {
		for forgotten, forget := range map[string]func(wfs *WFS, before, found uint64) []uint64{
			"both held":             func(_ *WFS, before, found uint64) []uint64 { return []uint64{before, found} },
			"the earlier forgotten": func(wfs *WFS, before, found uint64) []uint64 { wfs.Forget(before, 1); return []uint64{found} },
			"the later forgotten":   func(wfs *WFS, before, found uint64) []uint64 { wfs.Forget(found, 1); return []uint64{before} },
		} {
			t.Run(name+", "+forgotten, func(t *testing.T) {
				wfs := newInvalidateTestWFS(t)
				before := wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
				found := wfs.inodeToPath.Lookup(newDirName, 1, true, false, dirNumber, true)
				if before == found {
					t.Fatal("both names got one inode: the case is gone")
				}
				peerRenamesDir(wfs, oldDirName, newDirName)
				held := forget(wfs, before, found)
				tc.then(wfs, before, found)

				for _, inode := range held {
					if path, _ := wfs.inodeToPath.GetPath(inode); path != tc.path {
						t.Errorf("inode %d leads to %q, want %q (looked up before the rename %d, after it %d)", inode, path, tc.path, before, found)
					}
				}
				for _, path := range []util.FullPath{oldDirName, newDirName, movedOn} {
					inode, taken := wfs.inodeToPath.GetInode(path)
					if taken != (path == tc.path) {
						t.Errorf("%s has an inode: %v, the directory is at %q", path, taken, tc.path)
					}
					if d := wfs.inodeToPath.dirStateOf(path); taken && (d == nil || d.path != path || d.sameAs != 0) {
						t.Errorf("the state of inode %d, which has %s: %+v", inode, path, d)
					}
				}
			})
		}
	}
}

// A program can have the directory open by either inode, and the kernel keeps the
// names and the listing it got there by the inode the program uses: a change in
// the directory has it drop them for both.
func TestChangeInADirectoryReachesTheKernelByBothInodes(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	before := wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
	found := wfs.inodeToPath.Lookup(newDirName, 1, true, false, dirNumber, true)
	peerRenamesDir(wfs, oldDirName, newDirName)

	var listings, lookups []uint64
	oldEntry, oldInode := kernelEntryNotify, kernelInodeNotify
	t.Cleanup(func() { kernelEntryNotify, kernelInodeNotify = oldEntry, oldInode })
	kernelEntryNotify = func(_ *fuse.Server, parent uint64, _ string) fuse.Status {
		lookups = append(lookups, parent)
		return fuse.OK
	}
	kernelInodeNotify = func(_ *fuse.Server, inode uint64, _, _ int64) fuse.Status {
		listings = append(listings, inode)
		return fuse.OK
	}
	wfs.fuseServer = &fuse.Server{}
	wfs.invalidateKernelDirListing(newDirName)
	wfs.invalidateKernelEntry(newDirName.Child("f"))
	both := slices.Sorted(slices.Values([]uint64{before, found}))
	for what, got := range map[string][]uint64{"listing": listings, "lookup": lookups} {
		if slices.Sort(got); !slices.Equal(got, both) {
			t.Errorf("the kernel drops the %s of inodes %v, the directory has %d and %d", what, got, before, found)
		}
	}
}

// The kernel drops the listing it keeps for a change made here only by the inode
// the change is made through. A program in the directory by the other inode would
// go on without a file made on the same machine, so nothing is kept for either.
func TestListingOfADirectoryHeldByTwoInodesIsNotKept(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.dhMap = NewDirectoryHandleToInode()
	check := func(when string, keeps bool, inodes ...uint64) {
		t.Helper()
		for _, inode := range inodes {
			out := &fuse.OpenOut{}
			if code := wfs.OpenDir(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: inode}}, out); code != fuse.OK {
				t.Fatalf("%s: opendir = %v", when, code)
			}
			if kept := out.OpenFlags&fuse.FOPEN_CACHE_DIR != 0; kept != keeps {
				t.Errorf("%s: the kernel keeps the listing of inode %d: %v, want %v", when, inode, kept, keeps)
			}
		}
	}
	before := wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
	found := wfs.inodeToPath.Lookup(newDirName, 1, true, false, dirNumber, true)
	check("before the event", true, before, found)
	peerRenamesDir(wfs, oldDirName, newDirName)
	check("both held", false, before, found)
	wfs.Forget(found, 1)
	check("one forgotten", true, before)
}

// A lookup can find another directory at the new name before the event arrives
// that took the renamed one away from there. The inode of that name goes on with
// it. The one from before the rename must not: a program that is in the renamed
// directory would write into the other one.
func TestInodeOfARenamedDirectoryDoesNotLeadToALaterOne(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	before := wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
	found := wfs.inodeToPath.Lookup(newDirName, 1, true, false, dirNumber, true)
	peerRenamesDir(wfs, oldDirName, newDirName)
	for _, tc := range []struct {
		number uint64
		path   util.FullPath
	}{{dirNumber, newDirName}, {dirNumber + 10, ""}, {dirNumber, ""}} {
		wfs.inodeToPath.Lookup(newDirName, 1, true, false, tc.number, true)
		if path, _ := wfs.inodeToPath.GetPath(before); path != tc.path {
			t.Errorf("after a lookup found directory %d, the earlier inode leads to %q, want %q", tc.number, path, tc.path)
		}
		if path, _ := wfs.inodeToPath.GetPath(found); path != newDirName {
			t.Errorf("after a lookup found directory %d, the inode of the name leads to %q", tc.number, path)
		}
	}
	wfs.Forget(found, 4)
	if inode, taken := wfs.inodeToPath.GetInode(newDirName); taken {
		t.Errorf("inode %d has the name of the forgotten directory", inode)
	}
}

// The kernel can learn of the other directory from a listing of the parent as
// well, without a lookup. But the handle can also have read an entry before the
// rename, of a directory the renamed one replaced.
func TestInodeOfARenamedDirectoryDoesNotLeadToAListedOne(t *testing.T) {
	const other = dirNumber + 10
	for name, tc := range map[string]struct {
		listed, now uint64 // the directory in the listing, and the one that has the name
		path        util.FullPath
	}{
		"itself":           {dirNumber, dirNumber, newDirName},
		"a later one":      {other, other, ""},
		"one it was over":  {other, dirNumber, newDirName},
		"one before later": {other, other + 1, ""},
	} {
		t.Run(name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			wfs.dhMap = NewDirectoryHandleToInode()
			parent := wfs.inodeToPath.Lookup("/run", 1, true, false, 7, true)
			before := wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
			wfs.inodeToPath.Lookup(newDirName, 1, true, false, dirNumber, true)
			peerRenamesDir(wfs, oldDirName, newDirName)
			entryOf := func(number uint64) *filer.Entry {
				return &filer.Entry{FullPath: newDirName, Attr: filer.Attr{Mode: os.ModeDir | 0o755, Inode: number}}
			}
			if err := wfs.metaCache.InsertEntry(context.Background(), entryOf(tc.now), 0); err != nil {
				t.Fatal(err)
			}
			wfs.inodeToPath.MarkChildrenCached("/run")

			dhid, dh := wfs.AcquireDirectoryHandle()
			dh.entryStream = append(dh.entryStream, entryOf(tc.listed), &filer.Entry{FullPath: "/run/z"})
			sink := &benchSink{plus: true, takesRef: true, sinkLimit: 1}
			in := &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: parent}, Fh: uint64(dhid), Offset: directoryStreamBaseOffset, Size: 4096}
			if code := wfs.doReadDirectory(context.Background(), in, sink, true); code != fuse.OK || sink.count != 1 {
				t.Fatalf("the listing: %v, %d entries", code, sink.count)
			}
			if path, _ := wfs.inodeToPath.GetPath(before); path != tc.path {
				t.Errorf("the earlier inode leads to %q, want %q", path, tc.path)
			}
		})
	}
}

// A change made here shows by both inodes: in the times and the link count of
// the directory, also after the kernel forgot the one with the name, and in a
// listing the kernel kept since before the event.
func TestLocalChangeInADirectoryShowsByBothInodes(t *testing.T) {
	for _, writeback := range []bool{false, true} {
		wfs := newInvalidateTestWFS(t)
		wfs.option.WritebackCache = writeback
		wfs.dirTimes = newDirTimes(func(uint64, util.FullPath, time.Time) {}, time.Hour)
		listings := make(chan uint64, 2)
		old := kernelInodeNotify
		t.Cleanup(func() { kernelInodeNotify = old })
		kernelInodeNotify = func(_ *fuse.Server, inode uint64, _, _ int64) fuse.Status {
			listings <- inode
			return fuse.OK
		}

		before := wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
		wfs.inodeToPath.AdjustSubdirCount(oldDirName, 1)
		found := wfs.inodeToPath.Lookup(newDirName, 1, true, false, dirNumber, true)
		wfs.inodeToPath.AdjustSubdirCount(newDirName, 1)
		peerRenamesDir(wfs, oldDirName, newDirName)
		wfs.fuseServer = &fuse.Server{}
		wfs.touchDirMtimeCtimeBest(newDirName)

		var dropped []uint64
		for range 2 {
			select {
			case inode := <-listings:
				dropped = append(dropped, inode)
			case <-time.After(5 * time.Second):
				t.Fatalf("writeback %v: the kernel drops the listing of %v, the directory has %d and %d", writeback, dropped, before, found)
			}
		}
		if slices.Sort(dropped); !slices.Equal(dropped, slices.Sorted(slices.Values([]uint64{before, found}))) {
			t.Errorf("writeback %v: the kernel drops the listing of %v, the directory has %d and %d", writeback, dropped, before, found)
		}
		times := make(map[uint64]time.Time)
		for _, inode := range []uint64{before, found} {
			times[inode], _ = wfs.dirMtimeOverlay(inode)
		}
		if times[before].IsZero() || !times[before].Equal(times[found]) {
			t.Errorf("writeback %v: the directory changed at %v by the earlier inode, at %v by the later", writeback, times[before], times[found])
		}
		wfs.Forget(found, 1)
		if count := wfs.inodeToPath.GetSubdirCount(newDirName); count != 2 {
			t.Errorf("writeback %v: %d directories in it, want 2", writeback, count)
		}
		if kept, _ := wfs.dirMtimeOverlay(before); writeback && !kept.Equal(times[before]) {
			t.Errorf("the directory changed at %v after the later inode went, at %v before", kept, times[before])
		}
	}
}

// A lookup can find a later directory while a listing still asks for the one it had.
func TestListingLeavesTheDirectoryALookupFound(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
	wfs.inodeToPath.Lookup(newDirName, 1, true, false, dirNumber, true)
	peerRenamesDir(wfs, oldDirName, newDirName)
	seenNs, another := wfs.inodeToPath.ListedAnother(newDirName, dirNumber+1)
	if !another {
		t.Fatal("the listed directory is not another one")
	}
	wfs.inodeToPath.Lookup(newDirName, 1, true, false, dirNumber+2, true)
	if wfs.inodeToPath.FoundDirectory(newDirName, seenNs, dirNumber+1, 0, 0) {
		t.Error("the listing replaced what the lookup found")
	}
	if d := wfs.inodeToPath.dirStateOf(newDirName); d.fileInode != dirNumber+2 {
		t.Errorf("the directory counts as number %d, the lookup found %d", d.fileInode, dirNumber+2)
	}
}

// The event of the removal can come while a listing asks for what has the name now.
// It tells of no later directory, so the one asked for counts.
func TestListingFindsTheDirectoryAfterTheEventOfTheRemoval(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	before := wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
	wfs.inodeToPath.Lookup(newDirName, 1, true, false, dirNumber, true)
	peerRenamesDir(wfs, oldDirName, newDirName)
	seenNs, another := wfs.inodeToPath.ListedAnother(newDirName, dirNumber+1)
	if !another {
		t.Fatal("the listed directory is not another one")
	}
	wfs.inodeToPath.ForgetFileInode(newDirName, dirNumber)
	if !wfs.inodeToPath.FoundDirectory(newDirName, seenNs, dirNumber+1, 0, 0) {
		t.Error("the listing did not note the directory it found")
	}
	if path, code := wfs.inodeToPath.GetPath(before); code == fuse.OK {
		t.Errorf("the inode of the removed directory leads to %s", path)
	}
}

// A handle of an exported mount leads to the directory by the inode it had first,
// long after the kernel forgot that one, so there it takes the new name over.
func TestExportedDirectoryKeepsItsInode(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.inodeToPath.RetainForgotten(16)
	before := wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
	wfs.inodeToPath.Lookup(newDirName, 1, true, false, dirNumber, true)
	peerRenamesDir(wfs, oldDirName, newDirName)
	wfs.Forget(before, 1)
	if path, retained := wfs.inodeToPath.GetForgottenPath(before); !retained || path != newDirName {
		t.Errorf("the forgotten inode leads to %q, want %s", path, newDirName)
	}
}

// Another client renames a directory over an empty one that this mount knows. The
// kernel goes on with the inode of the empty one for as long as it trusts its
// lookup, and what it asks of that inode has to send it back to the name.
func TestDirectoryAnotherClientRenamedOverIsResolvedAgain(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("only Linux resolves a name again on ESTALE")
	}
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
			moved := wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
			empty := wfs.inodeToPath.Lookup(newDirName, 1, true, false, dirNumber+10, true)
			peerRenamesDir(wfs, oldDirName, newDirName)
			if path, _ := wfs.inodeToPath.GetPath(moved); path != newDirName {
				t.Fatalf("the renamed directory is at %q, want %s", path, newDirName)
			}
			if code := tc.call(wfs, empty); code != fuse.Status(syscall.ESTALE) {
				t.Errorf("%s in the replaced directory = %v, want ESTALE", tc.name, code)
			}
		})
	}
}

// The kernel does not redo a mkdir, mknod, symlink or link when the lookup of the
// new name in the directory ends with ESTALE, so the event has it drop the name
// of the directory as well: the next one looks the directory up again.
func TestRenameEventDropsTheKernelsLookupOfTheReplacedDirectory(t *testing.T) {
	for name, tc := range map[string]struct {
		atNewName uint64 // the number of the directory seen there before the event
		dropped   bool
	}{
		"nothing seen there":      {0, false},
		"the directory itself":    {dirNumber, false},
		"an empty one it is over": {dirNumber + 10, true},
	} {
		wfs := newInvalidateTestWFS(t)
		dropped := recordKernelDrops(t, wfs)
		wfs.inodeToPath.Lookup("/run", 1, true, false, 7, true)
		wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
		if tc.atNewName != 0 {
			wfs.inodeToPath.Lookup(newDirName, 1, true, false, tc.atNewName, true)
		}
		peerRenamesDir(wfs, oldDirName, newDirName)
		if got := dropped(); slices.Contains(got, "ckpt") != tc.dropped || !slices.Contains(got, "ckpt.tmp") {
			t.Errorf("%s: dropped in the kernel: %v", name, got)
		}
	}
}

// A directory that is gone keeps its answer: a program still in it finds
// nothing there. rm -rf passes over ENOENT, which it gets where another client
// was faster, and not over ESTALE.
func TestRemovedDirectoryHasNothingInIt(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	before := wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
	found := wfs.inodeToPath.Lookup(newDirName, 1, true, false, dirNumber, true)
	peerRenamesDir(wfs, oldDirName, newDirName)
	wfs.option.WritebackCache = true
	wfs.touchDirMtimeCtimeBest(newDirName)
	changed, _ := wfs.dirMtimeOverlay(found)
	entry := flushConditionEntry(1)
	wfs.inodeToPath.RemovePath(newDirName, func(inode uint64) { wfs.rememberRemovedDir(inode, entry) })

	for _, inode := range []uint64{before, found} {
		if code := wfs.Lookup(nil, &fuse.InHeader{NodeId: inode}, "f", &fuse.EntryOut{}); code != fuse.ENOENT {
			t.Errorf("lookup in a removed directory = %v, want ENOENT", code)
		}
		if code := wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: fuse.InHeader{NodeId: inode}, Mode: 0o755}, "d", &fuse.EntryOut{}); code != fuse.ENOENT {
			t.Errorf("mkdir in a removed directory = %v, want ENOENT", code)
		}
		if code := wfs.GetAttr(nil, &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: inode}}, &fuse.AttrOut{}); code != fuse.OK {
			t.Errorf("stat of a removed directory a program is in = %v", code)
		}
		if kept, ok := wfs.dirMtimeOverlay(inode); !ok || !kept.Equal(changed) {
			t.Errorf("the time of the last change in the directory is %v, want %v", kept, changed)
		}
	}
}

// The same for one that another client removed: its inode keeps the name, and
// what is asked for in it is looked for there.
func TestDirectoryAnotherClientRemovedIsNotStale(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.dhMap = NewDirectoryHandleToInode()
	inode := wfs.inodeToPath.Lookup(newDirName, 1, true, false, dirNumber, true)
	wfs.onEntryInvalidation(meta_cache.EntryInvalidation{
		Path: newDirName, Deleted: true, WasDirectory: true, Inode: dirNumber, TsNs: time.Now().UnixNano(),
	})
	if path, _ := wfs.inodeToPath.GetPath(inode); path != newDirName {
		t.Errorf("the inode of the removed directory leads to %q, want %s", path, newDirName)
	}
	if code := wfs.OpenDir(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: inode}}, &fuse.OpenOut{}); code != fuse.OK {
		t.Errorf("opendir of a directory another client removed = %v", code)
	}
}

// The rename of a directory comes here as one event for each entry, the
// directory's own first. Until that of a file in it is here, the inode the
// kernel knew the file by goes by the old name. A link of the file by the new
// name has Linux look it up again then, as an open does: ENOENT would be final.
func TestLinkOfAFileWhoseDirectoryAnotherClientRenamed(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.option.FilerMountRootPath = "/"
	startFakeFiler(t, wfs, &vanishedNameFiler{})
	dir := wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
	file := wfs.inodeToPath.Lookup(oldDirName.Child("f"), 1, false, false, dirNumber+1, true)
	peerRenamesDir(wfs, oldDirName, newDirName)
	if path, _ := wfs.inodeToPath.GetPath(dir); path != newDirName {
		t.Fatalf("the renamed directory is at %q, want %s", path, newDirName)
	}

	link := &fuse.LinkIn{InHeader: fuse.InHeader{NodeId: dir}, Oldnodeid: file}
	if code := wfs.Link(nil, link, "g", &fuse.EntryOut{}); code != staleStatus() {
		t.Errorf("link = %v, want %v", code, staleStatus())
	}
	if path, _ := wfs.inodeToPath.GetPath(file); path != oldDirName.Child("f") {
		t.Errorf("the file is at %q, want its old name for the event to move", path)
	}
}
