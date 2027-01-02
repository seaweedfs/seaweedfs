//go:build !freebsd

package mount

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// The directories below the renamed one go along with it, as they do in the
// kernel: a request in one of them can be here before the event for it is.
func TestDirectoryInARenamedOneGoesAlong(t *testing.T) {
	const oldSub, newSub, subNumber = oldDirName + "/sub", newDirName + "/sub", dirNumber + 1
	renameOthers := func(wfs *WFS, from, to util.FullPath, count uint64) {
		for n := range count {
			other := util.FullPath(fmt.Sprintf("/other-%d", n))
			wfs.inodeToPath.Lookup(from+other, 1, true, false, 1000+n, true)
			peerRenamesNumberedDir(wfs, from+other, to+other, 1000+n)
		}
	}
	for name, tc := range map[string]struct {
		then func(wfs *WFS)
		path util.FullPath // of the directory in it, before the event for it
		late util.FullPath // and after that event
	}{
		"nothing more": {then: func(*WFS) {}, path: newSub, late: newSub},
		"renamed on": {then: func(wfs *WFS) {
			peerRenamesDir(wfs, newDirName, "/run/ckpt-1")
		}, path: "/run/ckpt-1/sub", late: "/run/ckpt-1/sub"},
		"renamed with the one above": {then: func(wfs *WFS) {
			peerRenamesNumberedDir(wfs, "/run", "/ran", 7)
		}, path: "/ran/ckpt/sub", late: "/ran/ckpt/sub"},
		"others renamed since":   {then: func(wfs *WFS) { renameOthers(wfs, "/run", "", maxDirMoves-1) }, path: newSub, late: newSub},
		"too many renamed since": {then: func(wfs *WFS) { renameOthers(wfs, "/run", "", maxDirMoves) }, path: oldSub, late: newSub},
		"many more in it":        {then: func(wfs *WFS) { renameOthers(wfs, oldDirName, newDirName, 2*maxDirMoves) }, path: newSub, late: newSub},
		"later ones at the old names": {then: func(wfs *WFS) {
			wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber+10, true)
			wfs.inodeToPath.Lookup(oldSub, 1, true, false, subNumber+10, true)
		}, path: oldSub, late: oldSub},
		"found at the new name": {then: func(wfs *WFS) {
			wfs.inodeToPath.Lookup(newSub, 1, true, false, subNumber, true)
		}, path: newSub, late: newSub},
		"found at the new name and renamed on": {then: func(wfs *WFS) {
			wfs.inodeToPath.Lookup(newSub, 1, true, false, subNumber, true)
			peerRenamesNumberedDir(wfs, oldSub, newSub, subNumber)
			peerRenamesDir(wfs, newDirName, "/run/ckpt-1")
		}, path: "/run/ckpt-1/sub", late: "/run/ckpt-1/sub"},
		"another one at the new name": {then: func(wfs *WFS) {
			wfs.inodeToPath.Lookup(newSub, 1, true, false, subNumber+10, true)
		}, path: oldSub, late: newSub},
	} {
		t.Run(name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			wfs.inodeToPath.Lookup("/run", 1, true, false, 7, true)
			wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
			sub := wfs.inodeToPath.Lookup(oldSub, 1, true, false, subNumber, true)
			below := wfs.inodeToPath.Lookup(oldSub+"/below", 1, true, false, subNumber+1, true)
			file := wfs.inodeToPath.Lookup(oldSub+"/f", 1, false, false, subNumber+2, true)
			peerRenamesDir(wfs, oldDirName, newDirName)
			tc.then(wfs)

			check := func(when string, want util.FullPath) {
				t.Helper()
				if path, _ := wfs.inodeToPath.GetPath(sub); path != want {
					t.Errorf("%s: it is at %q, want %s", when, path, want)
				}
				if inode, _ := wfs.inodeToPath.GetInode(want); inode != sub && !strings.HasPrefix(name, "found at the new name") {
					t.Errorf("%s: %s has inode %d, not %d", when, want, inode, sub)
				}
				if d := wfs.inodeToPath.dirStateOf(want); d == nil || d.path != want {
					t.Errorf("%s: the state of %s is %+v", when, want, d)
				}
			}
			check("before its event", tc.path)
			if path, _ := wfs.inodeToPath.GetPath(below); name == "nothing more" && path != newSub+"/below" {
				t.Errorf("the one below it is at %q", path)
			}
			if path, _ := wfs.inodeToPath.GetPath(file); path != oldSub+"/f" {
				t.Errorf("a file in it is at %q before its event", path)
			}
			peerRenamesNumberedDir(wfs, oldSub, newSub, subNumber)
			check("after its event", tc.late)
		})
	}
}

// What got to the old name after the rename does not go along.
func TestDirectoryAtTheOldNameSinceStaysThere(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.inodeToPath.Lookup("/run", 1, true, false, 7, true)
	wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
	moved := wfs.inodeToPath.Lookup("/run/other", 1, true, false, dirNumber+1, true)
	peerRenamesDir(wfs, oldDirName, newDirName)
	wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber+2, true)
	found := wfs.inodeToPath.Lookup(oldDirName+"/found", 1, true, false, dirNumber+3, true)
	listed := wfs.inodeToPath.LookupListed(0, oldDirName+"/listed", 1, true, false, dirNumber+4, 0, wfs.inodeToPath.DirMoves())
	wfs.inodeToPath.MovePath("/run/other", oldDirName+"/moved", 0)
	for inode, want := range map[uint64]util.FullPath{found: oldDirName + "/found", listed: oldDirName + "/listed", moved: oldDirName + "/moved"} {
		if path, _ := wfs.inodeToPath.GetPath(inode); path != want {
			t.Errorf("it is at %q, want %s", path, want)
		}
	}
}

// Nor does what another client renamed to there since, in the events of two filers
// that come in another order than the renames were made.
func TestDirectoryRenamedToTheOldNameSinceStaysThere(t *testing.T) {
	const later = oldDirName + "/later"
	wfs := newInvalidateTestWFS(t)
	wfs.inodeToPath.Lookup("/run", 1, true, false, 7, true)
	wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
	inode := wfs.inodeToPath.Lookup("/run/other", 1, true, false, dirNumber+1, true)
	renamedNs := time.Now().UnixNano()
	peerRenamedDirAt(wfs, "/run/other", later, dirNumber+1, renamedNs+1)
	peerRenamedDirAt(wfs, oldDirName, newDirName, dirNumber, renamedNs)
	if path, _ := wfs.inodeToPath.GetPath(inode); path != later {
		t.Errorf("it is at %q, want %s", path, later)
	}
}

// By the old name a lookup in it would find nothing, an unlink would take the file
// for gone, and the filer would make the old directory again for a mkdir.
func TestRequestInADirectoryInARenamedOneGoesByItsNewName(t *testing.T) {
	wfs, _ := newCreateTestWFS(t)
	fake := &renameRaceFiler{entries: storedDirs("/run", oldDirName, oldDirName+"/sub")}
	startFakeFiler(t, wfs, fake)
	wfs.inodeToPath.Lookup("/run", 1, true, false, 7, true)
	dir := callerHeader(wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true), 0, 0)
	var sub fuse.EntryOut
	if code := wfs.Lookup(nil, &dir, "sub", &sub); code != fuse.OK {
		t.Fatalf("lookup of the directory = %v", code)
	}
	renamed := storedDirs("/run", newDirName, newDirName+"/sub")
	renamed[newDirName+"/sub/f"] = &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Mtime: 1, Crtime: 1}}
	fake.swapEntries(renamed)
	peerRenamesDir(wfs, oldDirName, newDirName)

	header := callerHeader(sub.NodeId, 0, 0)
	if code := wfs.Lookup(nil, &header, "f", &fuse.EntryOut{}); code != fuse.OK {
		t.Errorf("lookup = %v", code)
	}
	if code := wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: header, Mode: 0o755}, "d", &fuse.EntryOut{}); code != fuse.OK {
		t.Errorf("mkdir = %v", code)
	}
	if code := wfs.Unlink(nil, &header, "f"); code != fuse.OK {
		t.Errorf("unlink = %v", code)
	}
	if fake.stored(newDirName+"/sub/d") == nil || fake.stored(newDirName+"/sub/f") != nil {
		t.Errorf("the requests went elsewhere: %+v", fake.recorded())
	}
}

// storedDirs are the entries of these directories, stored now.
func storedDirs(paths ...util.FullPath) map[util.FullPath]*filer_pb.Entry {
	entries := make(map[util.FullPath]*filer_pb.Entry)
	for _, path := range paths {
		entries[path] = &filer_pb.Entry{
			Name: path.Name(), IsDirectory: true, CommitTsNs: time.Now().UnixNano(),
			Attributes: &filer_pb.FuseAttributes{FileMode: 0o755 | 1<<31, Mtime: 1, Crtime: 1},
		}
	}
	return entries
}

// tellingFiler answers a create with its event.
type tellingFiler struct{ *renameRaceFiler }

func (s tellingFiler) CreateEntry(ctx context.Context, r *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	r.Entry.CommitTsNs = time.Now().UnixNano()
	resp, err := s.renameRaceFiler.CreateEntry(ctx, r)
	if err == nil && resp.Error == "" {
		resp.MetadataEvent = &filer_pb.SubscribeMetadataResponse{
			Directory: r.Directory, TsNs: time.Now().UnixNano(),
			EventNotification: &filer_pb.EventNotification{NewEntry: r.Entry, NewParentPath: r.Directory},
		}
	}
	return resp, err
}

// The other client makes the old name again at once, with a directory of the same
// name in it. By the inode the kernel still has for the old name, this mount can
// learn of that one before the event of the rename is here, or make it itself. It
// did not go along, and what a program puts into it belongs there.
func TestDirectoryMadeAgainUnderTheOldNameStaysThere(t *testing.T) {
	const sub = oldDirName + "/sub"
	for name, learn := range map[string]func(wfs *WFS, dir fuse.InHeader) fuse.Status{
		"looked up": func(wfs *WFS, dir fuse.InHeader) fuse.Status {
			return wfs.Lookup(nil, &dir, "sub", &fuse.EntryOut{})
		},
		"listed": func(wfs *WFS, dir fuse.InHeader) fuse.Status {
			wfs.dhMap = NewDirectoryHandleToInode()
			dhid, _ := wfs.AcquireDirectoryHandle()
			return wfs.doReadDirectory(context.Background(), &fuse.ReadIn{InHeader: dir, Fh: uint64(dhid), Size: 1 << 20}, &benchSink{plus: true, takesRef: true, sinkLimit: 16}, true)
		},
		"made here": func(wfs *WFS, dir fuse.InHeader) fuse.Status {
			return wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: dir, Mode: 0o755}, "sub", &fuse.EntryOut{})
		},
		"renamed here": func(wfs *WFS, _ fuse.InHeader) fuse.Status {
			wfs.inodeToPath.Lookup("/run/other", 1, true, false, dirNumber+5, true)
			renamedHere(t, wfs, "/run/other", sub, dirNumber+5, true)
			return fuse.OK
		},
	} {
		t.Run(name, func(t *testing.T) {
			wfs, _ := newCreateTestWFS(t)
			fake := &renameRaceFiler{entries: storedDirs("/run", newDirName, newDirName+"/sub")}
			renamedNs := time.Now().UnixNano()
			made := storedDirs(oldDirName, sub)
			if name == "made here" {
				delete(made, sub)
			}
			maps.Copy(fake.entries, made)
			startFakeFiler(t, wfs, tellingFiler{fake})
			wfs.inodeToPath.Lookup("/run", 1, true, false, 7, true)
			if code := learn(wfs, callerHeader(wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true), 0, 0)); code != fuse.OK {
				t.Fatalf("it is not found: %v", code)
			}
			inode, _ := wfs.inodeToPath.GetInode(sub)
			peerRenamedDirAt(wfs, oldDirName, newDirName, dirNumber, renamedNs)

			if code := wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: callerHeader(inode, 0, 0), Mode: 0o755}, "d", &fuse.EntryOut{}); code != fuse.OK {
				t.Errorf("mkdir = %v", code)
			}
			if fake.stored(sub+"/d") == nil || fake.stored(newDirName+"/sub/d") != nil {
				t.Errorf("the request went elsewhere: %+v", fake.recorded())
			}
		})
	}
}

// overtakenFiler has the event of a rename come in while its answer to a request in
// the renamed directory, from before the rename, is on the way. The log position of
// a create is past the rename's: events that are appended late are given later ones.
type overtakenFiler struct {
	tellingFiler
	rename func()
}

func (s overtakenFiler) LookupDirectoryEntry(ctx context.Context, r *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	resp, err := s.tellingFiler.LookupDirectoryEntry(ctx, r)
	if r.Name == "sub" {
		s.rename()
	}
	return resp, err
}

func (s overtakenFiler) CreateEntry(ctx context.Context, r *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	resp, err := s.tellingFiler.CreateEntry(ctx, r)
	s.rename()
	if event := resp.GetMetadataEvent(); event != nil {
		event.TsNs = time.Now().UnixNano()
	}
	return resp, err
}

func (s overtakenFiler) ListEntries(r *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	err := s.tellingFiler.ListEntries(r, stream)
	s.rename()
	return err
}

// What a request found, or made, before the rename went along, also when the event
// of the rename comes in before the request has entered it.
func TestDirectoryFoundWhileTheOneAboveIsRenamedGoesAlong(t *testing.T) {
	const sub = oldDirName + "/sub"
	list := func(wfs *WFS, dir fuse.InHeader) fuse.Status {
		wfs.dhMap = NewDirectoryHandleToInode()
		dhid, _ := wfs.AcquireDirectoryHandle()
		return new(listedPlus).read(wfs, dir.NodeId, dhid, true)
	}
	lookup := func(wfs *WFS, dir fuse.InHeader) fuse.Status {
		return wfs.Lookup(nil, &dir, "sub", &fuse.EntryOut{})
	}
	for name, tc := range map[string]struct {
		request func(wfs *WFS, dir fuse.InHeader) fuse.Status
		known   bool
	}{
		"looked up again": {lookup, true},
		"looked up":       {lookup, false},
		"listed":          {list, false},
		"made here": {func(wfs *WFS, dir fuse.InHeader) fuse.Status {
			return wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: dir, Mode: 0o755}, "sub", &fuse.EntryOut{})
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			wfs, _ := newCreateTestWFS(t)
			fake := &renameRaceFiler{entries: storedDirs("/run", oldDirName, sub)}
			fake.entries[sub].Attributes.Inode = dirNumber + 1
			rename := sync.OnceFunc(func() {
				fake.mu.Lock()
				fake.entries[newDirName], fake.entries[newDirName+"/sub"] = fake.entries[oldDirName], fake.entries[sub]
				delete(fake.entries, oldDirName)
				delete(fake.entries, sub)
				fake.mu.Unlock()
				peerRenamesDir(wfs, oldDirName, newDirName)
			})
			if name == "made here" {
				delete(fake.entries, sub)
			}
			startFakeFiler(t, wfs, overtakenFiler{tellingFiler{fake}, rename})
			wfs.inodeToPath.Lookup("/run", 1, true, false, 7, true)
			dir := callerHeader(wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true), 0, 0)
			if tc.known {
				wfs.inodeToPath.Lookup(sub, 1, true, false, dirNumber+1, true)
			}
			if code := tc.request(wfs, dir); code != fuse.OK {
				t.Fatalf("the request failed with %v", code)
			}
			inode, found := wfs.inodeToPath.GetInode(sub)
			if !found {
				inode, _ = wfs.inodeToPath.GetInode(newDirName + "/sub")
			}
			if path, _ := wfs.inodeToPath.GetPath(inode); path != newDirName+"/sub" {
				t.Errorf("it is at %q before its event", path)
			}
		})
	}
}

// A rename from before a directory was at its name does not move it: neither one
// entered by its handle, nor one whose name passes to another inode of it.
func TestEarlierRenameOfTheNameAboveMovesNothing(t *testing.T) {
	const sub = oldDirName + "/sub"
	table := func(t *testing.T) *WFS {
		wfs := newInvalidateTestWFS(t)
		wfs.inodeToPath.Lookup("/run", 1, true, false, 7, true)
		wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
		return wfs
	}
	check := func(t *testing.T, wfs *WFS, inode uint64) {
		t.Helper()
		if path, _ := wfs.inodeToPath.GetPath(inode); path != sub {
			t.Errorf("it is at %q, want %s", path, sub)
		}
	}
	t.Run("entered by its handle", func(t *testing.T) {
		wfs := table(t)
		peerRenamesDir(wfs, oldDirName, newDirName)
		wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber+1, true)
		if !wfs.inodeToPath.LookupHandle(sub, dirNumber+2, true, 0, wfs.inodeToPath.DirMoves()) {
			t.Fatal("the handle is refused")
		}
		check(t, wfs, dirNumber+2)
	})
	t.Run("known, and found again by its handle", func(t *testing.T) {
		wfs := table(t)
		renamedNs := time.Now().UnixNano()
		inode := wfs.inodeToPath.LookupStored(0, sub, 1, true, false, dirNumber+2, true, renamedNs-1, wfs.inodeToPath.DirMoves())
		if !wfs.inodeToPath.LookupHandle(sub, inode, true, renamedNs+1, wfs.inodeToPath.DirMoves()) {
			t.Fatal("the handle is refused")
		}
		peerRenamedDirAt(wfs, oldDirName, newDirName, dirNumber, renamedNs)
		check(t, wfs, inode)
	})
	t.Run("its name passed on", func(t *testing.T) {
		wfs := table(t)
		const before, joined = util.FullPath("/run/before"), util.FullPath("/run/joined")
		earlier := wfs.inodeToPath.Lookup(before, 1, true, false, dirNumber+2, true)
		later := wfs.inodeToPath.Lookup(joined, 1, true, false, dirNumber+2, true)
		peerRenamesNumberedDir(wfs, before, joined, dirNumber+2)
		peerRenamesDir(wfs, oldDirName, newDirName)
		wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber+1, true)
		peerRenamesNumberedDir(wfs, joined, sub, dirNumber+2)
		check(t, wfs, earlier)
		wfs.inodeToPath.Forget(later, 1, nil, nil)
		check(t, wfs, earlier)
	})
	t.Run("its name passed on, the rename was of another one", func(t *testing.T) {
		wfs := table(t)
		const before = util.FullPath("/run/before")
		earlier := wfs.inodeToPath.Lookup(before, 1, true, false, dirNumber+2, true)
		wfs.inodeToPath.dirStateOf(before).fileInodeNs = time.Now().Add(-time.Hour).UnixNano()
		later := wfs.inodeToPath.Lookup(sub, 1, true, false, dirNumber+2, true)
		peerRenamesNumberedDir(wfs, before, sub, dirNumber+2)
		wfs.inodeToPath.Forget(later, 1, nil, nil)
		peerRenamedDirAt(wfs, sub, "/run/away", dirNumber+3, time.Now().Add(-time.Minute).UnixNano())
		check(t, wfs, earlier)
	})
}

// Nothing tells what went along from what was made since when the filer does not
// stamp its entries: then the event of each directory is waited for.
func TestDirectoryInOneThatAnOlderFilerRenamed(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.inodeToPath.Lookup("/run", 1, true, false, 7, true)
	wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
	sub := wfs.inodeToPath.Lookup(oldDirName+"/sub", 1, true, false, dirNumber+1, true)
	peerRenamedDirAt(wfs, oldDirName, newDirName, dirNumber, 0)
	if path, _ := wfs.inodeToPath.GetPath(sub); path != oldDirName+"/sub" {
		t.Errorf("it is at %q before its event", path)
	}
	peerRenamedDirAt(wfs, oldDirName+"/sub", newDirName+"/sub", dirNumber+1, 0)
	if path, _ := wfs.inodeToPath.GetPath(sub); path != newDirName+"/sub" {
		t.Errorf("it is at %q after its event", path)
	}
}

// The files in it go along as well, and have their old names here until their own
// events come. A request that changes one waits for that: by the old name, an open
// found the file in the cached listing of the directory, and what was written was
// refused at the close; a chmod failed with ENOENT, which is final. Linux looks a
// path up again once, on ESTALE: an event that came in between made that fail too.
func TestChangeOfAFileInARenamedDirectory(t *testing.T) {
	const oldSub, newSub, fileNumber = oldDirName + "/sub", newDirName + "/sub", dirNumber + 2
	setAttr := func(attr fuse.SetAttrInCommon) func(*WFS, fuse.InHeader) fuse.Status {
		return func(wfs *WFS, file fuse.InHeader) fuse.Status {
			attr.InHeader = file
			return wfs.SetAttr(nil, &fuse.SetAttrIn{SetAttrInCommon: attr}, &fuse.AttrOut{})
		}
	}
	open := func(flags uint32) func(*WFS, fuse.InHeader) fuse.Status {
		return func(wfs *WFS, file fuse.InHeader) fuse.Status {
			var out fuse.OpenOut
			code := wfs.Open(nil, &fuse.OpenIn{InHeader: file, Flags: flags}, &out)
			if fh := wfs.GetHandle(FileHandleId(out.Fh)); flags != syscall.O_RDONLY && code == fuse.OK && fh.FullPath() != newSub+"/f" {
				t.Errorf("it is open to write at %s", fh.FullPath())
			}
			return code
		}
	}
	for name, change := range map[string]func(*WFS, fuse.InHeader) fuse.Status{
		"open to read":  open(syscall.O_RDONLY),
		"open to write": open(syscall.O_WRONLY | syscall.O_APPEND),
		"chmod":         setAttr(fuse.SetAttrInCommon{Valid: fuse.FATTR_MODE, Mode: 0o600}),
		"truncate":      setAttr(fuse.SetAttrInCommon{Valid: fuse.FATTR_SIZE}),
		"setxattr": func(wfs *WFS, file fuse.InHeader) fuse.Status {
			return wfs.SetXAttr(nil, &fuse.SetXAttrIn{InHeader: file}, "user.a", []byte("1"))
		},
		"removexattr": func(wfs *WFS, file fuse.InHeader) fuse.Status {
			return wfs.RemoveXAttr(nil, &file, "user.b")
		},
	} {
		for listing, cached := range map[string]bool{"listed": true, "not listed": false} {
			t.Run(name+", "+listing, func(t *testing.T) {
				wfs, _ := newCreateTestWFS(t)
				wfs.openMtimeCache = make(map[uint64][2]int64)
				stored := &filer_pb.Entry{Name: "f", Extended: map[string][]byte{XATTR_PREFIX + "user.b": []byte("2")}, Attributes: &filer_pb.FuseAttributes{
					Inode: fileNumber, FileMode: 0o644, Mtime: 1, Crtime: 1,
				}}
				fake := &renameRaceFiler{entries: storedDirs("/run", oldDirName, oldSub)}
				fake.entries[oldSub+"/f"] = stored
				startFakeFiler(t, wfs, fake)
				wfs.inodeToPath.Lookup("/run", 1, true, false, 7, true)
				wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
				dir := callerHeader(wfs.inodeToPath.Lookup(oldSub, 1, true, false, dirNumber+1, true), 0, 0)
				var file fuse.EntryOut
				if code := wfs.Lookup(nil, &dir, "f", &file); code != fuse.OK {
					t.Fatalf("lookup = %v", code)
				}
				if cached {
					wfs.inodeToPath.MarkChildrenCached(oldSub)
					if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry(string(oldSub), stored), 1); err != nil {
						t.Fatal(err)
					}
				}
				renamed := storedDirs("/run", newDirName, newSub)
				renamed[newSub+"/f"] = stored
				fake.swapEntries(renamed)
				peerRenamesDir(wfs, oldDirName, newDirName)
				arrived := make(chan struct{})
				time.AfterFunc(20*time.Millisecond, func() {
					defer close(arrived)
					peerRenamesNumberedDir(wfs, oldSub, newSub, dirNumber+1)
					wfs.onEntryInvalidation(meta_cache.EntryInvalidation{Path: oldSub + "/f", RenamedTo: newSub + "/f", Inode: fileNumber, TsNs: time.Now().UnixNano()})
				})

				code := change(wfs, callerHeader(file.NodeId, 0, 0))
				if code == fuse.Status(syscall.ESTALE) && runtime.GOOS == "linux" {
					if wfs.inodeToPath.MoveToCome(file.NodeId) {
						t.Errorf("the path is to be looked up again before the event is here")
					}
					if code = wfs.Lookup(nil, &dir, "f", &file); code == fuse.OK {
						code = change(wfs, callerHeader(file.NodeId, 0, 0))
					}
				}
				if code != fuse.OK {
					t.Errorf("it failed with %v", code)
				}
				<-arrived
				for _, write := range fake.recorded() {
					if write.path != newSub+"/f" {
						t.Errorf("the filer was sent %+v", write)
					}
				}
			})
		}
	}
}

// Nothing is waited for when no event is to come.
func TestFileWhoseMoveIsNotToCome(t *testing.T) {
	const moved = oldDirName + "/f"
	for name, tc := range map[string]struct {
		then   func(wfs *WFS)
		path   util.FullPath
		toCome bool
	}{
		"its event is to come": {then: func(*WFS) {}, path: moved, toCome: true},
		"its event came": {then: func(wfs *WFS) {
			wfs.onEntryInvalidation(meta_cache.EntryInvalidation{Path: moved, RenamedTo: newDirName + "/f", TsNs: time.Now().UnixNano()})
		}, path: moved},
		"the old name is there again": {then: func(wfs *WFS) {
			wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber+1, true)
		}, path: moved},
		"renamed long ago":     {then: func(wfs *WFS) { wfs.inodeToPath.dirMoves[0].at = time.Now().Add(-2 * lostNameWait) }, path: moved},
		"in another directory": {then: func(*WFS) {}, path: oldDirName + ".1/f"},
		// The kernel sends requests with a directory locked, which an event waits for.
		"a directory": {then: func(wfs *WFS) { wfs.inodeToPath.setDirState(dirNumber+2, &dirState{path: moved}) }, path: moved},
	} {
		t.Run(name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			wfs.inodeToPath.Lookup("/run", 1, true, false, 7, true)
			wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
			file := wfs.inodeToPath.Lookup(tc.path, 1, false, false, dirNumber+2, true)
			peerRenamesDir(wfs, oldDirName, newDirName)
			tc.then(wfs)
			if got := wfs.inodeToPath.MoveToCome(file); got != tc.toCome {
				t.Errorf("to come: %v, want %v", got, tc.toCome)
			}
		})
	}
}

// renamedHere applies the answer to a rename made here of what is stored with the
// number.
func renamedHere(t *testing.T, wfs *WFS, from, to util.FullPath, number uint64, isDirectory bool) {
	t.Helper()
	dir, name := from.DirAndName()
	newDir, newName := to.DirAndName()
	now := time.Now().UnixNano()
	mode := os.FileMode(0o755)
	if isDirectory {
		mode |= os.ModeDir
	}
	answer := &filer_pb.StreamRenameEntryResponse{Directory: dir, TsNs: now, EventNotification: &filer_pb.EventNotification{
		OldEntry: &filer_pb.Entry{Name: name, IsDirectory: isDirectory},
		NewEntry: &filer_pb.Entry{
			Name: newName, IsDirectory: isDirectory, CommitTsNs: now,
			Attributes: &filer_pb.FuseAttributes{Inode: number, FileMode: uint32(mode), Mtime: 1, Crtime: 1},
		},
		NewParentPath: newDir,
	}}
	if err := wfs.handleRenameResponse(context.Background(), answer, to, nil); err != nil {
		t.Fatal(err)
	}
}

// What went along can be renamed here before the event that would bring it to the
// name it has there. When that event comes, it must not take it back.
func TestRenameHereOfWhatWentAlong(t *testing.T) {
	const deep, file, nextTo, moved = "/sub/deep", "/sub/f", "/f", util.FullPath("/run/moved")
	numbers := map[util.FullPath]uint64{"/sub": dirNumber + 10, deep: dirNumber + 20, file: dirNumber + 30, nextTo: dirNumber + 40}
	for name, tc := range map[string]struct {
		renamed []util.FullPath // in the order of the answers
		number  uint64          // of the entry in the answer, if not the one here
		want    map[util.FullPath]util.FullPath
	}{
		"a directory in it": {renamed: []util.FullPath{"/sub", deep, file}, want: map[util.FullPath]util.FullPath{
			"/sub": moved + "/sub", deep: moved + deep, file: moved + file, nextTo: newDirName + nextTo,
		}},
		"a directory further down": {renamed: []util.FullPath{deep}, want: map[util.FullPath]util.FullPath{
			"/sub": newDirName + "/sub", deep: moved + deep, file: newDirName + file, nextTo: newDirName + nextTo,
		}},
		"files": {renamed: []util.FullPath{file, nextTo}, want: map[util.FullPath]util.FullPath{
			"/sub": newDirName + "/sub", deep: newDirName + deep, file: moved + file, nextTo: moved + nextTo,
		}},
		"others that have the names now": {renamed: []util.FullPath{deep, file, nextTo}, number: 99, want: map[util.FullPath]util.FullPath{
			"/sub": newDirName + "/sub", deep: newDirName + deep, file: newDirName + file, nextTo: newDirName + nextTo,
		}},
	} {
		t.Run(name, func(t *testing.T) {
			wfs, _ := newCreateTestWFS(t)
			wfs.inodeToPath.Lookup("/run", 1, true, false, 7, true)
			wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
			// Another inode has the number of one directory.
			wfs.inodeToPath.Lookup("/run/other", 1, true, false, numbers[deep], true)
			inodes := make(map[util.FullPath]uint64)
			isDirectory := func(below util.FullPath) bool { return below == "/sub" || below == deep }
			for _, below := range []util.FullPath{"/sub", deep, file, nextTo} {
				inodes[below] = wfs.inodeToPath.Lookup(oldDirName+below, 1, isDirectory(below), false, numbers[below], true)
			}
			entry := &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{Inode: numbers[file]}}
			open, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inodes[file], entry, 1, 0)
			open.RememberPath(oldDirName + file)

			renamedNs := time.Now().UnixNano()
			peerRenamedDirAt(wfs, oldDirName, newDirName, dirNumber, renamedNs)
			for _, below := range tc.renamed {
				renamedHere(t, wfs, newDirName+below, moved+below, cmp.Or(tc.number, numbers[below]), isDirectory(below))
			}
			for _, below := range []util.FullPath{"/sub", deep, file, nextTo} {
				if isDirectory(below) {
					peerRenamedDirAt(wfs, oldDirName+below, newDirName+below, numbers[below], renamedNs)
					continue
				}
				wfs.onEntryInvalidation(meta_cache.EntryInvalidation{
					Path: oldDirName + below, RenamedTo: newDirName + below, Inode: numbers[below], TsNs: renamedNs, RenamedNs: renamedNs,
				})
			}
			for below, want := range tc.want {
				if path, _ := wfs.inodeToPath.GetPath(inodes[below]); path != want {
					t.Errorf("%s is at %q, want %s", below, path, want)
				}
			}
			if path := open.FullPath(); path != tc.want[file] {
				t.Errorf("the open file is at %q, want %s", path, tc.want[file])
			}
		})
	}
}

// The directory above can be renamed twice, and what is there made again under the
// name between: that is another one, and what went along is still at the first name.
func TestRenameHereOfWhatWentAlongTwice(t *testing.T) {
	const last, moved = util.FullPath("/run/ckpt-1"), util.FullPath("/run/moved")
	for name, isDirectory := range map[string]bool{"a file": false, "a directory": true} {
		t.Run(name, func(t *testing.T) {
			wfs, _ := newCreateTestWFS(t)
			wfs.inodeToPath.Lookup("/run", 1, true, false, 7, true)
			wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
			inode := wfs.inodeToPath.Lookup(oldDirName+"/a", 1, isDirectory, false, dirNumber+1, true)
			peerRenamesDir(wfs, oldDirName, newDirName)
			peerRenamesDir(wfs, newDirName, last)
			wfs.inodeToPath.Lookup(newDirName, 1, true, false, dirNumber+2, true)
			again := wfs.inodeToPath.Lookup(newDirName+"/a", 1, isDirectory, false, dirNumber+3, true)

			renamedHere(t, wfs, last+"/a", moved, dirNumber+1, isDirectory)
			for inode, want := range map[uint64]util.FullPath{inode: moved, again: newDirName + "/a"} {
				if path, _ := wfs.inodeToPath.GetPath(inode); path != want {
					t.Errorf("%d is at %q, want %s", inode, path, want)
				}
			}
		})
	}
}

// A truncate of an open file goes by its handle, and a request that the kernel gave
// up waits no longer.
func TestRequestThatWaitsForNoMove(t *testing.T) {
	const name = oldDirName + "/f"
	canceled := make(chan struct{})
	close(canceled)
	setAttr := func(cancel <-chan struct{}, valid uint32) func(*WFS, fuse.InHeader, FileHandleId) {
		return func(wfs *WFS, file fuse.InHeader, fh FileHandleId) {
			wfs.SetAttr(cancel, &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: file, Valid: valid, Fh: uint64(fh)}}, &fuse.AttrOut{})
		}
	}
	for request, send := range map[string]func(*WFS, fuse.InHeader, FileHandleId){
		"truncate of an open file": setAttr(nil, fuse.FATTR_SIZE|fuse.FATTR_FH),
		"canceled truncate":        setAttr(canceled, fuse.FATTR_SIZE),
		"canceled open": func(wfs *WFS, file fuse.InHeader, _ FileHandleId) {
			wfs.Open(canceled, &fuse.OpenIn{InHeader: file, Flags: syscall.O_WRONLY}, &fuse.OpenOut{})
		},
		"canceled setxattr": func(wfs *WFS, file fuse.InHeader, _ FileHandleId) {
			wfs.SetXAttr(canceled, &fuse.SetXAttrIn{InHeader: file}, "user.a", []byte("1"))
		},
		"canceled removexattr": func(wfs *WFS, file fuse.InHeader, _ FileHandleId) {
			wfs.RemoveXAttr(canceled, &file, "user.a")
		},
	} {
		t.Run(request, func(t *testing.T) {
			wfs, _ := newCreateTestWFS(t)
			startFakeFiler(t, wfs, &renameRaceFiler{entries: storedDirs("/run", newDirName)})
			wfs.inodeToPath.Lookup("/run", 1, true, false, 7, true)
			wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
			inode := wfs.inodeToPath.Lookup(name, 1, false, false, dirNumber+1, true)
			entry := &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{Inode: dirNumber + 1, FileMode: 0o644, Mtime: 1, Crtime: 1}}
			_, fh, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, entry, 1, 0)
			peerRenamesDir(wfs, oldDirName, newDirName)
			wfs.inodeToPath.dirMoves[0].at = time.Now().Add(time.Minute)
			began := time.Now()
			send(wfs, callerHeader(inode, 0, 0), fh)
			if took := time.Since(began); took >= lostNameWait {
				t.Errorf("it took %v", took)
			}
			if !wfs.inodeToPath.MoveToCome(inode) {
				t.Errorf("it waited")
			}
		})
	}
}

// Renames that keep coming do not make a request wait longer.
func TestWaitForAMoveEnds(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.inodeToPath.Lookup("/run", 1, true, false, 7, true)
	wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
	inode := wfs.inodeToPath.Lookup(oldDirName+"/f", 1, false, false, dirNumber+1, true)
	peerRenamesDir(wfs, oldDirName, newDirName)
	wfs.inodeToPath.dirMoves[0].at = time.Now().Add(time.Minute)
	cancel := make(chan struct{})
	defer time.AfterFunc(5*lostNameWait, func() { close(cancel) }).Stop()
	began := time.Now()
	wfs.awaitMove(cancel, inode)
	if took := time.Since(began); took < lostNameWait || took >= 5*lostNameWait {
		t.Errorf("it took %v", took)
	}
}

// A file found by its new name before its event has an inode of its own there. While
// that one is open to write it keeps the name, and what is written is stored there.
func TestFileFoundInARenamedOneIsWrittenThere(t *testing.T) {
	const oldSub, newSub, fileNumber = oldDirName + "/sub", newDirName + "/sub", dirNumber + 2
	wfs, _ := newCreateTestWFS(t)
	fake := &renameRaceFiler{entries: storedDirs("/run", newDirName, newSub)}
	fake.entries[newSub+"/f"] = &filer_pb.Entry{Name: "f", Content: []byte("before"), Attributes: &filer_pb.FuseAttributes{
		Inode: fileNumber, FileMode: 0o644, FileSize: 6, Mtime: 1, Crtime: 1,
	}}
	startFakeFiler(t, wfs, fake)
	wfs.inodeToPath.Lookup("/run", 1, true, false, 7, true)
	wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
	dir := callerHeader(wfs.inodeToPath.Lookup(oldSub, 1, true, false, dirNumber+1, true), 0, 0)
	before := wfs.inodeToPath.Lookup(oldSub+"/f", 1, false, false, fileNumber, true)
	renamedNs := time.Now().UnixNano()
	peerRenamedDirAt(wfs, oldDirName, newDirName, dirNumber, renamedNs)

	var found fuse.EntryOut
	if code := wfs.Lookup(nil, &dir, "f", &found); code != fuse.OK || found.NodeId == before {
		t.Fatalf("lookup = %v, inode %d", code, found.NodeId)
	}
	file := callerHeader(found.NodeId, 0, 0)
	var opened fuse.OpenOut
	if code := wfs.Open(nil, &fuse.OpenIn{InHeader: file, Flags: syscall.O_WRONLY}, &opened); code != fuse.OK {
		t.Fatalf("open = %v", code)
	}
	truncate := fuse.SetAttrInCommon{InHeader: file, Valid: fuse.FATTR_SIZE | fuse.FATTR_FH, Fh: opened.Fh}
	if code := wfs.SetAttr(nil, &fuse.SetAttrIn{SetAttrInCommon: truncate}, &fuse.AttrOut{}); code != fuse.OK {
		t.Fatalf("truncate = %v", code)
	}
	peerRenamedDirAt(wfs, oldSub, newSub, dirNumber+1, renamedNs)
	wfs.onEntryInvalidation(meta_cache.EntryInvalidation{
		Path: oldSub + "/f", RenamedTo: newSub + "/f", Inode: fileNumber, Crtime: 1, TsNs: renamedNs, RenamedNs: renamedNs,
	})
	if code := wfs.Flush(nil, &fuse.FlushIn{InHeader: file, Fh: opened.Fh}); code != fuse.OK {
		t.Errorf("flush = %v", code)
	}
	if stored := fake.stored(newSub + "/f"); len(stored.GetContent()) != 0 || stored.GetAttributes().GetFileSize() != 0 || fake.stored(oldSub+"/f") != nil {
		t.Errorf("stored is %v after %+v", stored, fake.recorded())
	}
	if path, _ := wfs.inodeToPath.GetPath(found.NodeId); path != newSub+"/f" {
		t.Errorf("the open file is at %q", path)
	}
}

// A directory found by its new name before the event of its rename has not lost that
// name with the event. An open for writing in it is not told to look the path up
// again: the events of the files come next, and one could make that fail as well.
func TestOpenInADirectoryFoundBeforeTheEventOfItsRename(t *testing.T) {
	const newSub = newDirName + "/sub"
	wfs, _ := newCreateTestWFS(t)
	fake := &renameRaceFiler{entries: storedDirs("/run", newDirName, newSub)}
	fake.entries[newDirName].Attributes.Inode = dirNumber
	fake.entries[newSub].Attributes.Inode = dirNumber + 1
	file := &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{Inode: dirNumber + 2, FileMode: 0o644, Mtime: 1, Crtime: 1}}
	fake.entries[newDirName+"/f"], fake.entries[newSub+"/f"] = file, file
	startFakeFiler(t, wfs, fake)
	parent := callerHeader(wfs.inodeToPath.Lookup("/run", 1, true, false, 7, true), 0, 0)
	wfs.inodeToPath.Lookup(oldDirName, 1, true, false, dirNumber, true)
	wfs.inodeToPath.Lookup(oldDirName+"/sub", 1, true, false, dirNumber+1, true)
	lookup := func(dir fuse.InHeader, name string) fuse.InHeader {
		var out fuse.EntryOut
		if code := wfs.Lookup(nil, &dir, name, &out); code != fuse.OK {
			t.Fatalf("lookup of %s = %v", name, code)
		}
		return callerHeader(out.NodeId, 0, 0)
	}
	dir := lookup(parent, newDirName.Name())
	sub := lookup(dir, "sub")
	peerRenamesDir(wfs, oldDirName, newDirName)
	peerRenamesNumberedDir(wfs, oldDirName+"/sub", newSub, dirNumber+1)
	for _, in := range []fuse.InHeader{dir, sub} {
		if code := wfs.Open(nil, &fuse.OpenIn{InHeader: lookup(in, "f"), Flags: syscall.O_WRONLY}, &fuse.OpenOut{}); code != fuse.OK {
			path, _ := wfs.inodeToPath.GetPath(in.NodeId)
			t.Errorf("open in %s = %v", path, code)
		}
	}
}

// The directory that another one is renamed over does lose its name, and is told so
// before the names move. Without a number, neither is known to be the other.
func TestDirectoryRenamedOverLosesItsName(t *testing.T) {
	for name, tc := range map[string]struct {
		found, renamed uint64 // the number of the directory found at the new name, and of the renamed one
		loses          bool
	}{
		"the renamed one":     {dirNumber, dirNumber, false},
		"another one":         {dirNumber + 1, dirNumber, true},
		"both have no number": {0, 0, true},
	} {
		wfs := newInvalidateTestWFS(t)
		inode := wfs.inodeToPath.Lookup(newDirName, 1, true, false, tc.found, true)
		losing := wfs.losingName(meta_cache.EntryInvalidation{
			Path: oldDirName, RenamedTo: newDirName, WasDirectory: true, Inode: tc.renamed, TsNs: time.Now().UnixNano(),
		}, 0)
		if slices.Contains(losing, inode) != tc.loses {
			t.Errorf("%s: it is told that it loses the name: %v, want %v", name, !tc.loses, tc.loses)
		}
	}
}
