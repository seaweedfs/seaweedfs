//go:build !freebsd

package mount

import (
	"context"
	"fmt"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A change of a name below a directory that this mount is renaming waits for
// the rename, as a create does, and so does one of a file's attributes. With
// the old name it would reach the filer after the move, which then has nothing
// at that name, or makes the old directory again: the program is told that the
// change is done, and it is not in the directory.
func TestChangeBelowDirectoryDuringRenameLandsUnderNewName(t *testing.T) {
	const from, to = util.FullPath("/checkpoints/run"), util.FullPath("/checkpoints/run.done")
	owner := fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}
	type nodes struct{ run, file, final, other fuse.InHeader }
	changes := []struct {
		name   string
		change func(wfs *WFS, at nodes) fuse.Status
		done   func(stored func(util.FullPath) *filer_pb.Entry) bool
	}{
		{"mkdir", func(wfs *WFS, at nodes) fuse.Status {
			return wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: at.run, Mode: 0o755}, "new", &fuse.EntryOut{})
		}, func(stored func(util.FullPath) *filer_pb.Entry) bool { return stored(to + "/new").GetIsDirectory() }},
		{"mknod", func(wfs *WFS, at nodes) fuse.Status {
			return wfs.Mknod(nil, &fuse.MknodIn{InHeader: at.run, Mode: 0o644}, "new", &fuse.EntryOut{})
		}, func(stored func(util.FullPath) *filer_pb.Entry) bool { return stored(to+"/new") != nil }},
		{"exclusive create", func(wfs *WFS, at nodes) fuse.Status {
			return wfs.Create(nil, &fuse.CreateIn{InHeader: at.run, Flags: syscall.O_WRONLY | syscall.O_CREAT | syscall.O_EXCL, Mode: 0o644}, "new", &fuse.CreateOut{})
		}, func(stored func(util.FullPath) *filer_pb.Entry) bool { return stored(to+"/new") != nil }},
		{"symlink", func(wfs *WFS, at nodes) fuse.Status {
			return wfs.Symlink(nil, &at.run, "model.bin", "new", &fuse.EntryOut{})
		}, func(stored func(util.FullPath) *filer_pb.Entry) bool { return stored(to+"/new") != nil }},
		{"link", func(wfs *WFS, at nodes) fuse.Status {
			return wfs.Link(nil, &fuse.LinkIn{InHeader: at.run, Oldnodeid: at.file.NodeId}, "new", &fuse.EntryOut{})
		}, func(stored func(util.FullPath) *filer_pb.Entry) bool {
			return stored(to+"/new") != nil && len(stored(to+"/model.bin").GetHardLinkId()) > 0
		}},
		{"link to another directory", func(wfs *WFS, at nodes) fuse.Status {
			return wfs.Link(nil, &fuse.LinkIn{InHeader: at.final, Oldnodeid: at.file.NodeId}, "new", &fuse.EntryOut{})
		}, func(stored func(util.FullPath) *filer_pb.Entry) bool {
			return stored("/final/new") != nil && len(stored(to+"/model.bin").GetHardLinkId()) > 0
		}},
		{"link from another directory", func(wfs *WFS, at nodes) fuse.Status {
			return wfs.Link(nil, &fuse.LinkIn{InHeader: at.run, Oldnodeid: at.other.NodeId}, "new", &fuse.EntryOut{})
		}, func(stored func(util.FullPath) *filer_pb.Entry) bool {
			return stored(to+"/new") != nil && len(stored("/final/other.bin").GetHardLinkId()) > 0
		}},
		{"unlink", func(wfs *WFS, at nodes) fuse.Status {
			return wfs.Unlink(nil, &at.run, "model.bin")
		}, func(stored func(util.FullPath) *filer_pb.Entry) bool { return stored(to+"/model.bin") == nil }},
		{"rmdir", func(wfs *WFS, at nodes) fuse.Status {
			return wfs.Rmdir(nil, &at.run, "sub")
		}, func(stored func(util.FullPath) *filer_pb.Entry) bool { return stored(to+"/sub") == nil }},
		{"rename", func(wfs *WFS, at nodes) fuse.Status {
			return renameFile(wfs, at.run.NodeId, at.final.NodeId, "model.bin", "new")
		}, func(stored func(util.FullPath) *filer_pb.Entry) bool {
			return stored(to+"/model.bin") == nil && stored("/final/new") != nil
		}},
		{"rename from another directory", func(wfs *WFS, at nodes) fuse.Status {
			return renameFile(wfs, at.final.NodeId, at.run.NodeId, "other.bin", "new")
		}, func(stored func(util.FullPath) *filer_pb.Entry) bool {
			return stored(to+"/new") != nil && stored("/final/other.bin") == nil
		}},
		{"chmod", func(wfs *WFS, at nodes) fuse.Status {
			return wfs.SetAttr(nil, &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: at.file, Valid: fuse.FATTR_MODE, Mode: 0o600}}, &fuse.AttrOut{})
		}, func(stored func(util.FullPath) *filer_pb.Entry) bool {
			return stored(to+"/model.bin").GetAttributes().GetFileMode()&0o777 == 0o600
		}},
		{"setxattr", func(wfs *WFS, at nodes) fuse.Status {
			return wfs.SetXAttr(nil, &fuse.SetXAttrIn{InHeader: at.file}, "user.new", []byte("v"))
		}, func(stored func(util.FullPath) *filer_pb.Entry) bool {
			return stored(to + "/model.bin").GetExtended()[XATTR_PREFIX+"user.new"] != nil
		}},
		{"removexattr", func(wfs *WFS, at nodes) fuse.Status {
			return wfs.RemoveXAttr(nil, &at.file, "user.old")
		}, func(stored func(util.FullPath) *filer_pb.Entry) bool {
			return stored(to+"/model.bin") != nil && stored(to + "/model.bin").GetExtended()[XATTR_PREFIX+"user.old"] == nil
		}},
	}
	for _, c := range changes {
		t.Run(c.name, func(t *testing.T) {
			wfs, fake, dirInode, finalInode := newRenameRaceWFS(t)
			at := nodes{final: fuse.InHeader{NodeId: finalInode}}
			at.run.NodeId = addRenameRaceDir(wfs, fake, from)
			addRenameRaceDir(wfs, fake, from+"/sub")
			addFile := func(path util.FullPath, inode uint64) uint64 {
				_, name := path.DirAndName()
				fake.mu.Lock()
				defer fake.mu.Unlock()
				fake.entries[path] = &filer_pb.Entry{Name: name, Extended: map[string][]byte{XATTR_PREFIX + "user.old": []byte("v")},
					Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Uid: 123, Gid: 456, Mtime: 1, Crtime: 1, Inode: inode}}
				return wfs.inodeToPath.Lookup(path, 1, false, false, inode, true)
			}
			at.file.NodeId, at.other.NodeId = addFile(from+"/model.bin", 11), addFile("/final/other.bin", 12)
			for _, header := range []*fuse.InHeader{&at.run, &at.file, &at.final, &at.other} {
				header.Caller = owner
			}
			renameArrived, releaseRename := fake.holdRename(t)

			renamed, changed := make(chan fuse.Status, 1), make(chan fuse.Status, 1)
			go func() { renamed <- renameFile(wfs, dirInode, dirInode, "run", "run.done") }()
			waitFor(t, "the rename reaching the filer", renameArrived)
			go func() { changed <- c.change(wfs, at) }()
			if !stillWaiting(changed) {
				t.Fatal("the change returned while the rename of its directory was in flight")
			}
			releaseRename()

			if st := waitStatus(t, "Rename", renamed); st != fuse.OK {
				t.Fatalf("Rename = %v, want OK", st)
			}
			if st := waitStatus(t, c.name, changed); st != fuse.OK {
				t.Fatalf("%s = %v, want OK", c.name, st)
			}
			checkNoWriteDuringRename(t, fake)
			if !c.done(fake.stored) {
				t.Errorf("the change is not under the new name (writes %+v)", fake.recorded())
			}
			if fake.stored(from) != nil || fake.stored(from+"/new") != nil {
				t.Errorf("the old directory is there again (writes %+v)", fake.recorded())
			}
		})
	}
}

// The other way round, the rename waits for a change the filer is making.
func TestRenameOfDirectoryWaitsForChangeInProgressBelow(t *testing.T) {
	wfs, fake, dirInode, _ := newRenameRaceWFS(t)
	runInode := addRenameRaceDir(wfs, fake, "/checkpoints/run")
	arrived, release := fake.holdCreate(t, "new")
	made, renamed := make(chan fuse.Status, 1), make(chan fuse.Status, 1)
	go func() {
		made <- wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: fuse.InHeader{NodeId: runInode}, Mode: 0o755}, "new", &fuse.EntryOut{})
	}()
	waitFor(t, "the mkdir reaching the filer", arrived)
	go func() { renamed <- renameFile(wfs, dirInode, dirInode, "run", "run.done") }()
	if !stillWaiting(renamed) || fake.renames.Load() != 0 {
		t.Error("the rename did not wait for the mkdir")
	}
	release()

	if st := waitStatus(t, "Mkdir", made); st != fuse.OK {
		t.Fatalf("Mkdir = %v, want OK", st)
	}
	if st := waitStatus(t, "Rename", renamed); st != fuse.OK {
		t.Fatalf("Rename = %v, want OK", st)
	}
	if fake.stored("/checkpoints/run.done/new") == nil || fake.stored("/checkpoints/run") != nil {
		t.Errorf("the new directory did not move along (writes %+v)", fake.recorded())
	}
}

// However often the node was renamed while an attribute change waited, the
// change holds the name that it has in the end.
func TestAttributeChangeWaitsForOneRenameAfterAnother(t *testing.T) {
	wfs, fake, _, _ := newRenameRaceWFS(t)
	name := func(i int) util.FullPath { return util.FullPath(fmt.Sprint("/checkpoints/run", i)) }
	rename := func(i int) (unlock func()) {
		unlock, _ = filer.LockEntryPaths(wfs.dirRenameTable(), "Rename", name(i))
		return unlock
	}
	inode := addRenameRaceDir(wfs, fake, name(0))
	unlock := rename(0)
	var unlockNode func()
	held := make(chan fuse.Status, 1)
	go func() {
		unlockNode = wfs.lockNode(inode)
		held <- fuse.OK
	}()
	const renames = 5
	for i := 1; i <= renames; i++ {
		if !stillWaiting(held) {
			t.Fatalf("the change did not wait for rename %d", i)
		}
		next := rename(i)
		wfs.inodeToPath.MovePath(name(i-1), name(i), inode)
		unlock()
		unlock = next
	}
	unlock()
	waitStatus(t, "lockNode", held)

	again := make(chan fuse.Status, 1)
	go func() {
		rename(renames)()
		again <- fuse.OK
	}()
	if !stillWaiting(again) {
		t.Error("the change does not hold the name the node has")
	}
	unlockNode()
	waitStatus(t, "Rename", again)
}

// With the writeback cache, mknod returns before its node reaches the filer. A
// rename of the directory waits for that create as well, or the create would
// make the old directory again.
func TestRenameOfDirectoryWaitsForWritebackMknod(t *testing.T) {
	wfs, fake, dirInode, _ := newRenameRaceWFS(t)
	wfs.option.WritebackCache = true
	runInode := addRenameRaceDir(wfs, fake, "/checkpoints/run")
	arrived, release := fake.holdCreate(t, "new")
	if st := wfs.Mknod(nil, &fuse.MknodIn{InHeader: fuse.InHeader{NodeId: runInode}, Mode: 0o644}, "new", &fuse.EntryOut{}); st != fuse.OK {
		t.Fatalf("Mknod = %v, want OK", st)
	}
	waitFor(t, "the create reaching the filer", arrived)
	renamed := make(chan fuse.Status, 1)
	go func() { renamed <- renameFile(wfs, dirInode, dirInode, "run", "run.done") }()
	if !stillWaiting(renamed) || fake.renames.Load() != 0 {
		t.Error("the rename did not wait for the create")
	}
	release()

	if st := waitStatus(t, "Rename", renamed); st != fuse.OK {
		t.Fatalf("Rename = %v, want OK", st)
	}
	if fake.stored("/checkpoints/run.done/new") == nil || fake.stored("/checkpoints/run") != nil {
		t.Errorf("the new node did not move along (writes %+v)", fake.recorded())
	}
}

// A background create that waited out a rename of its directory follows it, and
// the node it made answers by the new name.
func TestWritebackCreateFollowsItsDirectoryRename(t *testing.T) {
	wfs, fake, dirInode, _ := newRenameRaceWFS(t)
	addRenameRaceDir(wfs, fake, "/checkpoints/run")
	node := wfs.inodeToPath.Lookup("/checkpoints/run/new", 1, false, false, 0, true)
	arrived, release := fake.holdRename(t)
	renamed := make(chan fuse.Status, 1)
	go func() { renamed <- renameFile(wfs, dirInode, dirInode, "run", "run.done") }()
	waitFor(t, "the rename reaching the filer", arrived)
	wfs.asyncCreateEntry("/checkpoints/run", &filer_pb.Entry{
		Name:       "new",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Uid: 123, Gid: 456, Crtime: 1, Inode: node},
	}, nil)
	release()
	if st := waitStatus(t, "Rename", renamed); st != fuse.OK {
		t.Fatalf("Rename = %v, want OK", st)
	}
	for deadline := time.Now().Add(5 * time.Second); wfs.asyncCreates.Load() != 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the background create did not finish")
		}
	}
	if fake.stored("/checkpoints/run.done/new") == nil || fake.stored("/checkpoints/run/new") != nil {
		t.Fatalf("the create did not follow the rename (writes %+v)", fake.recorded())
	}
	if path, st := wfs.inodeToPath.GetPath(node); st != fuse.OK || path != "/checkpoints/run.done/new" {
		t.Errorf("node path = %q, %v; want /checkpoints/run.done/new", path, st)
	}
}

// A file that took the name in the renamed directory before the background
// create got there stays: the create does not replace it, here or at the filer.
func TestWritebackCreateFollowingARenameKeepsAnotherFile(t *testing.T) {
	wfs, fake, dirInode, _ := newRenameRaceWFS(t)
	addRenameRaceDir(wfs, fake, "/checkpoints/run")
	node := wfs.inodeToPath.Lookup("/checkpoints/run/new", 1, false, false, 0, true)
	arrived, release := fake.holdRename(t)
	renamed := make(chan fuse.Status, 1)
	go func() { renamed <- renameFile(wfs, dirInode, dirInode, "run", "run.done") }()
	waitFor(t, "the rename reaching the filer", arrived)
	wfs.asyncCreateEntry("/checkpoints/run", &filer_pb.Entry{
		Name:       "new",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Uid: 123, Gid: 456, Crtime: 1, Inode: node},
	}, nil)
	other := wfs.inodeToPath.Lookup("/checkpoints/run.done/new", 2, false, false, 0, true)
	fake.mu.Lock()
	fake.entries["/checkpoints/run.done/new"] = &filer_pb.Entry{Name: "new", Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Inode: other}}
	fake.mu.Unlock()
	release()
	if st := waitStatus(t, "Rename", renamed); st != fuse.OK {
		t.Fatalf("Rename = %v, want OK", st)
	}
	for deadline := time.Now().Add(5 * time.Second); wfs.asyncCreates.Load() != 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the background create did not finish")
		}
	}
	if stored := fake.stored("/checkpoints/run.done/new"); stored.GetAttributes().GetInode() != other || fake.stored("/checkpoints/run/new") != nil {
		t.Fatalf("the create replaced the other file (writes %+v)", fake.recorded())
	}
	if inode, found := wfs.inodeToPath.GetInode("/checkpoints/run.done/new"); !found || inode != other {
		t.Errorf("/checkpoints/run.done/new = %d, %v; want the other file %d", inode, found, other)
	}
}

// A file another client put at the name in the renamed directory, one the
// table does not know, refuses the background create there. The node then
// gives the name up, or a lookup of that file would be answered with it.
func TestWritebackCreateRefusedAfterARenameGivesTheNameUp(t *testing.T) {
	wfs, fake, dirInode, _ := newRenameRaceWFS(t)
	addRenameRaceDir(wfs, fake, "/checkpoints/run")
	node := wfs.inodeToPath.Lookup("/checkpoints/run/new", 1, false, false, 0, true)
	arrived, release := fake.holdRename(t)
	renamed := make(chan fuse.Status, 1)
	go func() { renamed <- renameFile(wfs, dirInode, dirInode, "run", "run.done") }()
	waitFor(t, "the rename reaching the filer", arrived)
	wfs.asyncCreateEntry("/checkpoints/run", &filer_pb.Entry{
		Name:       "new",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Uid: 123, Gid: 456, Crtime: 1, Inode: node},
	}, nil)
	const other = 987654321
	fake.mu.Lock()
	fake.entries["/checkpoints/run.done/new"] = &filer_pb.Entry{Name: "new", Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Inode: other}}
	fake.mu.Unlock()
	release()
	if st := waitStatus(t, "Rename", renamed); st != fuse.OK {
		t.Fatalf("Rename = %v, want OK", st)
	}
	for deadline := time.Now().Add(5 * time.Second); wfs.asyncCreates.Load() != 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the background create did not finish")
		}
	}
	if stored := fake.stored("/checkpoints/run.done/new"); stored.GetAttributes().GetInode() != other {
		t.Fatalf("the create replaced the other file (writes %+v)", fake.recorded())
	}
	if inode, found := wfs.inodeToPath.GetInode("/checkpoints/run.done/new"); found && inode == node {
		t.Errorf("the refused node still has /checkpoints/run.done/new")
	}
	if got := wfs.inodeToPath.Lookup("/checkpoints/run.done/new", 2, false, false, other, true); got == node {
		t.Errorf("a lookup of the other file is answered with the refused node %d", node)
	}
}

// writebackMknod makes run/new while the filer holds its create, and lets the
// filer get stored at the name first.
func writebackMknod(t *testing.T, stored func(node uint64) *filer_pb.Entry) (wfs *WFS, fake *renameRaceFiler, node uint64) {
	wfs, fake, _, _ = newRenameRaceWFS(t)
	wfs.option.WritebackCache = true
	runInode := addRenameRaceDir(wfs, fake, "/checkpoints/run")
	arrived, release := fake.holdCreate(t, "new")
	out := &fuse.EntryOut{}
	if st := wfs.Mknod(nil, &fuse.MknodIn{InHeader: fuse.InHeader{NodeId: runInode}, Mode: 0o644}, "new", out); st != fuse.OK {
		t.Fatalf("Mknod = %v, want OK", st)
	}
	waitFor(t, "the create reaching the filer", arrived)
	fake.swapEntries(map[util.FullPath]*filer_pb.Entry{"/checkpoints/run/new": stored(out.NodeId)})
	release()
	for deadline := time.Now().Add(5 * time.Second); wfs.asyncCreates.Load() != 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the background create did not finish")
		}
	}
	return wfs, fake, out.NodeId
}

func TestWritebackMknodKeepsAnotherClientsFile(t *testing.T) {
	const other = 987654321
	wfs, fake, node := writebackMknod(t, func(uint64) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "new", Content: []byte("theirs"), Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Inode: other}}
	})
	if stored := fake.stored("/checkpoints/run/new"); string(stored.GetContent()) != "theirs" {
		t.Errorf("the create replaced the other file (writes %+v)", fake.recorded())
	}
	if inode, found := wfs.inodeToPath.GetInode("/checkpoints/run/new"); found && inode == node {
		t.Error("the refused node still has the name")
	}
}

// A flush can store the file before the create that is still on its way.
func TestWritebackMknodKeepsWhatItsFlushStored(t *testing.T) {
	wfs, fake, node := writebackMknod(t, func(node uint64) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "new", Content: []byte("written"), Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Inode: node}}
	})
	if stored := fake.stored("/checkpoints/run/new"); string(stored.GetContent()) != "written" {
		t.Errorf("the create emptied the file (writes %+v)", fake.recorded())
	}
	if inode, found := wfs.inodeToPath.GetInode("/checkpoints/run/new"); !found || inode != node {
		t.Errorf("the name leads to %d (%v), want the node %d", inode, found, node)
	}
}

// The background create may be refused before the call that made the file is
// done, and the filer may not say by what.
func TestRefusedWritebackCreateLeavesTheName(t *testing.T) {
	const other = 987654321
	mknod := func(wfs *WFS, dir uint64) (uint64, fuse.Status) {
		out := &fuse.EntryOut{}
		st := wfs.Mknod(nil, &fuse.MknodIn{InHeader: fuse.InHeader{NodeId: dir}, Mode: 0o644}, "new", out)
		return out.NodeId, st
	}
	create := func(wfs *WFS, dir uint64) (uint64, fuse.Status) {
		wfs.option.EagerFilerCreate = true
		out := &fuse.CreateOut{}
		st := wfs.Create(nil, &fuse.CreateIn{InHeader: fuse.InHeader{NodeId: dir}, Flags: syscall.O_WRONLY | syscall.O_CREAT, Mode: 0o644}, "new", out)
		return out.NodeId, st
	}
	for _, c := range []struct {
		name       string
		call       func(*WFS, uint64) (uint64, fuse.Status)
		failLookup error
	}{
		{"mknod", mknod, nil},
		{"create", create, nil},
		{"unknown", mknod, status.Error(codes.Internal, "no answer")},
	} {
		t.Run(c.name, func(t *testing.T) {
			oldSleep := metadataFlushSleep
			metadataFlushSleep = func(context.Context, time.Duration) {}
			t.Cleanup(func() { metadataFlushSleep = oldSleep })
			wfs, fake, _, _ := newRenameRaceWFS(t)
			wfs.option.WritebackCache = true
			runInode := addRenameRaceDir(wfs, fake, "/checkpoints/run")
			arrived, release := fake.holdCreate(t, "new")

			// The call waits for the handle of a deleted file that had the name.
			deleted := wfs.inodeToPath.Lookup("/checkpoints/run/new", 1, false, false, 555, true)
			fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, deleted, &filer_pb.Entry{Name: "new", Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Inode: deleted}}, 0, 0)
			fh.isDeleted = true
			lock := wfs.fhLockTable.AcquireLock("test", fh.fh, util.ExclusiveLock)

			type result struct {
				node uint64
				st   fuse.Status
			}
			done := make(chan result, 1)
			go func() {
				node, st := c.call(wfs, runInode)
				done <- result{node, st}
			}()
			select {
			case <-arrived:
			case <-time.After(300 * time.Millisecond):
			}
			fake.swapEntries(map[util.FullPath]*filer_pb.Entry{"/checkpoints/run/new": {Name: "new", Content: []byte("theirs"), Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Inode: other}}})
			fake.mu.Lock()
			fake.failLookup = c.failLookup
			fake.mu.Unlock()
			release()
			time.Sleep(300 * time.Millisecond)
			wfs.fhLockTable.ReleaseLock(fh.fh, lock)
			made := <-done
			if made.st != fuse.OK {
				t.Fatalf("made: %v, want OK", made.st)
			}
			for deadline := time.Now().Add(5 * time.Second); wfs.asyncCreates.Load() != 0; time.Sleep(time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("the background create did not finish")
				}
			}
			if got := wfs.inodeToPath.Lookup("/checkpoints/run/new", 2, false, false, other, true); got == made.node {
				t.Errorf("a lookup of the other file is answered with the refused node %d", got)
			}
		})
	}
}
