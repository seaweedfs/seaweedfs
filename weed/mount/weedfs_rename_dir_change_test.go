//go:build !freebsd

package mount

import (
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"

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
