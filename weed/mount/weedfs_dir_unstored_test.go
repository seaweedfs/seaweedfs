package mount

import (
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// newUnstoredFileWFS mounts /d with the directories src and sub, and makes a
// file f in sub that stays open.
func newUnstoredFileWFS(t *testing.T) (wfs *WFS, fake *renameRaceFiler, parent, sub fuse.InHeader, out *fuse.CreateOut) {
	t.Helper()
	wfs, _ = newCreateTestWFS(t)
	fake = &renameRaceFiler{entries: map[util.FullPath]*filer_pb.Entry{}}
	startFakeFiler(t, wfs, stickyDirFiler{fake})
	for _, p := range []util.FullPath{"/d", "/d/src", "/d/sub"} {
		fake.entries[p] = &filer_pb.Entry{
			Name:        p.Name(),
			IsDirectory: true,
			Attributes:  &filer_pb.FuseAttributes{FileMode: 0o755 | 1<<31, Mtime: 1, Crtime: 1},
		}
	}
	parent = callerHeader(wfs.inodeToPath.Lookup("/d", time.Now().Unix(), true, false, 0, true), 0, 0)
	sub = callerHeader(wfs.inodeToPath.Lookup("/d/sub", time.Now().Unix(), true, false, 0, true), 0, 0)
	out = &fuse.CreateOut{}
	in := &fuse.CreateIn{InHeader: sub, Flags: syscall.O_WRONLY | syscall.O_CREAT, Mode: 0o644}
	if code := wfs.Create(nil, in, "f", out); code != fuse.OK {
		t.Fatalf("Create = %v", code)
	}
	return
}

// The filer has no entry of a new file until its first flush, and takes the
// directory it is in for empty until then.
func TestRmdirRefusesADirectoryWithAFileNotStoredYet(t *testing.T) {
	for _, then := range []string{"flushed", "unlinked", "name taken"} {
		t.Run(then, func(t *testing.T) {
			wfs, fake, parent, sub, out := newUnstoredFileWFS(t)
			if code := wfs.Rmdir(nil, &parent, "sub"); code != fuse.Status(syscall.ENOTEMPTY) {
				t.Fatalf("Rmdir with a new file open = %v, want ENOTEMPTY", code)
			}
			if fake.stored("/d/sub") == nil {
				t.Fatal("the filer was asked to delete the directory")
			}

			switch then {
			case "flushed":
				file := callerHeader(out.NodeId, 0, 0)
				if code := wfs.Flush(nil, &fuse.FlushIn{InHeader: file, Fh: out.Fh}); code != fuse.OK {
					t.Fatalf("Flush = %v", code)
				}
			case "unlinked":
				if code := wfs.Unlink(nil, &sub, "f"); code != fuse.OK {
					t.Fatalf("Unlink = %v", code)
				}
			case "name taken": // by another mount's rename, of a file that is gone again
				wfs.markNameTaken(out.NodeId, meta_cache.EntryInvalidation{TsNs: time.Now().Add(time.Minute).UnixNano()})
			}
			// The fake filer deletes whatever it is asked to.
			if code := wfs.Rmdir(nil, &parent, "sub"); code != fuse.OK || fake.stored("/d/sub") != nil {
				t.Fatalf("Rmdir = %v, want the filer asked", code)
			}
		})
	}
}

// The filer replaces a directory it takes for empty with the renamed one.
func TestRenameRefusesToReplaceADirectoryWithAFileNotStoredYet(t *testing.T) {
	wfs, fake, parent, sub, _ := newUnstoredFileWFS(t)
	rename := func() fuse.Status {
		return wfs.Rename(nil, &fuse.RenameIn{InHeader: parent, Newdir: parent.NodeId}, "src", "sub")
	}
	if code := rename(); code != fuse.Status(syscall.ENOTEMPTY) {
		t.Fatalf("Rename over a directory with a new file open = %v, want ENOTEMPTY", code)
	}
	if fake.renames.Load() != 0 {
		t.Fatal("the filer was asked to rename")
	}

	if code := wfs.Unlink(nil, &sub, "f"); code != fuse.OK {
		t.Fatalf("Unlink = %v", code)
	}
	if code := rename(); code != fuse.OK || fake.renames.Load() != 1 {
		t.Fatalf("Rename = %v, want the filer asked", code)
	}
}

// Another client has renamed the directory, and the file still has its old path here.
func TestRmdirRefusesARenamedDirectoryWithAFileNotStoredYet(t *testing.T) {
	wfs, fake, parent, sub, _ := newUnstoredFileWFS(t)
	now := time.Now().UnixNano()
	if _, moved := wfs.inodeToPath.MoveDirectory(sub.NodeId, "/d/sub", "/d/new", sub.NodeId, now, now); !moved {
		t.Fatal("the directory was not moved")
	}
	entry := fake.entries["/d/sub"]
	delete(fake.entries, "/d/sub")
	entry.Name, fake.entries["/d/new"] = "new", entry

	if code := wfs.Rmdir(nil, &parent, "new"); code != fuse.Status(syscall.ENOTEMPTY) {
		t.Fatalf("Rmdir with a new file open = %v, want ENOTEMPTY", code)
	}
}
