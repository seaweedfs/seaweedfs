package mount

import (
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestSetgidDirectoryPassesOnItsGroup(t *testing.T) {
	for _, tc := range []struct{ dirMode, dirGid uint32 }{{0o777, 100}, {0o2777, 100}, {0o2777, 0}} {
		dirMode := tc.dirMode
		wfs, fake := newCreateTestWFS(t)
		wfs.option.MountMode = 0o777 // the root, owned by 99:100
		header := callerHeader(1, 123, 456)
		if code := wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: callerHeader(1, 99, tc.dirGid), Mode: dirMode}, "shared", &fuse.EntryOut{}); code != fuse.OK {
			t.Fatalf("mkdir shared: %v", code)
		}
		inode, _ := wfs.inodeToPath.GetInode(util.FullPath("/shared"))
		header.NodeId = inode

		wantGid, wantDirMode := uint32(456), uint32(0o755)
		if dirMode&0o2000 != 0 {
			wantGid, wantDirMode = tc.dirGid, 0o2755
		}
		check := func(what string, code fuse.Status, out *fuse.EntryOut, mode uint32, stored bool) {
			t.Helper()
			if code != fuse.OK || out.Gid != wantGid || out.Mode&0o7777 != mode {
				t.Errorf("%s in a folder of mode %o group %d: %v, gid %d mode %o, want gid %d mode %o", what, dirMode, tc.dirGid, code, out.Gid, out.Mode&0o7777, wantGid, mode)
			}
			if got := fake.snapshot(); stored && got.gid != wantGid {
				t.Errorf("%s in a folder of mode %o group %d: stored gid %d, want %d", what, dirMode, tc.dirGid, got.gid, wantGid)
			}
		}

		out := &fuse.EntryOut{}
		code := wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: header, Mode: 0o755}, "dir", out)
		check("mkdir", code, out, wantDirMode, true)

		out = &fuse.EntryOut{}
		code = wfs.Symlink(nil, &header, "target", "link", out)
		check("symlink", code, out, 0o777, true)

		out = &fuse.EntryOut{}
		code = wfs.Mknod(nil, &fuse.MknodIn{InHeader: header, Mode: syscall.S_IFIFO | 0o644}, "pipe", out)
		check("mknod", code, out, 0o644, true)

		created := &fuse.CreateOut{}
		code = wfs.Create(nil, &fuse.CreateIn{InHeader: header, Flags: syscall.O_WRONLY | syscall.O_CREAT, Mode: 0o640}, "file", created)
		check("create", code, &created.EntryOut, 0o640, false)
		if code = wfs.Flush(nil, &fuse.FlushIn{InHeader: callerHeader(created.NodeId, 123, 456), Fh: created.Fh}); code != fuse.OK {
			t.Fatalf("flush: %v", code)
		}
		check("the flushed create", code, &created.EntryOut, 0o640, true)

		wfs.fhMap.GetFileHandle(FileHandleId(created.Fh)).dirtyMetadata.Store(true)
		if code = wfs.Flush(nil, &fuse.FlushIn{InHeader: callerHeader(created.NodeId, 124, 789), Fh: created.Fh}); code != fuse.OK {
			t.Fatalf("flush by another user: %v", code)
		}
		check("the flush by another user", code, &created.EntryOut, 0o640, true)
	}
}

// A program in a folder of another group must not run with that group's rights.
func TestSetgidDirectoryGivesNoProgramItsGroup(t *testing.T) {
	lookup := lookupSupplementaryGroupIDs
	clearSupplementaryGroupCache()
	t.Cleanup(func() { lookupSupplementaryGroupIDs = lookup; clearSupplementaryGroupCache() })
	lookupSupplementaryGroupIDs = func(uid uint32) ([]string, error) {
		if uid == 124 {
			return []string{"456", "100"}, nil
		}
		return []string{"456"}, nil
	}

	dir := &filer_pb.Entry{IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Gid: 100, FileMode: 0o2777}}
	for _, tc := range []struct{ uid, gid, mode, want uint32 }{
		{123, 456, 0o2755, 0o755},
		{123, 456, 0o2745, 0o2745}, // not a program of the group: the bit has no such meaning
		{123, 100, 0o2755, 0o2755},
		{124, 456, 0o2755, 0o2755},
		{0, 0, 0o2755, 0o2755},
	} {
		entry := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{Uid: tc.uid, Gid: tc.gid, FileMode: tc.mode}}
		inheritGroup(dir, entry)
		if entry.Attributes.FileMode != tc.want || entry.Attributes.Gid != 100 {
			t.Errorf("%o of %d:%d: mode %o gid %d, want %o gid 100", tc.mode, tc.uid, tc.gid, entry.Attributes.FileMode, entry.Attributes.Gid, tc.want)
		}
	}
}
