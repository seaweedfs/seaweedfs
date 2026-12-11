package mount

import (
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func renameWithFlags(wfs *WFS, dirInode uint64, oldName, newName string, flags uint32) fuse.Status {
	return wfs.Rename(make(chan struct{}), &fuse.RenameIn{
		InHeader: fuse.InHeader{NodeId: dirInode, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}},
		Newdir:   dirInode,
		Flags:    flags,
	}, oldName, newName)
}

func newNoReplaceRename(t *testing.T, capabilities ...string) (*WFS, *renameRaceFiler, uint64) {
	t.Helper()
	wfs, fake, dirInode, _ := newRenameRaceWFS(t)
	fake.capabilities = capabilities
	file := func(name string, inode uint64) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Uid: 123, Gid: 456, Mtime: 1, Crtime: 1, Inode: inode}}
	}
	fake.mu.Lock()
	fake.entries["/checkpoints/a"] = file("a", 11)
	fake.entries["/checkpoints/b"] = file("b", 22)
	fake.mu.Unlock()
	return wfs, fake, dirInode
}

// RENAME_NOREPLACE onto an existing name: EEXIST, and both files stay.
func TestNoReplaceRenameOntoExistingTargetFails(t *testing.T) {
	wfs, fake, dir := newNoReplaceRename(t, filer_pb.CapabilityRenameNoReplace)
	if got := renameWithFlags(wfs, dir, "a", "b", RenameNoReplace); got != fuse.Status(syscall.EEXIST) {
		t.Fatalf("RENAME_NOREPLACE onto b = %v, want EEXIST", got)
	}
	if a, b := fake.stored("/checkpoints/a"), fake.stored("/checkpoints/b"); a.GetAttributes().GetInode() != 11 || b.GetAttributes().GetInode() != 22 {
		t.Fatalf("after the refused rename a=%v b=%v, want both as they were", a, b)
	}
}

// RENAME_NOREPLACE to a free name moves the file, and the request asks the
// filer to check.
func TestNoReplaceRenameToFreeNameMoves(t *testing.T) {
	wfs, fake, dir := newNoReplaceRename(t, filer_pb.CapabilityRenameNoReplace)
	if got := renameWithFlags(wfs, dir, "a", "c", RenameNoReplace); got != fuse.OK {
		t.Fatalf("RENAME_NOREPLACE to a free name = %v, want OK", got)
	}
	if c := fake.stored("/checkpoints/c"); c.GetAttributes().GetInode() != 11 {
		t.Fatalf("c after the rename = %v, want the moved file", c)
	}
	if !fake.lastRename.GetFailIfTargetExists() {
		t.Fatalf("rename request %+v does not ask for fail_if_target_exists", fake.lastRename)
	}
}

// A filer that does not advertise the check would replace the target: EINVAL
// before anything is sent, so no rename happened.
func TestNoReplaceRenameToFilerWithoutCheckIsRefusedBeforeSending(t *testing.T) {
	wfs, fake, dir := newNoReplaceRename(t)
	if got := renameWithFlags(wfs, dir, "a", "b", RenameNoReplace); got != fuse.EINVAL {
		t.Fatalf("RENAME_NOREPLACE to a filer without the check = %v, want EINVAL", got)
	}
	if got := fake.renames.Load(); got != 0 {
		t.Fatalf("renames sent = %d, want 0", got)
	}
	if b := fake.stored("/checkpoints/b"); b.GetAttributes().GetInode() != 22 {
		t.Fatalf("b = %v, want it as it was", b)
	}
}

// A filer upgraded under a running mount: the list read before it lacked the
// check, and is read again once it is filerCapsRecheck old.
func TestNoReplaceRenameRereadsCapabilitiesItLacked(t *testing.T) {
	wfs, fake, dir := newNoReplaceRename(t)
	if got := renameWithFlags(wfs, dir, "a", "c", RenameNoReplace); got != fuse.EINVAL {
		t.Fatalf("RENAME_NOREPLACE to a filer without the check = %v, want EINVAL", got)
	}
	fake.capabilities = []string{filer_pb.CapabilityRenameNoReplace}
	if got := renameWithFlags(wfs, dir, "a", "c", RenameNoReplace); got != fuse.EINVAL {
		t.Fatalf("RENAME_NOREPLACE right after the read = %v, want EINVAL from the kept list", got)
	}
	wfs.filerCaps.Load().readAt = time.Now().Add(-filerCapsRecheck)
	if got := renameWithFlags(wfs, dir, "a", "c", RenameNoReplace); got != fuse.OK {
		t.Fatalf("RENAME_NOREPLACE after the filer was upgraded = %v, want OK", got)
	}
}

// A filer whose capabilities cannot be read is not one without the check:
// EIO, not the EINVAL that sends the caller to a lookup-then-rename fallback.
func TestNoReplaceRenameWhenCapabilitiesCannotBeReadFails(t *testing.T) {
	wfs, fake, dir := newNoReplaceRename(t, filer_pb.CapabilityRenameNoReplace)
	fake.capabilitiesErr = status.Error(codes.Internal, "configuration read failed")
	if got := renameWithFlags(wfs, dir, "a", "c", RenameNoReplace); got != fuse.EIO {
		t.Fatalf("RENAME_NOREPLACE with unreadable capabilities = %v, want EIO", got)
	}
	if got := fake.renames.Load(); got != 0 {
		t.Fatalf("renames sent = %d, want 0", got)
	}
	fake.capabilitiesErr = nil
	if got := renameWithFlags(wfs, dir, "a", "c", RenameNoReplace); got != fuse.OK {
		t.Fatalf("RENAME_NOREPLACE once the capabilities read = %v, want OK", got)
	}
}

// A filer that advertised the check answers without saying it checked: the
// rename ran, so the mount applies it to its own names and reports EIO, not
// EINVAL (which says nothing happened).
func TestNoReplaceRenameReplyWithoutCheckedFieldFails(t *testing.T) {
	wfs, fake, dir := newNoReplaceRename(t, filer_pb.CapabilityRenameNoReplace)
	fake.uncheckedReply = true
	inode := wfs.inodeToPath.Lookup("/checkpoints/a", time.Now().Unix(), false, false, 11, true)
	if got := renameWithFlags(wfs, dir, "a", "c", RenameNoReplace); got != fuse.EIO {
		t.Fatalf("RENAME_NOREPLACE with an unchecked reply = %v, want EIO", got)
	}
	if p, code := wfs.inodeToPath.GetPath(inode); code != fuse.OK || p != "/checkpoints/c" {
		t.Fatalf("the moved file is at %q (%v) here, want /checkpoints/c as at the filer", p, code)
	}
}

// The unchecked rename of a directory across parents ran, so the parents'
// subdirectory counts move with it, as for a checked one.
func TestNoReplaceRenameReplyWithoutCheckedFieldMovesSubdirCounts(t *testing.T) {
	wfs, fake, checkpoints, final := newRenameRaceWFS(t)
	fake.capabilities = []string{filer_pb.CapabilityRenameNoReplace}
	fake.uncheckedReply = true
	fake.mu.Lock()
	fake.entries["/checkpoints/d"] = &filer_pb.Entry{Name: "d", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(0o755 | 1<<31), Uid: 123, Gid: 456, Mtime: 1, Crtime: 1, Inode: 33}}
	fake.mu.Unlock()
	wfs.inodeToPath.SetSubdirCount("/checkpoints", 1)
	wfs.inodeToPath.SetSubdirCount("/final", 0)
	got := wfs.Rename(make(chan struct{}), &fuse.RenameIn{
		InHeader: fuse.InHeader{NodeId: checkpoints, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}},
		Newdir:   final,
		Flags:    RenameNoReplace,
	}, "d", "d")
	if got != fuse.EIO {
		t.Fatalf("RENAME_NOREPLACE with an unchecked reply = %v, want EIO", got)
	}
	if from, to := wfs.inodeToPath.GetSubdirCount("/checkpoints"), wfs.inodeToPath.GetSubdirCount("/final"); from != 0 || to != 1 {
		t.Fatalf("subdirectory counts /checkpoints=%d /final=%d, want 0 and 1", from, to)
	}
}

// An unflagged rename asks for no check and needs no capability.
func TestPlainRenameAsksForNoCheck(t *testing.T) {
	wfs, fake, dir := newNoReplaceRename(t)
	if got := renameWithFlags(wfs, dir, "a", "b", 0); got != fuse.OK {
		t.Fatalf("plain rename over b = %v, want OK", got)
	}
	if fake.lastRename.GetFailIfTargetExists() {
		t.Fatal("a plain rename asked for fail_if_target_exists")
	}
}
