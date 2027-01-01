package mount

import (
	"context"
	"errors"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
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

// A filer without the check would replace the target: EINVAL before anything is
// sent, so no rename happened. It can be another one than the filer that was
// asked, as they can share an address.
func TestNoReplaceRenameIsSentOnlyIfEveryFilerChecks(t *testing.T) {
	const checks, looks = filer_pb.CapabilityRenameNoReplace, filer_pb.CapabilityCreateChecksDirectory
	for _, tc := range []struct {
		name         string
		capabilities []string
		sent         bool
	}{
		{"an older filer", nil, false},
		{"a newer filer beside an older one", []string{checks, looks}, false},
		{"newer filers", []string{checks, looks, filer_pb.OfEveryFiler(checks)}, true},
		{"filers that all have what is newer than the check", []string{checks, looks, filer_pb.OfEveryFiler(looks)}, true},
		{"a filer that does not tell of the others", []string{checks}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs, fake, dir := newNoReplaceRename(t, tc.capabilities...)
			want, renames := fuse.EINVAL, int32(0)
			if tc.sent {
				want, renames = fuse.Status(syscall.EEXIST), 1
			}
			if got := renameWithFlags(wfs, dir, "a", "b", RenameNoReplace); got != want {
				t.Fatalf("RENAME_NOREPLACE onto b = %v, want %v", got, want)
			}
			if got := fake.renames.Load(); got != renames {
				t.Fatalf("renames sent = %d, want %d", got, renames)
			}
			if b := fake.stored("/checkpoints/b"); b.GetAttributes().GetInode() != 22 {
				t.Fatalf("b = %v, want it as it was", b)
			}
		})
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
	wfs.everyFilerCaps.Load().readAt = time.Now().Add(-filerCapsRecheck)
	if got := renameWithFlags(wfs, dir, "a", "c", RenameNoReplace); got != fuse.OK {
		t.Fatalf("RENAME_NOREPLACE after the filer was upgraded = %v, want OK", got)
	}
}

// A filer replaced by an older one under a running mount: the list read before
// it had the check, and is read again once it is filerCapsRecheck old.
func TestNoReplaceRenameRereadsCapabilitiesItHad(t *testing.T) {
	wfs, fake, dir := newNoReplaceRename(t, filer_pb.CapabilityRenameNoReplace)
	if got := renameWithFlags(wfs, dir, "a", "c", RenameNoReplace); got != fuse.OK {
		t.Fatalf("RENAME_NOREPLACE to a free name = %v, want OK", got)
	}
	fake.capabilities = []string{filer_pb.CapabilityRenameNoReplace, filer_pb.CapabilityCreateChecksDirectory}
	wfs.everyFilerCaps.Load().readAt = time.Now().Add(-filerCapsRecheck)
	if got := renameWithFlags(wfs, dir, "c", "b", RenameNoReplace); got != fuse.EINVAL {
		t.Fatalf("RENAME_NOREPLACE after a filer was replaced by an older one = %v, want EINVAL", got)
	}
	if got := fake.renames.Load(); got != 1 {
		t.Fatalf("renames sent = %d, want only the first", got)
	}
}

// Asking for all filers again leaves alone what the mount has learned of the
// one it asked before: a reply without the *_checked field takes that back.
func TestNoReplaceRenameKeepsOtherCapabilities(t *testing.T) {
	wfs, fake, dir := newNoReplaceRename(t, filer_pb.CapabilityRenameNoReplace, filer_pb.CapabilityAppendConditions)
	hasAppend := func() bool {
		has, err := wfs.filerHasCapability(context.Background(), filer_pb.CapabilityAppendConditions)
		return has && err == nil
	}
	if !hasAppend() {
		t.Fatal("the filer's capability was not read")
	}
	fake.capabilities = []string{filer_pb.CapabilityRenameNoReplace}
	if got := renameWithFlags(wfs, dir, "a", "c", RenameNoReplace); got != fuse.OK {
		t.Fatalf("RENAME_NOREPLACE to a free name = %v, want OK", got)
	}
	if !hasAppend() {
		t.Fatal("the other capability is gone")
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

// With the writeback cache, a change made through a handle is published by
// the deferred flush after close. A RENAME_NOREPLACE the filer refused
// before the change moved nothing, so that flush still publishes the change
// under the name: read back through the filer.
func TestRefusedNoReplaceRenameKeepsWritebackFlush(t *testing.T) {
	wfs, fake, dir := newNoReplaceRename(t, filer_pb.CapabilityRenameNoReplace)
	wfs.option.WritebackCache = true
	inode := wfs.inodeToPath.Lookup("/checkpoints/a", time.Now().Unix(), false, false, 11, true)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, fake.stored("/checkpoints/a"), 0, 0, false)
	fh.RememberPath("/checkpoints/a")
	fh.writebackContentError = new(atomic.Bool)
	if got := renameWithFlags(wfs, dir, "a", "b", RenameNoReplace); got != fuse.Status(syscall.EEXIST) {
		t.Fatalf("RENAME_NOREPLACE onto b = %v, want EEXIST", got)
	}
	// Changed after the refusal: the rename's own flush did not carry it.
	fh.UpdateEntry(func(e *filer_pb.Entry) { e.Attributes.FileMode = 0o600 })
	fh.dirtyMetadata.Store(true)
	wfs.completeAsyncFlush(fh)
	if a := fake.stored("/checkpoints/a"); a.GetAttributes().GetFileMode() != 0o600 {
		t.Fatalf("a at the filer after the deferred flush = %v, want mode 0600: the flush after the refused rename published nothing", a.GetAttributes())
	}
	if b := fake.stored("/checkpoints/b"); b.GetAttributes().GetInode() != 22 {
		t.Fatalf("b = %v, want it as it was", b)
	}
}

// With the writeback cache, a change made through a handle left open across
// a rename is published by the deferred flush after close, under the new name.
func TestRenamedOpenHandleKeepsWritebackFlush(t *testing.T) {
	wfs, fake, dir := newNoReplaceRename(t, filer_pb.CapabilityRenameNoReplace)
	wfs.option.WritebackCache = true
	inode := wfs.inodeToPath.Lookup("/checkpoints/a", time.Now().Unix(), false, false, 11, true)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, fake.stored("/checkpoints/a"), 0, 0, false)
	fh.RememberPath("/checkpoints/a")
	fh.writebackContentError = new(atomic.Bool)
	if got := renameWithFlags(wfs, dir, "a", "c", 0); got != fuse.OK {
		t.Fatalf("rename a to c = %v, want OK", got)
	}
	fh.UpdateEntry(func(e *filer_pb.Entry) { e.Attributes.FileMode = 0o600 })
	fh.dirtyMetadata.Store(true)
	wfs.completeAsyncFlush(fh)
	if c := fake.stored("/checkpoints/c"); c.GetAttributes().GetFileMode() != 0o600 {
		t.Fatalf("c at the filer after the deferred flush = %v, want mode 0600: the flush after the rename published nothing", c.GetAttributes())
	}
	if a := fake.stored("/checkpoints/a"); a != nil {
		t.Fatalf("a = %v after the rename, want it gone", a)
	}
}

// Once the rename is refused or applied here, an open handle of the source
// publishes again, under whichever name it has. After a failure the mount
// cannot read (a failed store write), the rename may have run and the handle
// stays marked.
func TestRenameOutcomeDecidesSourceMark(t *testing.T) {
	for _, tc := range []struct {
		name       string
		flags      uint32
		target     string
		setup      func(*renameRaceFiler)
		want       fuse.Status
		wantMarked bool
	}{
		{"target exists", RenameNoReplace, "b", nil, fuse.Status(syscall.EEXIST), false},
		{"source gone at the filer", 0, "c", func(f *renameRaceFiler) {
			f.refuseRename = status.Error(codes.Unknown, "/checkpoints/a not found: "+filer_pb.ErrNotFound.Error())
		}, fuse.Status(syscall.ENOENT), false},
		{"target directory not empty", 0, "c", func(f *renameRaceFiler) {
			f.refuseRename = status.Error(codes.Unknown, "/checkpoints/c is not empty")
		}, fuse.Status(syscall.ENOTEMPTY), false},
		{"target not a directory", 0, "c", func(f *renameRaceFiler) {
			f.refuseRename = status.Error(codes.Unknown, "/checkpoints/c is not directory")
		}, fuse.ENOTDIR, false},
		{"moved", 0, "c", nil, fuse.OK, false},
		{"reply without the checked field", RenameNoReplace, "c", func(f *renameRaceFiler) { f.uncheckedReply = true }, fuse.EIO, false},
		{"store write failed", 0, "c", func(f *renameRaceFiler) { f.failRenames = true }, fuse.EIO, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs, fake, dir := newNoReplaceRename(t, filer_pb.CapabilityRenameNoReplace)
			inode := wfs.inodeToPath.Lookup("/checkpoints/a", time.Now().Unix(), false, false, 11, true)
			fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, fake.stored("/checkpoints/a"), 0, 0, false)
			fh.RememberPath("/checkpoints/a")
			if tc.setup != nil {
				fake.mu.Lock()
				tc.setup(fake)
				fake.mu.Unlock()
			}
			if got := renameWithFlags(wfs, dir, "a", tc.target, tc.flags); got != tc.want {
				t.Fatalf("rename = %v, want %v", got, tc.want)
			}
			if fh.isRenamed.Load() != tc.wantMarked {
				t.Fatalf("source handle marked renamed = %v, want %v", fh.isRenamed.Load(), tc.wantMarked)
			}
		})
	}
}

// openWritebackHandle opens the stored file at p as a writeback handle.
func openWritebackHandle(t *testing.T, wfs *WFS, fake *renameRaceFiler, p util.FullPath, inode uint64) *FileHandle {
	t.Helper()
	wfs.option.WritebackCache = true
	wfs.option.CacheDirForWrite = t.TempDir()
	wfs.inodeToPath.Lookup(p, time.Now().Unix(), false, false, inode, true)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, fake.stored(p), 0, 0, false)
	fh.RememberPath(p)
	fh.writebackContentError = new(atomic.Bool)
	return fh
}

// changeAndClose changes the handle's mode and runs the deferred flush of its
// close.
func changeAndClose(wfs *WFS, fh *FileHandle) {
	fh.UpdateEntry(func(e *filer_pb.Entry) { e.Attributes.FileMode = 0o600 })
	fh.dirtyMetadata.Store(true)
	wfs.completeAsyncFlush(fh)
}

// A failure the mount could not read leaves the handle marked; a retry that
// moves the file settles the mark, so the change made after it is published
// under the new name.
func TestRenameRetryAfterUnreadableFailureKeepsWritebackFlush(t *testing.T) {
	wfs, fake, dir := newNoReplaceRename(t, filer_pb.CapabilityRenameNoReplace)
	fh := openWritebackHandle(t, wfs, fake, "/checkpoints/a", 11)
	fake.mu.Lock()
	fake.failRenames = true
	fake.mu.Unlock()
	if got := renameWithFlags(wfs, dir, "a", "c", 0); got != fuse.EIO {
		t.Fatalf("rename with a failed store write = %v, want EIO", got)
	}
	fake.mu.Lock()
	fake.failRenames = false
	fake.mu.Unlock()
	if got := renameWithFlags(wfs, dir, "a", "c", 0); got != fuse.OK {
		t.Fatalf("retried rename = %v, want OK", got)
	}
	changeAndClose(wfs, fh)
	if c := fake.stored("/checkpoints/c"); c.GetAttributes().GetFileMode() != 0o600 {
		t.Fatalf("c after the deferred flush = %v, want mode 0600: the retried rename left the handle marked", c.GetAttributes())
	}
}

// Renames of two names of one open file, in different directories, are at
// the filer together and both refused. Neither leaves the handle marked,
// whichever answer comes first.
func TestRefusedConcurrentRenamesKeepWritebackFlush(t *testing.T) {
	wfs, fake, checkpoints, final := newRenameRaceWFS(t)
	fake.capabilities = []string{filer_pb.CapabilityRenameNoReplace}
	file := func(name string, inode uint64) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Uid: 123, Gid: 456, Mtime: 1, Crtime: 1, Inode: inode}}
	}
	fake.mu.Lock()
	for _, dir := range []util.FullPath{"/checkpoints", "/final"} {
		fake.entries[dir.Child("a")] = file("a", 11)
		fake.entries[dir.Child("b")] = file("b", 22)
	}
	fake.mu.Unlock()
	fh := openWritebackHandle(t, wfs, fake, "/checkpoints/a", 11)
	wfs.inodeToPath.Lookup("/final/a", time.Now().Unix(), false, true, 11, true)

	results := make(chan fuse.Status, 2)
	var releases []func()
	for _, dir := range []uint64{checkpoints, final} {
		arrived, release := fake.holdRename(t)
		go func() { results <- renameWithFlags(wfs, dir, "a", "b", RenameNoReplace) }()
		waitFor(t, "a rename at the filer", arrived)
		releases = append(releases, release)
	}
	for _, release := range releases {
		release()
		if got := waitStatus(t, "a refused rename", results); got != fuse.Status(syscall.EEXIST) {
			t.Fatalf("RENAME_NOREPLACE onto b = %v, want EEXIST", got)
		}
	}
	changeAndClose(wfs, fh)
	if a := fake.stored("/checkpoints/a"); a.GetAttributes().GetFileMode() != 0o600 {
		t.Fatalf("a after the deferred flush = %v, want mode 0600: a refused rename left the handle marked", a.GetAttributes())
	}
}

// A deferred flush that starts while a rename of the file is at the filer
// waits for it, then publishes under the name it left. After a failure the
// mount cannot read, it publishes nothing and retains the change for
// recovery.
func TestDeferredFlushDuringRenameWaitsForItsOutcome(t *testing.T) {
	oldSleep := metadataFlushSleep
	metadataFlushSleep = func(context.Context, time.Duration) {}
	t.Cleanup(func() { metadataFlushSleep = oldSleep })
	for _, tc := range []struct {
		name     string
		flags    uint32
		target   string
		fail     bool
		want     fuse.Status
		at       util.FullPath
		wantMode uint32
	}{
		{"moved", 0, "c", false, fuse.OK, "/checkpoints/c", 0o600},
		{"refused", RenameNoReplace, "b", false, fuse.Status(syscall.EEXIST), "/checkpoints/a", 0o600},
		{"store write failed", 0, "c", true, fuse.EIO, "/checkpoints/a", 0o644},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs, fake, dir := newNoReplaceRename(t, filer_pb.CapabilityRenameNoReplace)
			fake.mu.Lock()
			fake.failRenames = tc.fail
			fake.mu.Unlock()
			fh := openWritebackHandle(t, wfs, fake, "/checkpoints/a", 11)
			arrived, release := fake.holdRename(t)
			renamed := make(chan fuse.Status, 1)
			go func() { renamed <- renameWithFlags(wfs, dir, "a", tc.target, tc.flags) }()
			waitFor(t, "the rename at the filer", arrived)
			flushed := make(chan fuse.Status, 1)
			go func() {
				changeAndClose(wfs, fh)
				flushed <- fuse.OK
			}()
			if !stillWaiting(flushed) {
				t.Fatal("the deferred flush finished while the rename was at the filer")
			}
			release()
			if got := waitStatus(t, "the rename", renamed); got != tc.want {
				t.Fatalf("rename = %v, want %v", got, tc.want)
			}
			waitStatus(t, "the deferred flush", flushed)
			if e := fake.stored(tc.at); e.GetAttributes().GetFileMode() != tc.wantMode {
				t.Fatalf("%s after the deferred flush = %v, want mode %o", tc.at, e.GetAttributes(), tc.wantMode)
			}
			root, _ := wfs.failedContentDir()
			records, _ := os.ReadDir(root)
			if retained := len(records) > 0; retained != tc.fail {
				t.Fatalf("recovery records %d, want retained %v", len(records), tc.fail)
			}
		})
	}
}

// Refusals are read from the filer's words about the path they name, not from
// the same words in a path that a transport error quotes.
func TestRenameRefusalNamesItsPath(t *testing.T) {
	rename := func(oldDir, oldName, newName string) *filer_pb.StreamRenameEntryRequest {
		return &filer_pb.StreamRenameEntryRequest{OldDirectory: oldDir, OldName: oldName, NewDirectory: oldDir, NewName: newName}
	}
	lost := "receive: rpc error: code = Unavailable desc = connection reset"
	for _, tc := range []struct {
		name    string
		request *filer_pb.StreamRenameEntryRequest
		err     string
		want    fuse.Status
	}{
		{"source gone", rename("/www", "a", "b"), "rpc error: code = Unknown desc = /www/a not found: " + filer_pb.ErrNotFound.Error(), fuse.Status(syscall.ENOENT)},
		{"source gone under the root", rename("/", "a", "b"), "rpc error: code = Unknown desc = //a not found: " + filer_pb.ErrNotFound.Error(), fuse.Status(syscall.ENOENT)},
		{"source gone before the move", rename("/www", "a", "b"), "rpc error: code = Unknown desc = " + filer_pb.ErrNotFound.Error(), fuse.Status(syscall.ENOENT)},
		{"target exists", rename("/www", "a", "b"), "rpc error: code = AlreadyExists desc = /www/b: " + filer_pb.ErrEntryAlreadyExists.Error(), fuse.Status(syscall.EEXIST)},
		{"target not empty", rename("/www", "d", "e"), "/www/e is not empty", fuse.Status(syscall.ENOTEMPTY)},
		{"target not a directory", rename("/www", "d", "e"), "/www/e is not directory", fuse.ENOTDIR},
		{"write-once", rename("/www", "d", "e"), "rpc error: code = PermissionDenied desc = /www/e: operation not permitted", fuse.EPERM},
		{"lost reply, source named not found", rename("/www", "404 not found.html", "x.html"), "dir Rename /www/404 not found.html => /www/x.html " + lost, fuse.EIO},
		{"lost reply, target named after the source", rename("/www", "a", "a not found"), "dir Rename /www/a => /www/a not found " + lost, fuse.EIO},
		{"lost reply, source named after the target", rename("/www", "e is not empty", "e"), "dir Rename /www/e is not empty => /www/e " + lost, fuse.EIO},
		{"failed store write naming the words", rename("/not found", "a", "b"), "rpc error: code = Unknown desc = /not found/a move error: store write failed", fuse.EIO},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := renameRefusal(errors.New(tc.err), tc.request); got != tc.want {
				t.Fatalf("renameRefusal(%q) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

// A close's deferred flush that starts while the retry of a rename that
// failed unreadably is at the filer waits for the retry, then publishes under
// the name it left.
func TestDeferredFlushDuringRenameRetryWaitsForItsOutcome(t *testing.T) {
	wfs, fake, dir := newNoReplaceRename(t, filer_pb.CapabilityRenameNoReplace)
	fh := openWritebackHandle(t, wfs, fake, "/checkpoints/a", 11)
	fake.mu.Lock()
	fake.failRenames = true
	fake.mu.Unlock()
	if got := renameWithFlags(wfs, dir, "a", "c", 0); got != fuse.EIO {
		t.Fatalf("rename with a failed store write = %v, want EIO", got)
	}
	fake.mu.Lock()
	fake.failRenames = false
	fake.mu.Unlock()
	arrived, release := fake.holdRename(t)
	renamed := make(chan fuse.Status, 1)
	go func() { renamed <- renameWithFlags(wfs, dir, "a", "c", 0) }()
	waitFor(t, "the retry at the filer", arrived)
	flushed := make(chan fuse.Status, 1)
	go func() {
		changeAndClose(wfs, fh)
		flushed <- fuse.OK
	}()
	if !stillWaiting(flushed) {
		t.Fatal("the deferred flush finished while the retry was at the filer")
	}
	release()
	if got := waitStatus(t, "the retry", renamed); got != fuse.OK {
		t.Fatalf("retried rename = %v, want OK", got)
	}
	waitStatus(t, "the deferred flush", flushed)
	if c := fake.stored("/checkpoints/c"); c.GetAttributes().GetFileMode() != 0o600 {
		t.Fatalf("c after the deferred flush = %v, want mode 0600", c.GetAttributes())
	}
}
