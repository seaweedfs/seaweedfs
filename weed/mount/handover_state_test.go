//go:build !windows

package mount

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/posixlock"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	hpb "github.com/seaweedfs/seaweedfs/weed/pb/mount_handover_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// newHandoverWFS builds a WFS without FUSE that has every table a handover
// touches, in writeback mode so the per-inode refusal flags are bound.
func newHandoverWFS(t *testing.T) *WFS {
	t.Helper()
	wfs := newInvalidateTestWFS(t)
	wfs.option.WritebackCache = true
	wfs.option.FilerMountRootPath = "/"
	wfs.option.KernelMountFlags = []string{"nodev", "nosuid"}
	wfs.dhMap = NewDirectoryHandleToInode()
	wfs.posixLocks = NewPosixLockTable()
	wfs.posixOwn = posixlock.NewManager()
	wfs.posixHolderTurns, wfs.posixKeyTurns = util.NewLockTable[lockHolder](), util.NewLockTable[string]()
	wfs.pendingAsyncFlush = make(map[uint64]chan struct{})
	wfs.atimeMap = make(map[uint64]time.Time)
	wfs.dirMtimeMap = make(map[uint64]time.Time)
	wfs.inodeToPath.RetainForgotten(8)
	return wfs
}

func exportToBytes(t *testing.T, wfs *WFS) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := wfs.ExportHandoverState(&buf); err != nil {
		t.Fatalf("export: %v", err)
	}
	return buf.Bytes()
}

func testEntry(name string, inode uint64) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name: name,
		Attributes: &filer_pb.FuseAttributes{
			FileMode: 0o644, FileSize: 10, Inode: inode, Mtime: 5, Uid: 1000, Gid: 1000,
		},
		Chunks: []*filer_pb.FileChunk{
			{FileId: "3,0102", Offset: 0, Size: 5, ModifiedTsNs: 7},
			{FileId: "3,0203", Offset: 5, Size: 5, IsChunkManifest: true},
		},
		Extended: map[string][]byte{"k": []byte("v")},
	}
}

// handoverFixture is the state the round trip carries.
type handoverFixture struct {
	dir, file, linked, removed, forgotten, unlinked uint64
	openA, openB                                    FileHandleId
	dirHandle                                       DirectoryHandleId
}

func populateForHandover(t *testing.T, wfs *WFS) handoverFixture {
	t.Helper()
	var fx handoverFixture
	now := time.Now().Unix()
	it := wfs.inodeToPath

	fx.dir = it.Lookup("/a", now, true, false, 0, true)
	it.SetSubdirCount("/a", 3)
	fx.file = it.Lookup("/a/f1", now, false, false, 0, true)
	it.Lookup("/a/f1", now, false, false, 0, true) // nlookup 2
	// A hard link: the same inode under a second name.
	if got := it.Lookup("/a/f1.link", now, false, true, fx.file, true); got != fx.file {
		t.Fatalf("hard link inode %d, want %d", got, fx.file)
	}
	fx.removed = it.Lookup("/a/gone", now, false, false, 0, true)
	it.RemovePath("/a/gone", nil) // the kernel still holds it, with no name
	fx.forgotten = it.Lookup("/a/g", now, false, false, 0, true)
	it.Forget(fx.forgotten, 1, nil, nil)
	fx.unlinked = it.Lookup("/a/tmp", now, false, false, 0, true)

	// A file opened twice, the second open O_APPEND, with state that changes
	// what later operations do.
	fhA, openA, _, _ := wfs.fhMap.AcquireFileHandle(wfs, fx.file, testEntry("f1", fx.file), 111, 5, false)
	fhA.RememberPath("/a/f1")
	_, openB, _, _ := wfs.fhMap.AcquireFileHandle(wfs, fx.file, nil, 0, 0, true)
	fx.openA, fx.openB = openA, openB
	fhA.contentType = "text/x-test"
	fhA.isRenamed.Store(true)
	fhA.nameTaken = true
	fhA.linkRefresh = []byte("link-id")
	fhA.linkedAt = "/dir/linked"
	fhA.renamedTsNs.Store(333)
	fhA.deleteEpoch = 3
	fhA.noteTruncate(7)

	// An unlinked file still open: dirty for good, its entry only in the handle.
	fhU, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, fx.unlinked, testEntry("tmp", fx.unlinked), 222, 6, false)
	fhU.RememberPath("/a/tmp")
	fhU.isDeleted, fhU.deleteEpoch = true, 1
	fhU.dirtyMetadata.Store(true)
	fhU.dirtyContent = true
	fhU.pendingAppend, fhU.pendingAppendOffset = true, 9
	state, _ := wfs.writebackContentErrors.Load(fx.unlinked)
	state.(*atomic.Bool).Store(true)

	// A directory handle mid-listing.
	var dh *DirectoryHandle
	fx.dirHandle, dh = wfs.AcquireDirectoryHandle()
	dh.inode.Store(42)
	dh.entryStreamOffset = 12
	dh.lastListedName = "x2"
	dh.snapshotTsNs = 4444
	dh.isFinished = true
	for i := 0; i < 3; i++ {
		name := fmt.Sprintf("x%d", i)
		dh.entryStream = append(dh.entryStream, &filer.Entry{
			FullPath: util.FullPath("/a").Child(name),
			Attr:     filer.Attr{Mode: 0o644, Inode: uint64(100 + i), FileSize: uint64(i), Mtime: time.Unix(5, 0), Crtime: time.Unix(4, 0)},
		})
	}

	// Locks.
	if s := wfs.posixLocks.SetLk(fx.file, lockRange{Start: 0, End: 99, Typ: f_WRLCK, Owner: 9, Pid: 3}); s != fuse.OK {
		t.Fatalf("SetLk: %v", s)
	}
	if s := wfs.posixLocks.SetLk(fx.file, lockRange{Start: 0, End: ^uint64(0), Typ: f_RDLCK, Owner: 11, Pid: 4, IsFlock: true}); s != fuse.OK {
		t.Fatalf("flock: %v", s)
	}
	wfs.fhLocks.add(uint64(openA), 9)
	wfs.fhLocks.add(uint64(openB), 12)
	wfs.posixSid = 777
	wfs.signature = 4242
	wfs.importRoutedLock(fx.file, "s3.fuse.lock:/a/f1", posixlock.Range{Start: 5, End: 8, Type: 1, Sid: 777, Owner: 9, Pid: 3})
	wfs.importRoutedLock(fx.file, "s3.fuse.lock:/a/f1", posixlock.Range{End: ^uint64(0), Type: 1, Sid: 777, Owner: 11, Pid: 4, IsFlock: true})
	// The one before of that name was removed, and another lock did not follow its file.
	wfs.importRoutedLock(fx.file+1000, "s3.fuse.lock:/a/f1", posixlock.Range{Start: 20, End: 29, Type: 2, Sid: 777, Owner: 9, Pid: 3})
	wfs.importRoutedLock(fx.file, "s3.fuse.lock:/before", posixlock.Range{Start: 5, End: 8, Type: 2, Sid: 777, Owner: 9, Pid: 3})
	wfs.posixKeys.add(lockHolder{inode: fx.file, owner: 9}, "s3.fuse.lock:/unanswered", uint64(openA))
	wfs.posixUnsettled.Store(keyOfHolder{lockHolder{inode: fx.file, owner: 9}, "s3.fuse.lock:/unanswered"}, struct{}{})
	wfs.posixRound.Store(5555)
	wfs.ownChangeTsNs.Store(6666)

	// Overlays.
	wfs.setAtime(fx.file, time.Unix(1700000000, 123))
	wfs.setDirMtime(fx.dir, time.Unix(1700000001, 456))
	wfs.rememberRemovedDir(fx.removed, &filer_pb.Entry{Name: "rd", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: 0o755}})
	wfs.metaCache.NoteSubscribedTsNs(98765)
	return fx
}

func sortedPaths(ps []util.FullPath) []string {
	out := make([]string, len(ps))
	for i, p := range ps {
		out[i] = string(p)
	}
	slices.Sort(out)
	return out
}

func requireSameInodeTables(t *testing.T, src, dst *InodeToPath) {
	t.Helper()
	src.RLock()
	defer src.RUnlock()
	dst.RLock()
	defer dst.RUnlock()
	if len(src.inode2path) != len(dst.inode2path) {
		t.Fatalf("inode2path: %d entries, want %d", len(dst.inode2path), len(src.inode2path))
	}
	for inode, want := range src.inode2path {
		got := dst.inode2path[inode]
		if got == nil {
			t.Fatalf("inode %d missing", inode)
		}
		if got.nlookup != want.nlookup || !slices.Equal(sortedPaths(got.appendPaths(nil)), sortedPaths(want.appendPaths(nil))) || got.path != want.path {
			t.Fatalf("inode %d: got %+v, want %+v", inode, got, want)
		}
	}
	if !reflect.DeepEqual(src.path2inode, dst.path2inode) {
		t.Fatalf("path2inode differs:\n got %v\nwant %v", dst.path2inode, src.path2inode)
	}
	if len(src.dirStates) != len(dst.dirStates) {
		t.Fatalf("dirStates: %d, want %d", len(dst.dirStates), len(src.dirStates))
	}
	for inode, want := range src.dirStates {
		got := dst.dirStates[inode]
		if got == nil || got.path != want.path || got.subdirCount != want.subdirCount {
			t.Fatalf("dirState %d: got %+v, want %+v", inode, got, want)
		}
		if got.isChildrenCached {
			t.Fatalf("dirState %d: children-cached flag crossed", inode)
		}
	}
	if len(src.dirPaths) != len(dst.dirPaths) {
		t.Fatalf("dirPaths: %d, want %d", len(dst.dirPaths), len(src.dirPaths))
	}
	if !slices.Equal(src.forgotten.Keys(), dst.forgotten.Keys()) {
		t.Fatalf("forgotten: %v, want %v", dst.forgotten.Keys(), src.forgotten.Keys())
	}
	for _, inode := range src.forgotten.Keys() {
		a, _ := src.forgotten.Peek(inode)
		b, _ := dst.forgotten.Peek(inode)
		if a != b || dst.forgottenInodes[b] != inode {
			t.Fatalf("forgotten %d: %q, want %q", inode, b, a)
		}
	}
}

func requireSameFileHandles(t *testing.T, src, dst *WFS) {
	t.Helper()
	if len(src.fhMap.inode2fh) != len(dst.fhMap.inode2fh) || !reflect.DeepEqual(src.fhMap.fh2inode, dst.fhMap.fh2inode) {
		t.Fatalf("handle maps differ: %v / %v", dst.fhMap.fh2inode, src.fhMap.fh2inode)
	}
	for inode, want := range src.fhMap.inode2fh {
		got := dst.fhMap.inode2fh[inode]
		if got == nil {
			t.Fatalf("handle of inode %d missing", inode)
		}
		if got.fh != want.fh || got.counter != want.counter || !reflect.DeepEqual(got.fhs, want.fhs) {
			t.Fatalf("inode %d ids: got %d/%d/%v want %d/%d/%v", inode, got.fh, got.counter, got.fhs, want.fh, want.counter, want.fhs)
		}
		if !proto.Equal(got.entry.Entry, want.entry.Entry) || !proto.Equal(got.baseEntry.Load(), want.baseEntry.Load()) {
			t.Fatalf("inode %d: entry or base differs", inode)
		}
		if got.entryVersionTsNs.Load() != want.entryVersionTsNs.Load() || got.entryVersionSignature.Load() != want.entryVersionSignature.Load() ||
			got.renamedTsNs.Load() != want.renamedTsNs.Load() {
			t.Fatalf("inode %d: entry version or the stamp of its rename differs", inode)
		}
		if got.lastKnownPath() != want.lastKnownPath() || got.contentType != want.contentType ||
			got.isDeleted != want.isDeleted || got.deleteEpoch != want.deleteEpoch || got.isRenamed.Load() != want.isRenamed.Load() ||
			got.nameTaken != want.nameTaken || !bytes.Equal(got.linkRefresh, want.linkRefresh) || got.linkedAt != want.linkedAt ||
			got.dirtyMetadata.Load() != want.dirtyMetadata.Load() || got.dirtyContent != want.dirtyContent ||
			got.pendingAppend != want.pendingAppend || got.pendingAppendOffset != want.pendingAppendOffset ||
			got.nonAppendWrite != want.nonAppendWrite || got.stream != want.stream {
			t.Fatalf("inode %d: flags differ:\n got %+v\nwant %+v", inode, got, want)
		}
		if opened := time.Unix(0, got.openedToWrite.Load()); time.Since(opened) > time.Minute {
			t.Fatalf("inode %d: counts as opened at %v, want the time of the import", inode, opened)
		}
		gm, wm := got.sinceBase.Load(), want.sinceBase.Load()
		if (gm == nil) != (wm == nil) || gm != nil && (gm.truncatedTo != wm.truncatedTo || gm.rewrote != wm.rewrote || gm.base != got.baseEntry.Load()) {
			t.Fatalf("inode %d: base mark %+v, want %+v", inode, gm, wm)
		}
		if (got.writebackContentError == nil) || got.writebackContentError.Load() != want.writebackContentError.Load() {
			t.Fatalf("inode %d: writeback refusal flag differs", inode)
		}
		// Chunks with a manifest are resolved lazily, never at import.
		hasManifest := false
		for _, c := range want.entry.Entry.Chunks {
			hasManifest = hasManifest || c.IsChunkManifest
		}
		if got.chunkViewStale.Load() != hasManifest {
			t.Fatalf("inode %d: chunkViewStale %v, manifest %v", inode, got.chunkViewStale.Load(), hasManifest)
		}
		if after := filer.LatestModifiedTsNs(want.entry.Entry.Chunks); got.writeAfterTsNs.Load() != after {
			t.Fatalf("inode %d: writes order after %d, want %d", inode, got.writeAfterTsNs.Load(), after)
		}
	}
}

func TestHandoverRoundTrip(t *testing.T) {
	src, dst := newHandoverWFS(t), newHandoverWFS(t)
	for _, wfs := range []*WFS{src, dst} {
		wfs.lockClient = cluster.NewLockClient(wfs.option.GrpcDialOption, wfs.option.FilerAddresses[0])
	}
	fx := populateForHandover(t, src)
	data := exportToBytes(t, src)

	dst.signature, dst.posixSid = 1, 1
	if err := dst.ImportHandoverState(bytes.NewReader(data)); err != nil {
		t.Fatalf("import: %v", err)
	}

	requireSameInodeTables(t, src.inodeToPath, dst.inodeToPath)
	if dst.inodeToPath.dirStateOf("/a") == nil || dst.inodeToPath.GetSubdirCount("/a") != 3 {
		t.Fatal("directory state of /a not restored")
	}
	if paths := dst.inodeToPath.GetAllPaths(fx.file); !slices.Equal(sortedPaths(paths), []string{"/a/f1", "/a/f1.link"}) {
		t.Fatalf("hard link paths: %v", paths)
	}
	if _, status := dst.inodeToPath.GetPath(fx.removed); status == fuse.OK {
		t.Fatal("the removed inode got a path")
	}
	requireSameFileHandles(t, src, dst)

	// Directory handle: the window the kernel is inside.
	srcDh, dstDh := src.dhMap.dir2inode[fx.dirHandle], dst.dhMap.dir2inode[fx.dirHandle]
	if dstDh == nil || dstDh.entryStreamOffset != 12 || dstDh.lastListedName != "x2" || dstDh.snapshotTsNs != 4444 || !dstDh.isFinished || len(dstDh.entryStream) != 3 {
		t.Fatalf("directory handle: %+v", dstDh)
	}
	if inode := dstDh.inode.Load(); inode == 0 || inode != srcDh.inode.Load() {
		t.Fatalf("directory handle of inode %d, want %d", inode, srcDh.inode.Load())
	}
	for i, e := range srcDh.entryStream {
		g := dstDh.entryStream[i]
		if g.FullPath != e.FullPath || g.Inode != e.Inode || g.FileSize != e.FileSize || g.Mode != e.Mode || !g.Mtime.Equal(e.Mtime) {
			t.Fatalf("stream entry %d: %+v, want %+v", i, g, e)
		}
	}

	// Locks.
	il := dst.posixLocks.inodes[fx.file]
	if il == nil || len(il.locks) != 2 || len(il.waiters) != 0 {
		t.Fatalf("lock table: %+v", il)
	}
	if !reflect.DeepEqual(il.locks, src.posixLocks.inodes[fx.file].locks) {
		t.Fatalf("locks %v, want %v", il.locks, src.posixLocks.inodes[fx.file].locks)
	}
	if st := dst.posixLocks.SetLk(fx.file, lockRange{Start: 10, End: 20, Typ: f_WRLCK, Owner: 99}); st != fuse.EAGAIN {
		t.Fatalf("a conflicting lock got %v, want EAGAIN", st)
	}
	if !reflect.DeepEqual(dst.fhLocks.m, src.fhLocks.m) || !reflect.DeepEqual(dst.posixKeys.m, src.posixKeys.m) {
		t.Fatalf("lock owners: %v %v", dst.fhLocks.m, dst.posixKeys.m)
	}
	if !reflect.DeepEqual(dst.posixOwn.Snapshot(), src.posixOwn.Snapshot()) {
		t.Fatalf("routed lock mirror: %v", dst.posixOwn.Snapshot())
	}

	if _, ok := dst.posixUnsettled.Load(keyOfHolder{lockHolder{inode: fx.file, owner: 9}, "s3.fuse.lock:/unanswered"}); !ok || dst.posixRound.Load() != 5555+int64(handoverRoundMargin) {
		t.Fatalf("the unlock to try again: %v, round %d", ok, dst.posixRound.Load())
	}

	// Identities.
	if dst.signature != 4242 || dst.posixSid != 777 || dst.ownChangeTsNs.Load() != 6666 {
		t.Fatalf("signature %d, session %d, last change %d", dst.signature, dst.posixSid, dst.ownChangeTsNs.Load())
	}
	if dst.handoverMetaTsNs != 98765 {
		t.Fatalf("subscription position %d, want 98765", dst.handoverMetaTsNs)
	}

	// Overlays.
	if at := dst.atimeMap[fx.file]; !at.Equal(time.Unix(1700000000, 123)) {
		t.Fatalf("atime %v", at)
	}
	if mt := dst.dirMtimeMap[fx.dir]; !mt.Equal(time.Unix(1700000001, 456)) {
		t.Fatalf("dir mtime %v", mt)
	}
	if rd := dst.removedDirEntry(fx.removed); rd == nil || rd.Name != "rd" {
		t.Fatalf("removed dir entry %v", rd)
	}
	state, ok := dst.writebackContentErrors.Load(fx.unlinked)
	if !ok || !state.(*atomic.Bool).Load() {
		t.Fatal("writeback refusal flag lost")
	}

	// Restored handles behave like live ones.
	fh := dst.GetHandle(fx.openB)
	if fh == nil || fh.inode != fx.file {
		t.Fatalf("GetHandle after import: %v", fh)
	}
	if !dst.fhMap.isAppendHandle(fx.openB) || dst.fhMap.isAppendHandle(fx.openA) {
		t.Fatal("append mode of the opens lost")
	}
	if _, err := fh.dirtyPages.AddPage(0, []byte("hello"), true, time.Now().UnixNano()); err != nil {
		t.Fatalf("write: %v", err)
	}
	if !fh.dirtyPages.HasPendingUploads() {
		t.Fatal("a write on a restored handle is not buffered")
	}
	fh.dirtyPages.Destroy()
	dst.ReleaseHandle(fx.openA)
	dst.ReleaseHandle(fx.openB)
	if _, found := dst.fhMap.FindFileHandle(fx.file); found {
		t.Fatal("handle survived its last release")
	}
}

// An export is repeatable: what was imported exports to the same state.
func TestHandoverReexport(t *testing.T) {
	src := newHandoverWFS(t)
	populateForHandover(t, src)
	dst := newHandoverWFS(t)
	if err := dst.ImportHandoverState(bytes.NewReader(exportToBytes(t, src))); err != nil {
		t.Fatal(err)
	}
	// The unlinked handle was dirty and stays so; the open handle's pending
	// state is empty, so the second export must succeed too.
	third := newHandoverWFS(t)
	if err := third.ImportHandoverState(bytes.NewReader(exportToBytes(t, dst))); err != nil {
		t.Fatal(err)
	}
	requireSameInodeTables(t, src.inodeToPath, third.inodeToPath)
	requireSameFileHandles(t, src, third)
	// dst never started its subscription: it passes on the position it got.
	if third.handoverMetaTsNs != 98765 {
		t.Fatalf("subscription position after a second handover %d, want 98765", third.handoverMetaTsNs)
	}
}

func TestHandoverExportRefusals(t *testing.T) {
	now := time.Now().Unix()
	open := func(wfs *WFS, path util.FullPath) *FileHandle {
		inode := wfs.inodeToPath.Lookup(path, now, false, false, 0, true)
		fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, testEntry(path.Name(), inode), 1, 1, false)
		fh.RememberPath(path)
		return fh
	}
	cases := []struct {
		name string
		arm  func(t *testing.T, wfs *WFS) (undo func())
		want string
	}{
		{"dirty pages", func(t *testing.T, wfs *WFS) func() {
			fh := open(wfs, "/dirty")
			if _, err := fh.dirtyPages.AddPage(0, []byte("data"), true, time.Now().UnixNano()); err != nil {
				t.Fatal(err)
			}
			return func() { fh.dirtyPages.Destroy() }
		}, "dirty pages or uploads"},
		{"dirty metadata", func(t *testing.T, wfs *WFS) func() {
			open(wfs, "/meta").dirtyMetadata.Store(true)
			return func() {}
		}, "unflushed changes"},
		{"unpublished create", func(t *testing.T, wfs *WFS) func() {
			fh := open(wfs, "/created")
			fh.dirtyMetadata.Store(true)
			fh.baseEntry.Store(nil)
			return func() {}
		}, "unpublished create"},
		{"empty SSE-S3 create", func(t *testing.T, wfs *WFS) func() {
			fh := open(wfs, "/empty")
			fh.sseCreate = &sseEmptyCreate{path: "/empty", entry: fh.baseEntry.Load()}
			return func() { fh.sseCreate = nil }
		}, "SSE-S3 create awaiting first publication or close"},
		{"deferred close flush", func(t *testing.T, wfs *WFS) func() {
			open(wfs, "/closed").asyncFlushPending.Store(true)
			return func() {}
		}, "close flush still deferred"},
		{"operation in flight", func(t *testing.T, wfs *WFS) func() {
			fh := open(wfs, "/busy")
			lock := wfs.fhLockTable.AcquireLock("test", fh.fh, util.ExclusiveLock)
			return func() { wfs.fhLockTable.ReleaseLock(fh.fh, lock) }
		}, "an operation on it is in flight"},
		{"failed flush left state", func(t *testing.T, wfs *WFS) func() {
			open(wfs, "/failed").noteFailedFlush(&chunkFold{}, []*filer_pb.FileChunk{{FileId: "9,1"}}, nil)
			return func() {}
		}, "failed flush left state"},
		{"blocked lock waiter", func(t *testing.T, wfs *WFS) func() {
			inode := wfs.inodeToPath.Lookup("/locked", now, false, false, 0, true)
			wfs.posixLocks.SetLk(inode, lockRange{Start: 0, End: 9, Typ: f_WRLCK, Owner: 1})
			cancel := make(chan struct{})
			done := make(chan struct{})
			go func() {
				defer close(done)
				wfs.posixLocks.SetLkw(inode, lockRange{Start: 0, End: 9, Typ: f_WRLCK, Owner: 2}, cancel)
			}()
			deadline := time.Now().Add(5 * time.Second)
			for {
				il := wfs.posixLocks.getInodeLocks(inode)
				il.mu.Lock()
				waiting := len(il.waiters)
				il.mu.Unlock()
				if waiting > 0 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("waiter never blocked")
				}
				time.Sleep(time.Millisecond)
			}
			return func() { close(cancel); <-done }
		}, "lock waiters still blocked"},
		{"routed lock waiter", func(t *testing.T, wfs *WFS) func() {
			wfs.routedLockWaiters.Add(1)
			return func() { wfs.routedLockWaiters.Add(-1) }
		}, "routed lock requests still waiting"},
		{"background close flush", func(t *testing.T, wfs *WFS) func() {
			wfs.pendingAsyncFlush[5] = make(chan struct{})
			return func() { delete(wfs.pendingAsyncFlush, 5) }
		}, "still flush in the background"},
		{"background create", func(t *testing.T, wfs *WFS) func() {
			wfs.asyncCreates.Add(1)
			return func() { wfs.asyncCreates.Add(-1) }
		}, "still being sent"},
		{"directory times", func(t *testing.T, wfs *WFS) func() {
			wfs.dirTimes = newDirTimes(func(uint64, util.FullPath, time.Time) {}, time.Hour)
			wfs.dirTimes.touch(5, "/dir", time.Now())
			return func() { wfs.dirTimes.saveNow(context.Background()) }
		}, "directory times"},
		{"filer token", func(t *testing.T, wfs *WFS) func() {
			wfs.chunkProofs = newChunkProofs(chunkProofLimit)
			return func() { wfs.chunkProofs = nil }
		}, "filer token"},
		{"directory read in flight", func(t *testing.T, wfs *WFS) func() {
			_, dh := wfs.AcquireDirectoryHandle()
			dh.Lock()
			return dh.Unlock
		}, "a read is in flight"},
		{"metadata subscription running", func(t *testing.T, wfs *WFS) func() {
			wfs.metaFollowers.Add(1)
			return func() { wfs.metaFollowers.Add(-1) }
		}, "metadata subscription is still running"},
		{"directory rename holding events", func(t *testing.T, wfs *WFS) func() {
			return wfs.metaCache.HoldEventsOfRename("/renamed")
		}, "directory rename holds metadata events"},
		{"metadata event not yet applied", func(t *testing.T, wfs *WFS) func() {
			wait := handoverEventSettleWait
			handoverEventSettleWait = 20 * time.Millisecond
			t.Cleanup(func() { handoverEventSettleWait = wait })
			return holdEntryInvalidations(t, wfs, updateEventFor("file", 1, 1000))
		}, "still being applied"},
		{"nfs export record being written", func(t *testing.T, wfs *WFS) func() {
			wait := handoverEventSettleWait
			handoverEventSettleWait = 20 * time.Millisecond
			t.Cleanup(func() { handoverEventSettleWait = wait })
			kv := &fakeKv{values: map[string][]byte{}}
			entered, let := make(chan struct{}), make(chan struct{})
			wfs.exportedHandles = newExportedHandles(1, func(key, value []byte) error {
				close(entered)
				<-let
				return kv.put(key, value)
			}, kv.get, kv.lock)
			wfs.exportedHandles.AcquireHandle(5, "/a")
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("the record write never reached the filer")
			}
			return func() { close(let) }
		}, "still being written to the filer"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wfs := newHandoverWFS(t)
			defer tc.arm(t, wfs)()
			var buf bytes.Buffer
			err := wfs.ExportHandoverState(&buf)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("export error %v, want one naming %q", err, tc.want)
			}
			if buf.Len() != 0 {
				t.Fatalf("a refused export wrote %d bytes", buf.Len())
			}
		})
	}
}

// A refused export leaves the mount serving, and its nfs export writer with it.
func TestHandoverRefusedExportResumesNfsExportWriter(t *testing.T) {
	kv := &fakeKv{values: map[string][]byte{}}
	wfs := newHandoverWFS(t)
	wfs.exportedHandles = newExportedHandlesForTest(kv, 1, time.Minute)
	wfs.asyncCreates.Add(1)
	if err := wfs.ExportHandoverState(io.Discard); err == nil {
		t.Fatal("export went through with a create still being sent")
	}
	wfs.asyncCreates.Add(-1)
	wfs.exportedHandles.AcquireHandle(5, "/after")
	kv.waitFor(t, 5, "/after")
}

// holdEntryInvalidations applies events as the metadata subscription does and
// returns with the invalidation worker held at the first of them, as a busy
// handle lock or a slow kernel notification holds it. release lets it go on;
// the test's cleanup calls it too, before the meta cache is shut down.
func holdEntryInvalidations(t *testing.T, wfs *WFS, events ...*filer_pb.SubscribeMetadataResponse) (release func()) {
	t.Helper()
	reached, gate := make(chan struct{}), make(chan struct{})
	var once, releaseOnce sync.Once
	release = func() { releaseOnce.Do(func() { close(gate) }) }
	t.Cleanup(release)
	wfs.SetEntryChangeListener(func(meta_cache.EntryInvalidation) {
		once.Do(func() { close(reached) })
		<-gate
	})
	for _, event := range events {
		if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), event, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
			t.Fatalf("apply event: %v", err)
		}
		// The subscription moves its position on once the event is applied.
		wfs.metaCache.NoteSubscribedTsNs(event.TsNs)
	}
	select {
	case <-reached:
	case <-time.After(10 * time.Second):
		t.Fatal("the invalidation worker never got the event")
	}
	return release
}

// The subscription's position moves on when an event is in the meta cache,
// while what the event does to an open handle or to the inode table is still
// queued. An export in between would hand the successor the position without
// the change, and it would never see the event again.
func TestHandoverExportWaitsForEventsToReachTheState(t *testing.T) {
	src := newHandoverWFS(t)
	now := time.Now().Unix()
	opened := src.inodeToPath.Lookup("/dir/file", now, false, false, 0, true)
	fh, _, _, _ := src.fhMap.AcquireFileHandle(src, opened, &filer_pb.Entry{
		Name:       "file",
		Attributes: &filer_pb.FuseAttributes{FileSize: 88},
	}, 0, 0)
	fh.RememberPath("/dir/file")
	moved := src.inodeToPath.Lookup("/dir/old", now, false, false, 0, true)

	// Another mount writes the open file and renames the other one.
	rename := &filer_pb.SubscribeMetadataResponse{
		Directory: "/dir",
		TsNs:      6000,
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "old"},
			NewEntry:      &filer_pb.Entry{Name: "new", Attributes: &filer_pb.FuseAttributes{FileSize: 1}},
			NewParentPath: "/dir",
		},
	}
	release := holdEntryInvalidations(t, src, updateEventFor("file", 4096, 5000), rename)

	// The events are let through only once the export waits for them, so the
	// test cannot pass by an export that starts after they have landed.
	waiting := make(chan struct{})
	var waitingOnce sync.Once
	settleStarted := handoverEventSettleStarted
	handoverEventSettleStarted = func() { waitingOnce.Do(func() { close(waiting) }) }
	t.Cleanup(func() { handoverEventSettleStarted = settleStarted })

	exported := make(chan []byte, 1)
	go func() {
		var buf bytes.Buffer
		if err := src.ExportHandoverState(&buf); err != nil {
			t.Errorf("export: %v", err)
		}
		exported <- buf.Bytes()
	}()
	select {
	case <-waiting:
	case <-exported:
		t.Fatal("exported while events were still on their way to the open file and the inode table")
	case <-time.After(10 * time.Second):
		t.Fatal("the export never started waiting for the events")
	}
	select {
	case <-exported:
		t.Fatal("exported while events were still on their way to the open file and the inode table")
	case <-time.After(100 * time.Millisecond):
	}
	release()
	data := <-exported

	dst := newHandoverWFS(t)
	if err := dst.ImportHandoverState(bytes.NewReader(data)); err != nil {
		t.Fatalf("import: %v", err)
	}
	if dst.handoverMetaTsNs != 6000 {
		t.Fatalf("subscription position %d, want that of the last event, 6000", dst.handoverMetaTsNs)
	}
	got := dst.fhMap.inode2fh[opened]
	if got == nil || got.GetEntry().GetEntry().Attributes.FileSize != 4096 {
		t.Fatalf("the open file crossed without the event at or below the position: %+v", got)
	}
	if path, status := dst.inodeToPath.GetPath(moved); status != fuse.OK || path != "/dir/new" {
		t.Fatalf("the renamed inode crossed at %q (%v), want /dir/new", path, status)
	}
}

// The unlinked file's handle is dirty for good; it must not block the export.
func TestHandoverExportCarriesUnlinkedDirtyHandle(t *testing.T) {
	wfs := newHandoverWFS(t)
	inode := wfs.inodeToPath.Lookup("/u", time.Now().Unix(), false, false, 0, true)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, testEntry("u", inode), 1, 1, false)
	fh.isDeleted = true
	fh.dirtyMetadata.Store(true)
	exportToBytes(t, wfs)
}

func TestHandoverImportRefusals(t *testing.T) {
	src := newHandoverWFS(t)
	populateForHandover(t, src)
	good := exportToBytes(t, src)

	t.Run("truncated", func(t *testing.T) {
		for _, cut := range []int{0, 5, 11, 40, len(good) / 2, len(good) - 1} {
			dst := newHandoverWFS(t)
			if err := dst.ImportHandoverState(bytes.NewReader(good[:cut])); err == nil {
				t.Fatalf("a stream cut at %d of %d bytes was accepted", cut, len(good))
			}
			if dst.inodeToPath.HasPath("/a") || len(dst.fhMap.inode2fh) != 0 {
				t.Fatalf("a refused import changed the WFS (cut %d)", cut)
			}
		}
	})
	t.Run("corrupt", func(t *testing.T) {
		bad := bytes.Clone(good)
		bad[len(bad)/2] ^= 0xff
		dst := newHandoverWFS(t)
		if err := dst.ImportHandoverState(bytes.NewReader(bad)); err == nil {
			t.Fatal("a corrupt stream was accepted")
		}
		if dst.inodeToPath.HasPath("/a") {
			t.Fatal("a refused import changed the WFS")
		}
	})
	t.Run("version", func(t *testing.T) {
		bad := bytes.Clone(good)
		binary.BigEndian.PutUint32(bad[len(handoverMagic):], handoverFormatVersion+1)
		if err := newHandoverWFS(t).ImportHandoverState(bytes.NewReader(bad)); err == nil || !strings.Contains(err.Error(), "version") {
			t.Fatalf("got %v", err)
		}
	})
	t.Run("mount root", func(t *testing.T) {
		dst := newHandoverWFS(t)
		dst.option.FilerMountRootPath = "/other"
		if err := dst.ImportHandoverState(bytes.NewReader(good)); err == nil || !strings.Contains(err.Error(), "mount root") {
			t.Fatalf("got %v", err)
		}
	})
	t.Run("cache mode", func(t *testing.T) {
		dst := newHandoverWFS(t)
		dst.option.WritebackCache = false
		if err := dst.ImportHandoverState(bytes.NewReader(good)); err == nil || !strings.Contains(err.Error(), "writebackCache") {
			t.Fatalf("got %v", err)
		}
	})
	// A lock held in the exporter's own table would exclude no one in a mount
	// that asks the filer, and the other way round.
	t.Run("lock mode", func(t *testing.T) {
		mount := func(routed bool) *WFS {
			wfs := newHandoverWFS(t)
			wfs.option.WritebackCache = false
			if routed {
				wfs.lockClient = cluster.NewLockClient(wfs.option.GrpcDialOption, wfs.option.FilerAddresses[0])
			}
			return wfs
		}
		for _, routed := range []bool{false, true} {
			src := mount(routed)
			src.posixLocks.SetLk(7, lockRange{Start: 0, End: 9, Typ: f_WRLCK, Owner: 1})
			src.posixOwn.Track("key", posixlock.Range{Start: 0, End: 9, Type: 1, Sid: src.posixSid, Owner: 1})
			state := exportToBytes(t, src)

			other := mount(!routed)
			err := other.ImportHandoverState(bytes.NewReader(state))
			if err == nil || !strings.Contains(err.Error(), "-dlm") {
				t.Fatalf("from routed=%v to routed=%v: got %v", routed, !routed, err)
			}
			if len(other.posixLocks.inodes) != 0 || len(other.posixOwn.Snapshot()) != 0 || other.inodeToPath.HasPath("/a") {
				t.Fatalf("from routed=%v: a refused import changed the WFS", routed)
			}
			if err := mount(routed).ImportHandoverState(bytes.NewReader(state)); err != nil {
				t.Fatalf("from routed=%v to the same mode: %v", routed, err)
			}
		}
	})
	t.Run("used WFS", func(t *testing.T) {
		dst := newHandoverWFS(t)
		dst.inodeToPath.Lookup("/already", time.Now().Unix(), false, false, 0, true)
		if err := dst.ImportHandoverState(bytes.NewReader(good)); err == nil || !strings.Contains(err.Error(), "fresh") {
			t.Fatalf("got %v", err)
		}
	})
}

// A successor finds the locks where it looks for them, and the filers go on
// having those that they know. Only -dlm has to be the same in both.
func TestHandoverOfLocks(t *testing.T) {
	const byPath, byLink = posixLockKeyPrefix + "/a/f", posixLockKeyPrefix + "hl:0a0b"
	mount := func(mode string) *WFS {
		wfs := newHandoverWFS(t)
		wfs.option.WritebackCache = false
		wfs.option.SharedFileLocks = mode == "-dlm.locks"
		if mode == "-dlm" {
			wfs.lockClient = cluster.NewLockClient(wfs.option.GrpcDialOption, wfs.option.FilerAddresses[0])
		}
		return wfs
	}
	modes := []string{"", "-dlm.locks", "-dlm"}
	for _, from := range modes {
		src := mount(from)
		src.posixSid = 777
		var inodes []uint64
		for name, linkId := range map[string][]byte{"f": nil, "linked": {10, 11}} {
			inode := src.inodeToPath.Lookup(util.FullPath("/a").Child(name), 1, false, false, 0, true)
			entry := testEntry(name, inode)
			entry.HardLinkId = linkId
			fh, _, _, _ := src.fhMap.AcquireFileHandle(src, inode, entry, 111, 5, false)
			fh.RememberPath(util.FullPath("/a").Child(name))
			inodes = append(inodes, inode)
			key, _ := src.posixLockKeyForInode(inode)
			if want := map[string]string{"f": byPath, "linked": byLink}[name]; key != want {
				t.Fatalf("the locks of %s go by %s, want %s", name, key, want)
			}
			if from == "" {
				src.posixLocks.SetLk(inode, lockRange{Start: 5, End: 9, Typ: f_WRLCK, Owner: 1, Pid: 3})
				src.posixLocks.SetLk(inode, lockRange{End: ^uint64(0), Typ: f_RDLCK, Owner: 2, Pid: 4, IsFlock: true})
				continue
			}
			src.importRoutedLock(inode, key, posixlock.Range{Start: 5, End: 9, Type: posixlock.Write, Sid: 777, Owner: 1, Pid: 3})
			src.importRoutedLock(inode, key, posixlock.Range{End: ^uint64(0), Type: posixlock.Read, Sid: 777, Owner: 2, Pid: 4, IsFlock: true})
		}
		// Of a file that this mount renamed onto a name that another one has locked.
		src.posixOwn.Track("s3.fuse.lock:/a/old", posixlock.Range{End: 9, Type: posixlock.Write, Sid: 777, Owner: 8})
		state := exportToBytes(t, src)
		// A mount of an earlier release would keep them in the table of its own locks.
		if sets, _ := src.captureLocalLocks(); from == "-dlm" && len(sets) != 0 {
			t.Errorf("the locks at the filers are handed over as local ones: %v", sets)
		}

		for _, to := range modes {
			t.Run(fmt.Sprintf("from %q to %q", from, to), func(t *testing.T) {
				dst := mount(to)
				err := dst.ImportHandoverState(bytes.NewReader(state))
				if (from == "-dlm") != (to == "-dlm") {
					if err == nil || !strings.Contains(err.Error(), "-dlm") {
						t.Fatalf("got %v", err)
					}
					if len(dst.posixLocks.inodes) != 0 || len(dst.posixOwn.Snapshot()) != 0 || dst.inodeToPath.HasPath("/a/f") {
						t.Fatal("a refused import changed the WFS")
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				local, routed := 0, dst.posixOwn.Snapshot()
				for _, inode := range inodes {
					if il := dst.posixLocks.getInodeLocks(inode); il != nil {
						local += len(il.locks)
					}
					if !dst.hasPosixOwner(inode, 1) || dst.hasPosixOwner(inode, 2) {
						t.Errorf("a close of the file %d does not know what it gives up", inode)
					}
				}
				if to == "" {
					if local != 4 || len(routed) != 0 {
						t.Fatalf("%d local locks and %v, want 4 and none", local, routed)
					}
					return
				}
				if local != 0 || len(routed) != 2 {
					t.Fatalf("%d local locks and %v, want none and those on 2 files", local, routed)
				}
				for _, key := range []string{byPath, byLink} {
					want := []posixlock.Range{{Start: 5, End: 9, Type: posixlock.Write, Sid: 777, Owner: 1, Pid: 3}, {End: ^uint64(0), Type: posixlock.Read, Sid: 777, Owner: 2, Pid: 4, IsFlock: true}}
					got := routed[key]
					slices.SortFunc(got, func(a, b posixlock.Range) int { return cmp.Compare(a.Owner, b.Owner) })
					if !slices.Equal(got, want) {
						t.Errorf("%s: %v, want %v", key, got, want)
					}
				}
			})
		}
	}
}

// A newer build may add fields and frame bodies; this one skips them.
func TestHandoverImportSkipsUnknownFields(t *testing.T) {
	var buf bytes.Buffer
	buf.WriteString(handoverMagic)
	binary.Write(&buf, binary.BigEndian, handoverFormatVersion)
	e := &handoverEncoder{w: &buf, crc: crc32.NewIEEE()}
	unknownField := protowire.AppendString(protowire.AppendTag(nil, 999, protowire.BytesType), "from the future")

	identity := &hpb.HandoverFrame{Body: &hpb.HandoverFrame_Identity{Identity: &hpb.Identity{MountRoot: "/", Writeback: true, Signature: 9}}}
	identity.ProtoReflect().SetUnknown(unknownField)
	root := &hpb.Inode{Inode: 1, Nlookup: 1, Path: "/", IsDir: true}
	rootFrame := &hpb.HandoverFrame{Body: &hpb.HandoverFrame_Inode{Inode: root}}
	root.ProtoReflect().SetUnknown(unknownField)
	futureBody := &hpb.HandoverFrame{} // a body this build has no field for
	futureBody.ProtoReflect().SetUnknown(protowire.AppendString(protowire.AppendTag(nil, 77, protowire.BytesType), "new section"))
	for _, f := range []*hpb.HandoverFrame{identity, futureBody, rootFrame} {
		if err := e.write(f); err != nil {
			t.Fatal(err)
		}
	}
	end := &hpb.HandoverFrame{Body: &hpb.HandoverFrame_End{End: &hpb.End{Crc32: e.crc.Sum32(), Frames: e.frames}}}
	if err := e.write(end); err != nil {
		t.Fatal(err)
	}

	dst := newHandoverWFS(t)
	if err := dst.ImportHandoverState(&buf); err != nil {
		t.Fatalf("import: %v", err)
	}
	if dst.signature != 9 {
		t.Fatalf("signature %d", dst.signature)
	}
}

// The kernel resolves a path by a name another client took away until the
// process before has told it. So the notes of these names cross, however long
// the handover takes, and hold for a second from then. A thread told to look the path
// up again is not told twice: its call would fail.
func TestHandoverCarriesTheLostNames(t *testing.T) {
	src, dst := newHandoverWFS(t), newHandoverWFS(t)
	fx := populateForHandover(t, src)
	it := src.inodeToPath
	dir := it.Lookup("/b", time.Now().Unix(), true, false, 0, true)
	it.LoseName(fx.file, dir)
	if !it.OpenedByLostName(fx.file, 7) || !it.CreatedByLostName(dir, "x", 0) {
		t.Fatal("the names are not lost before the handover")
	}
	ageLostNames(it)
	if err := dst.ImportHandoverState(bytes.NewReader(exportToBytes(t, src))); err != nil {
		t.Fatalf("import: %v", err)
	}

	it = dst.inodeToPath
	for _, c := range []struct {
		what      string
		got, want bool
	}{
		{"open by a thread that was told", it.OpenedByLostName(fx.file, 7), false},
		{"open by another thread", it.OpenedByLostName(fx.file, 8), true},
		{"its second open", it.OpenedByLostName(fx.file, 8), false},
		{"open of a file that kept its name", it.OpenedByLostName(fx.unlinked, 8), false},
		{"create of a name that was told of", it.CreatedByLostName(dir, "x", 0), false},
		{"create of another name", it.CreatedByLostName(dir, "y", 0), true},
	} {
		if c.got != c.want {
			t.Errorf("%s: sent back to look up again: %v, want %v", c.what, c.got, c.want)
		}
	}
	ageLostNames(it)
	if it.OpenedByLostName(fx.file, 9) {
		t.Error("the note does not end")
	}
}

// ageLostNames has the notes be from a while ago.
func ageLostNames(i *InodeToPath) {
	i.Lock()
	defer i.Unlock()
	for inode, lost := range i.lostNames {
		i.lostNames[inode] = lostName{lost.at.Add(-2 * lostNameWait), lost.refused}
	}
	i.lostNamesSwept = time.Time{}
}

// A note that was over before the handover does not cross. One from after its
// begin stays, also when more names are lost later on, and counts again from
// its end.
func TestLostNamesWaitForAHandover(t *testing.T) {
	it := newHandoverWFS(t).inodeToPath
	now := time.Now().Unix()
	before, during, later := it.Lookup("/x", now, false, false, 0, true), it.Lookup("/y", now, false, false, 0, true), it.Lookup("/z", now, false, false, 0, true)
	it.LoseName(before)
	ageLostNames(it)
	it.KeepLostNames(true)
	it.LoseName(during)
	ageLostNames(it)
	it.LoseName(later)
	if _, found := it.lostNames[before]; found || len(it.lostNames) != 2 {
		t.Fatalf("notes %v, want those of %d and %d", it.lostNames, during, later)
	}
	it.KeepLostNames(false)
	if !it.OpenedByLostName(during, 7) {
		t.Error("an open that waited during the handover is not told")
	}
	ageLostNames(it)
	it.LoseName(later)
	if _, found := it.lostNames[during]; found {
		t.Error("the note does not end after the handover")
	}
}

// Every field of the structures a handover touches has a place in the
// classification written next to its type. Adding a field fails here until it
// is classified in the code comment and in handover_*.go.
func TestHandoverClassifiesEveryHandleField(t *testing.T) {
	classified := map[string]map[string]string{
		"FileHandle": {
			"fh": "crosses", "counter": "crosses", "fhs": "crosses", "holds": "dropped", "appendLost": "crosses", "joining": "dropped", "entry": "crosses", "entryLock": "rebuilt",
			"entryChunkGroup": "rebuilt", "former": "dropped", "formerEnd": "dropped", "kernelSize": "dropped", "kernelSizeSince": "dropped", "kernelSizeReply": "dropped", "kernelInodeOld": "rebuilt", "inode": "crosses", "wfs": "rebuilt", "pendingAppend": "crosses",
			"pendingAppendOffset": "crosses", "writebackContentError": "rebuilt", "dirtyMetadata": "crosses",
			"sseStage": "empty", "sseWriteErr": "empty", "sseCreate": "empty",
			"dirtyContent": "crosses", "dirtyPages": "empty", "reader": "rebuilt", "contentType": "crosses",
			"asyncFlushPending": "empty", "asyncFlushUid": "empty", "asyncFlushGid": "empty", "savedPath": "crosses",
			"isDeleted": "crosses", "deleteEpoch": "crosses", "isRenamed": "crosses",
			"nameTaken": "crosses", "truncatedBy": "dropped", "createFlags": "dropped", "createGid": "dropped", "createdIn": "dropped", "linkRefresh": "crosses", "linkedAt": "crosses", "followedRename": "dropped", "takenName": "dropped", "renamedTsNs": "crosses", "openedToWrite": "rebuilt", "pageWrites": "rebuilt", "givenUp": "rebuilt", "attrChanges": "rebuilt", "entryVersionTsNs": "crosses",
			"entryVersionSignature": "crosses", "baseEntry": "crosses", "sinceBase": "crosses",
			"chunkViewStale": "rebuilt", "dlmLock": "empty", "dlmAsk": "empty", "dlmUnread": "empty", "appendUnsettled": "empty", "appendKept": "dropped", "stream": "crosses", "openedToAppend": "dropped", "unusedChunks": "dropped", "nonAppendWrite": "crosses", "interruptedCopy": "dropped", "pendingAttrs": "empty", "remoteInstallMu": "rebuilt", "mirrorFile": "rebuilt", "dirSaved": "dropped", "writeAfterTsNs": "rebuilt", "takenOver": "rebuilt", "leftOutTsNs": "dropped", "growth": "dropped",
		},
		"InodeToPath": {
			"RWMutex": "rebuilt", "inodes": "rebuilt", "forgotten": "crosses", "forgottenInodes": "crosses", "elsewhere": "dropped", "removedNames": "dropped", "onDirectoryFound": "rebuilt", "dirMoves": "dropped", "dirMoved": "dropped",
			"cacheMetaTtlSec": "config", "inode2path": "crosses", "path2inode": "rebuilt", "dirStates": "crosses",
			"dirPaths": "rebuilt", "fileInodes": "crosses", "wasCachedDirs": "dropped", "wasCachedOrder": "dropped", "wasCachedGen": "dropped",
			"lostNames": "crosses", "lostNamesSwept": "dropped", "lostNamesKept": "dropped",
			"changedNames": "dropped", "changedNamesSwept": "dropped",
		},
		"InodeEntry": {"path": "crosses", "nlookup": "crosses", "extraPaths": "crosses"},
		"dirState": {
			"path": "crosses", "fileInode": "dropped", "fileInodeNs": "dropped", "moves": "dropped", "storedNs": "dropped", "numberNs": "dropped", "isChildrenCached": "dropped", "readDirDirect": "dropped", "cachedExpiresTime": "dropped",
			"lastAccess": "dropped", "lastRefresh": "dropped", "lastRebuildAttempt": "dropped",
			"lastSectionAttempts": "dropped", "subdirCount": "crosses", "sameAs": "dropped", "heldAs": "dropped",
			"namesTaken": "dropped",
		},
		"DirectoryHandle": {
			"inode": "crosses", "Mutex": "rebuilt", "isFinished": "crosses", "entryStream": "crosses", "entryStreamOffset": "crosses",
			"lastListedName": "crosses", "snapshotTsNs": "crosses", "left": "dropped",
		},
		"inodeLocks": {"mu": "rebuilt", "locks": "crosses", "waiters": "empty", "wakeRefs": "empty", "dead": "rebuilt"},
		"lockRange":  {"Start": "crosses", "End": "crosses", "Typ": "crosses", "Owner": "crosses", "Pid": "crosses", "IsFlock": "crosses"},
	}
	types := map[string]reflect.Type{
		"FileHandle": reflect.TypeOf(FileHandle{}), "InodeToPath": reflect.TypeOf(InodeToPath{}),
		"InodeEntry": reflect.TypeOf(InodeEntry{}), "dirState": reflect.TypeOf(dirState{}),
		"DirectoryHandle": reflect.TypeOf(DirectoryHandle{}), "inodeLocks": reflect.TypeOf(inodeLocks{}),
		"lockRange": reflect.TypeOf(lockRange{}),
	}
	for name, typ := range types {
		seen := map[string]bool{}
		for i := 0; i < typ.NumField(); i++ {
			f := typ.Field(i).Name
			seen[f] = true
			if _, ok := classified[name][f]; !ok {
				t.Errorf("%s.%s is not classified for a handover: decide whether it crosses, is rebuilt or must be empty, and say so next to the type", name, f)
			}
		}
		for f := range classified[name] {
			if !seen[f] {
				t.Errorf("%s.%s is classified but no longer exists", name, f)
			}
		}
	}
}

// A listing in progress, with the kernel's offset in the middle of a batch,
// continues after a handover with no entry skipped or repeated.
func TestHandoverContinuesListingInProgress(t *testing.T) {
	dir := util.FullPath("/big")
	var names []string
	for i := 0; i < 2600; i++ {
		names = append(names, fmt.Sprintf("f%05d", i))
	}
	src := newPagingWFS(t, dir, names, 0)
	prepare := func(wfs *WFS) { // what the handover test needs on top of the paging fixture
		wfs.dhMap = NewDirectoryHandleToInode()
		wfs.posixLocks = NewPosixLockTable()
		wfs.posixOwn = posixlock.NewManager()
		wfs.pendingAsyncFlush = make(map[uint64]chan struct{})
		wfs.atimeMap = make(map[uint64]time.Time)
		wfs.dirMtimeMap = make(map[uint64]time.Time)
	}
	prepare(src)
	dirInode, _ := src.inodeToPath.GetInode(dir)
	dhid, _ := src.AcquireDirectoryHandle()

	var got []string
	offset := uint64(0)
	readRounds := func(wfs *WFS, rounds, perRound int) {
		t.Helper()
		for r := 0; r < rounds; r++ {
			sink := &pagingSink{limit: perRound}
			status := wfs.doReadDirectory(context.Background(), &fuse.ReadIn{
				InHeader: fuse.InHeader{NodeId: dirInode}, Fh: uint64(dhid), Offset: offset,
			}, sink, false)
			if status != fuse.OK {
				t.Fatalf("readdir at %d: %v", offset, status)
			}
			for _, n := range sink.names {
				if n != "." && n != ".." {
					got = append(got, n)
				}
			}
			if sink.lastOff != 0 {
				offset = sink.lastOff
			}
		}
	}
	// 5 rounds of 130 entries: well inside the first batch of 1000.
	readRounds(src, 5, 130)
	if len(got) != 648 || offset == 0 {
		t.Fatalf("setup: read %d entries, offset %d", len(got), offset)
	}

	data := exportToBytes(t, src)
	dst := newPagingWFS(t, dir, names, 0)
	prepare(dst)
	dst.inodeToPath = NewInodeToPath("/", 0) // a fresh process holds no inodes
	if err := dst.ImportHandoverState(bytes.NewReader(data)); err != nil {
		t.Fatalf("import: %v", err)
	}
	// The new process has the listing cached by now, as a first listing
	// would have loaded it from the filer.
	dst.inodeToPath.MarkChildrenCached("/")
	dst.inodeToPath.MarkChildrenCached(dir)

	if dh := dst.dhMap.dir2inode[dhid]; dh == nil || len(dh.entryStream) == 0 || dh.entryStreamOffset <= directoryStreamBaseOffset {
		t.Fatalf("the handle's window did not cross: %+v", dh)
	}

	// The rest, across the end of the window and the next batches.
	for len(got) < len(names) {
		before := len(got)
		readRounds(dst, 1, 130)
		if len(got) == before {
			break
		}
	}
	if !slices.Equal(got, names) {
		for i := range got {
			if i >= len(names) || got[i] != names[i] {
				t.Fatalf("listing diverges at %d: got %q, want %q (got %d names, want %d)", i, got[i], names[len(names)-1], len(got), len(names))
			}
		}
		t.Fatalf("got %d names, want %d", len(got), len(names))
	}
}

// A mount that hands over before its subscription saw an event still passes a
// position on: where it started. Its successor would otherwise subscribe from
// its own start time and miss what happened in between.
func TestHandoverCarriesTheSubscriptionStart(t *testing.T) {
	src := newHandoverWFS(t)
	startFakeFiler(t, src, &positionFiler{})
	before := time.Now().UnixNano()
	startTime, _ := src.metadataFollowStart()
	started := startTime.UnixNano()
	if started < before {
		t.Fatalf("subscription start %d is before now %d", started, before)
	}
	if got := src.metaCache.SubscribedTsNs(); got != started {
		t.Fatalf("position %d before the first event, want the start %d", got, started)
	}

	dst := newHandoverWFS(t)
	if err := dst.ImportHandoverState(bytes.NewReader(exportToBytes(t, src))); err != nil {
		t.Fatal(err)
	}
	if !dst.handoverMetaIsStreamPosition {
		t.Fatal("the successor may leave out what comes after the predecessor's position")
	}
	if got, skipped := dst.metadataFollowStart(); got.UnixNano() != started || skipped {
		t.Fatalf("the successor subscribes from %d, want the predecessor's start %d", got.UnixNano(), started)
	}

	// An event moves the position on, and it never moves back.
	src.metaCache.NoteSubscribedTsNs(started + 1000)
	src.metaCache.NoteSubscribedTsNs(started + 10)
	if got := src.metaCache.SubscribedTsNs(); got != started+1000 {
		t.Fatalf("position %d, want %d", got, started+1000)
	}
}

// A position that an older build handed over is passed on as such, until this
// mount's own subscription starts.
func TestHandoverMarksOnlyItsOwnPosition(t *testing.T) {
	src := newHandoverWFS(t)
	src.handoverMetaTsNs = 98765 // from an older build, which does not mark it
	src.metaCache.NoteSubscribedTsNs(98765)
	for _, started := range []bool{false, true} {
		if started {
			src.metadataFollowStart()
		}
		dst := newHandoverWFS(t)
		if err := dst.ImportHandoverState(bytes.NewReader(exportToBytes(t, src))); err != nil {
			t.Fatal(err)
		}
		if dst.handoverMetaIsStreamPosition != started {
			t.Errorf("subscription started %v: position marked %v", started, dst.handoverMetaIsStreamPosition)
		}
	}
}

// The import leaves a caller's buffered reader right behind the state, so the
// rest of a conversation on the same connection is not swallowed.
func TestHandoverImportStopsAtTheEndFrame(t *testing.T) {
	src := newHandoverWFS(t)
	populateForHandover(t, src)
	const next = "the next message"
	stream := append(exportToBytes(t, src), next...)

	// Smaller than the import's own buffer: bufio would wrap it, not reuse it.
	br := bufio.NewReaderSize(bytes.NewReader(stream), 4096)
	dst := newHandoverWFS(t)
	if err := dst.ImportHandoverState(br); err != nil {
		t.Fatal(err)
	}
	rest, err := io.ReadAll(br)
	if err != nil {
		t.Fatal(err)
	}
	if string(rest) != next {
		t.Fatalf("after the state the reader holds %q, want %q", rest, next)
	}
}

// Each open of a file has its own fh id over one shared handle, whose own id is
// that of the first open and stays so after that open is closed: it keys the
// handle's lock. A handle crosses with whichever of its opens are left.
func TestHandoverCarriesPartlyClosedHandle(t *testing.T) {
	for _, closeFirst := range []bool{true, false} {
		name := "second open closed"
		if closeFirst {
			name = "first open closed"
		}
		t.Run(name, func(t *testing.T) {
			src := newHandoverWFS(t)
			inode := src.inodeToPath.Lookup("/f", time.Now().Unix(), false, false, 0, true)
			fh, first, _, _ := src.fhMap.AcquireFileHandle(src, inode, testEntry("f", inode), 111, 5, false)
			fh.RememberPath("/f")
			_, second, _, _ := src.fhMap.AcquireFileHandle(src, inode, nil, 0, 0, true)
			closed, left := second, first
			if closeFirst {
				closed, left = first, second
			}
			src.ReleaseHandle(closed)
			if fh.fh != first || fh.counter != 1 || len(fh.fhs) != 1 {
				t.Fatalf("after the release: fh %d (first open %d), counter %d, opens %v", fh.fh, first, fh.counter, fh.fhs)
			}

			dst := newHandoverWFS(t)
			if err := dst.ImportHandoverState(bytes.NewReader(exportToBytes(t, src))); err != nil {
				t.Fatalf("import: %v", err)
			}
			requireSameFileHandles(t, src, dst)
			if got := dst.GetHandle(left); got == nil || got.inode != inode || got.fh != first {
				t.Fatalf("the open that is left resolves to %+v", got)
			}
			if got := dst.GetHandle(closed); got != nil {
				t.Fatalf("the closed open resolves to inode %d", got.inode)
			}
			// The handle's lock is keyed by its own id on both sides.
			lock := dst.fhLockTable.AcquireLock("test", first, util.ExclusiveLock)
			dst.fhLockTable.ReleaseLock(first, lock)
			dst.ReleaseHandle(left)
			if _, found := dst.fhMap.FindFileHandle(inode); found {
				t.Fatal("handle survived its last release")
			}
		})
	}
}

// With -nfsExport the mount registers the path of every open file on the filer,
// through one background writer. What that writer has not written crosses as
// dirty, so the successor writes it: a record it has queued, one whose write is
// in flight or waits for its retry (both are lost with the process), and the
// removal of a closed file's record, which has neither a path nor an open count
// left to be found by.
func TestHandoverCarriesUnwrittenNfsExportRecords(t *testing.T) {
	const stays, renamed, failing, closed, closing = 11, 12, 13, 14, 15
	kv := &fakeKv{values: map[string][]byte{}}

	// The exporter's writer: it fails every write of one inode, and can be
	// held in the write of another until the successor has written it again,
	// as when the write is slow to reach the filer. Once the test is over it
	// writes what it has left and goes idle.
	var failed atomic.Int32
	var heldOnce, heldDoneOnce sync.Once
	hold, held, over := make(chan struct{}), make(chan struct{}), make(chan struct{})
	let, heldDone := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() { close(over) })
	src := newHandoverWFS(t)
	src.exportedHandles = newExportedHandles(1, kv.put, kv.get, func(inode uint64) (func(), error) {
		select {
		case <-over:
			return func() {}, nil
		default:
		}
		select {
		case <-hold:
			if inode == renamed {
				heldOnce.Do(func() { close(held) })
				select {
				case <-let:
				case <-over:
				}
				return func() { heldDoneOnce.Do(func() { close(heldDone) }) }, nil
			}
		default:
		}
		if inode == failing {
			failed.Add(1)
			return nil, errors.New("no lock server")
		}
		return func() {}, nil
	})
	h := src.exportedHandles
	h.delay = time.Millisecond

	h.AcquireHandle(stays, "/stays")
	h.AcquireHandle(renamed, "/old")
	h.AcquireHandle(closed, "/closed")
	h.AcquireHandle(closing, "/closing")
	for inode, path := range map[uint64]util.FullPath{stays: "/stays", renamed: "/old", closed: "/closed", closing: "/closing"} {
		kv.waitFor(t, inode, path)
	}
	h.AcquireHandle(failing, "/failing") // its write fails, and waits a second for the retry
	waitUntil := func(what string, done func() bool) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
			h.mu.Lock()
			ok := done()
			h.mu.Unlock()
			if ok {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("never happened: %s", what)
			}
		}
	}
	waitUntil("the failed write", func() bool { return failed.Load() > 0 && len(h.dirty) == 0 })

	close(hold)
	h.RememberPath(renamed, "/new") // the writer takes it and stays in its write
	select {
	case <-held:
	case <-time.After(5 * time.Second):
		t.Fatal("the writer never took the write of the renamed file")
	}
	h.ReleaseHandle(closed) // the timer fires: no path, no open, queued behind the held writer
	waitUntil("the removal timer of the closed file", func() bool {
		_, recorded := h.paths[closed]
		_, queued := h.dirty[closed]
		return !recorded && queued
	})
	h.mu.Lock()
	h.delay = time.Minute
	h.mu.Unlock()
	h.ReleaseHandle(closing) // closed, its removal timer still pending

	state := exportToBytes(t, src)

	// The successor runs in a new pod, whose hostname gives it another owner:
	// it takes the exporter's, and finds on the filer what the exporter last
	// wrote.
	dst := newHandoverWFS(t)
	dst.exportedHandles = newExportedHandlesForTest(kv, 2, 20*time.Millisecond)
	if err := dst.ImportHandoverState(bytes.NewReader(state)); err != nil {
		t.Fatalf("import: %v", err)
	}
	kv.waitFor(t, renamed, "/new")     // the write that was in flight
	kv.waitFor(t, failing, "/failing") // the write that waited for its retry
	kv.waitFor(t, closed, "")          // the queued removal
	kv.waitFor(t, closing, "")         // the removal whose timer started again
	kv.waitFor(t, stays, "/stays")     // untouched
	d := dst.exportedHandles
	d.mu.Lock()
	if d.paths[stays] != "/stays" || d.opens[stays] != 1 || d.paths[renamed] != "/new" || d.opens[failing] != 1 {
		t.Fatalf("records of the open files: paths %v, opens %v", d.paths, d.opens)
	}
	if _, recorded := d.paths[closed]; recorded || d.opens[closed] != 0 || d.opens[closing] != 0 {
		t.Fatalf("records of the closed files: paths %v, opens %v", d.paths, d.opens)
	}
	d.mu.Unlock()

	// The successor renames the file again. The exporter's write still in
	// flight must not take the record back once it gets through.
	d.RememberPath(renamed, "/newest")
	kv.waitFor(t, renamed, "/newest")
	close(let)
	select {
	case <-heldDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the exporter's held write never finished")
	}
	h.mu.Lock()
	h.delay = time.Millisecond
	h.mu.Unlock()
	h.ReleaseHandle(stays) // its removal timer fires in the exporter
	waitUntil("the removal timer of the stays record", func() bool {
		_, recorded := h.paths[stays]
		return !recorded && len(h.wake) == 0
	})
	h.wake <- struct{}{} // the writer takes it only once done with the removal's wake
	waitUntil("the stopped writer to leave the removal queued", func() bool {
		_, queued := h.dirty[stays]
		return queued && len(h.wake) == 0
	})
	kv.waitFor(t, renamed, "/newest")
	kv.waitFor(t, stays, "/stays")
}

// An O_APPEND handle whose writes were all appends keeps the append path
// across a handover; one with another write keeps the ordinary flush.
func TestHandoverCarriesWhetherEveryWriteWasAnAppend(t *testing.T) {
	for _, nonAppend := range []bool{false, true} {
		src := newHandoverWFS(t)
		inode := src.inodeToPath.Lookup("/log", time.Now().Unix(), false, false, 0, true)
		fh, id, _, _ := src.fhMap.AcquireFileHandle(src, inode, testEntry("log", inode), 111, 5, true)
		fh.RememberPath("/log")
		fh.nonAppendWrite = nonAppend

		dst := newHandoverWFS(t)
		if err := dst.ImportHandoverState(bytes.NewReader(exportToBytes(t, src))); err != nil {
			t.Fatalf("import: %v", err)
		}
		got := dst.GetHandle(id)
		if got == nil {
			t.Fatal("the handle did not cross")
		}
		if got.nonAppendWrite != nonAppend {
			t.Fatalf("nonAppendWrite %v crossed as %v", nonAppend, got.nonAppendWrite)
		}
	}
}

// Where the program has its appends crosses, unless one has opened the file since: its next
// append is the first of a new one then.
func TestHandoverCarriesWhereTheAppendsAre(t *testing.T) {
	for _, tc := range []struct {
		opened       bool
		stream, want appendStream
	}{
		{false, appendStream{to: 5000, same: true, waiting: 7, elsewhere: true}, appendStream{to: 5000, same: true}},
		{false, appendStream{to: 5000, apart: true}, appendStream{to: 5000, apart: true}},
		{true, appendStream{to: 5000, same: true, waiting: 7, elsewhere: true}, appendStream{}},
		{true, appendStream{to: 5000, apart: true}, appendStream{}},
	} {
		src := newHandoverWFS(t)
		inode := src.inodeToPath.Lookup("/log", time.Now().Unix(), false, false, 0, true)
		fh, id, _, _ := src.fhMap.AcquireFileHandle(src, inode, testEntry("log", inode), 111, 5, true)
		fh.RememberPath("/log")
		fh.stream = tc.stream
		fh.openedToAppend.Store(tc.opened)

		dst := newHandoverWFS(t)
		if err := dst.ImportHandoverState(bytes.NewReader(exportToBytes(t, src))); err != nil {
			t.Fatalf("import: %v", err)
		}
		if got := dst.GetHandle(id); got == nil || got.stream != tc.want {
			t.Errorf("opened since: %v, the handle has %+v, want the stream %+v", tc.opened, got, tc.want)
		}
	}
}

// A record from an older sender does not say whether every write was an
// append: the handle flushes the ordinary way.
func TestHandoverRecordWithoutAppendWordTakesOrdinaryFlush(t *testing.T) {
	wfs := newHandoverWFS(t)
	fh := wfs.restoreFileHandle(&hpb.FileHandle{Fh: 7, Inode: 9, Counter: 1, Opens: []*hpb.OpenFh{{Fh: 7, Append: true}},
		Entry: testEntry("log", 9), Base: testEntry("log", 9)})
	if !fh.nonAppendWrite {
		t.Fatal("a record without appends_only restored on the append path")
	}
	if !fh.takenOver[7] {
		t.Fatal("a restored open is not marked as taken over")
	}
}

// A close or an fsync after the handover still reports an append that gave bytes up before it.
func TestHandoverOfAnAppendGivenUp(t *testing.T) {
	src := newHandoverWFS(t)
	inode := src.inodeToPath.Lookup("/dir/file", time.Now().Unix(), false, false, 0, true)
	fh, id, _, _ := src.fhMap.AcquireFileHandle(src, inode, appendBaseEntry(), 4000, 0, true)
	_, reader, _, _ := src.fhMap.AcquireFileHandle(src, inode, nil, 0, 0, false)
	fh.RememberPath("/dir/file")
	fh.setAuthoritativeBase(appendBaseEntry())
	src.fhMap.giveUpAppend(fh)

	dst := newHandoverWFS(t)
	if err := dst.ImportHandoverState(bytes.NewReader(exportToBytes(t, src))); err != nil {
		t.Fatalf("import: %v", err)
	}
	fsync := func(open FileHandleId) fuse.Status {
		return dst.Fsync(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: inode}, Fh: uint64(open)})
	}
	if r, first, second := fsync(reader), fsync(id), fsync(id); r != fuse.OK || first != fuse.EIO || second != fuse.OK {
		t.Fatalf("fsync of the reader = %v, of the writer = %v and %v, want OK, EIO and OK", r, first, second)
	}
}

// The acceptance of the append mark: an O_APPEND handle exported with only
// appends and restored by the new process flushes its next record through
// AppendToEntry, placed after another mount's, with no ordinary flush. It
// rests on every input of appendFlushBase crossing together: the mark, the
// open's append flag, the base, no lock.
func TestHandedOverAppendHandleFlushesThroughAppendToEntry(t *testing.T) {
	src := newHandoverWFS(t)
	src.option.WritebackCache = false
	inode := src.inodeToPath.Lookup("/dir/file", time.Now().Unix(), false, false, 0, true)
	fh, id, _, _ := src.fhMap.AcquireFileHandle(src, inode, appendBaseEntry(), 4000, 0, true)
	fh.RememberPath("/dir/file")
	fh.setAuthoritativeBase(appendBaseEntry())

	dst := newHandoverWFS(t)
	dst.option.WritebackCache = false
	fake := attachAppendFiler(t, dst)
	if err := dst.ImportHandoverState(bytes.NewReader(exportToBytes(t, src))); err != nil {
		t.Fatalf("import: %v", err)
	}
	got := dst.GetHandle(id)
	if got == nil {
		t.Fatal("the handle did not cross")
	}
	t.Cleanup(func() { dst.ReleaseHandle(id) })

	peerAppends(fake)
	writeOwnRecord(t, got)
	if status := flushAppendHandle(dst, got); status != fuse.OK {
		t.Fatalf("flush after the handover = %v, want OK", status)
	}
	if n := fake.appends.Load(); n != 1 {
		t.Fatalf("AppendToEntry calls = %d, want 1", n)
	}
	if n := fake.creates.Load(); n != 0 {
		t.Fatalf("CreateEntry calls = %d, want 0: the handed-over handle took the ordinary flush", n)
	}
	wantFileOfThreeRecords(t, got, fake)
}
