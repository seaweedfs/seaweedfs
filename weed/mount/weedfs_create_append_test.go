package mount

import (
	"context"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const newLogFlags = syscall.O_CREAT | syscall.O_WRONLY | syscall.O_APPEND

// openNewLog opens /dir/file, which the filer did not have, with flags for user
// 1000 of group 20, and writes records to it.
func openNewLog(t *testing.T, wfs *WFS, flags uint32, records ...[]byte) *FileHandle {
	t.Helper()
	path := util.FullPath("/dir/file")
	inode := wfs.inodeToPath.Lookup(path, 1, false, false, 0, true)
	entry := &filer_pb.Entry{Name: "file", Attributes: &filer_pb.FuseAttributes{FileMode: 0o600, Uid: 1000, Gid: 20, Inode: inode, Crtime: 1, Mtime: 1}}
	fh, _, _, _ := wfs.fhMap.AcquireCreatedFileHandle(wfs, path, inode, entry, true, &fuse.CreateIn{
		InHeader: fuse.InHeader{Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}},
		Flags:    flags,
	})
	fh.RememberPath(path)
	t.Cleanup(func() { wfs.ReleaseHandle(fh.fh) })
	for _, record := range records {
		writeAtEnd(t, wfs, fh, flags, record)
	}
	return fh
}

// writeAtEnd writes record where the kernel puts an append: at the end that it knows.
func writeAtEnd(t *testing.T, wfs *WFS, fh *FileHandle, flags uint32, record []byte) {
	t.Helper()
	in := &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: fh.inode}, Fh: uint64(fh.fh), Offset: filer.FileSize(fh.GetEntry().GetEntry()), Size: uint32(len(record)), Flags: flags}
	if n, code := wfs.Write(nil, in, record); code != fuse.OK || int(n) != len(record) {
		t.Fatalf("write = %d, %v", n, code)
	}
}

// peerLog is the file that another client has made at /dir/file since, with
// firstRecord in it: one of the user that opens it here, who has the uid 2000 at the
// filer.
func peerLog(edit func(*filer_pb.Entry)) *filer_pb.Entry {
	e := appendBaseEntry()
	e.Attributes.Uid, e.Attributes.Gid, e.Attributes.Crtime = 2000, 20, 5
	if edit != nil {
		edit(e)
	}
	return e
}

func flushNewLog(wfs *WFS, fh *FileHandle) fuse.Status {
	return wfs.doFlush(context.Background(), fh, 0, 0, false, 0)
}

// wantAppendedTo checks that the filer's file is peer with size more bytes at its
// end, and that the handle holds that and has nothing left to publish.
func wantAppendedTo(t *testing.T, fh *FileHandle, fake *appendFiler, peer *filer_pb.Entry, size int) {
	t.Helper()
	wantBehind(t, fh, fake, peer, size)
	if fh.dirtyMetadata.Load() {
		t.Fatal("the handle is still dirty: a later flush would append again")
	}
}

// wantBehind is wantAppendedTo without a look at whether the handle is dirty: a periodic
// flush leaves it so.
func wantBehind(t *testing.T, fh *FileHandle, fake *appendFiler, peer *filer_pb.Entry, size int) {
	t.Helper()
	stored, end := fake.entry(), filer.FileSize(peer)
	if n := len(peer.Chunks); len(stored.GetChunks()) < n || !sameChunkIds(peer, &filer_pb.Entry{Chunks: stored.Chunks[:n]}) {
		t.Fatalf("stored %v, want the other client's %v first", stored, peer.Chunks)
	}
	for _, c := range stored.Chunks[len(peer.Chunks):] {
		if uint64(c.Offset) != end {
			t.Fatalf("a chunk at %d, want %d: %v", c.Offset, end, stored.Chunks)
		}
		end += c.Size
	}
	if want := filer.FileSize(peer) + uint64(size); end != want || stored.Attributes.FileSize != want {
		t.Fatalf("the chunks end at %d and the file at %d, want %d", end, stored.Attributes.FileSize, want)
	}
	if a, b := stored.Attributes, peer.Attributes; a.Inode != b.Inode || a.Crtime != b.Crtime || a.Uid != b.Uid || a.Gid != b.Gid {
		t.Fatalf("stored %v, want the other client's file %v", a, b)
	}
	if held := fh.GetEntry().GetEntry(); !sameChunkIds(held, stored) || held.Attributes.FileSize != end || held.Attributes.Inode != peer.Attributes.Inode {
		t.Fatalf("the handle holds %v, the filer %v", held, stored)
	}
}

// wantStillACreate checks that the handle is the create that it was: it holds the size
// bytes that were written to it, and nothing else.
func wantStillACreate(t *testing.T, fh *FileHandle, size int) {
	t.Helper()
	held, end := fh.GetEntry().GetEntry(), uint64(0)
	for _, c := range held.Chunks {
		if uint64(c.Offset) != end {
			t.Fatalf("a chunk at %d, want %d: %v", c.Offset, end, held.Chunks)
		}
		end += c.Size
	}
	if !fh.unpublishedCreate() || end != uint64(size) || filer.FileSize(held) != end || held.Attributes.Inode != fh.inode {
		t.Fatalf("the handle holds %v, want the %d bytes that were written to it", held, size)
	}
}

// Two clients open one new log. This one flushes last: its create is refused, and
// its records go to the end of the file that the other one made, now and later.
func TestAppendToANewFileThatAnotherClientMade(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	fake := attachAppendFiler(t, wfs)
	peer := peerLog(nil)
	fake.stored = proto.Clone(peer).(*filer_pb.Entry)
	fh := openNewLog(t, wfs, newLogFlags, ownRecord, laterRecord)

	if code := flushNewLog(wfs, fh); code != fuse.OK {
		t.Fatalf("flush = %v, want OK", code)
	}
	wantAppendedTo(t, fh, fake, peer, len(ownRecord)+len(laterRecord))
	if creates, lookups, appends := fake.creates.Load(), fake.lookups.Load(), fake.appends.Load(); creates != 1 || lookups != 3 || appends != 1 {
		t.Fatalf("%d creates, %d lookups, %d appends, want 1, 3 (is the name free, what is there, and once more as its bytes cannot be read) and 1", creates, lookups, appends)
	}
	if mode := fake.entry().Attributes.FileMode & 0o777; mode != 0o644 {
		t.Fatalf("the file has the mode %o, want the other client's 644", mode)
	}

	writeAtEnd(t, wfs, fh, newLogFlags, ownRecord)
	if code := flushNewLog(wfs, fh); code != fuse.OK {
		t.Fatalf("second flush = %v, want OK", code)
	}
	wantAppendedTo(t, fh, fake, peer, 2*len(ownRecord)+len(laterRecord))
	if creates, lookups := fake.creates.Load(), fake.lookups.Load(); creates != 1 || lookups != 3 {
		t.Fatalf("%d creates and %d lookups after the second flush, want still 1 and 3", creates, lookups)
	}
}

// With default_permissions the kernel admits the opens: the other client's file has the
// owner and the mode of the one made here, as it was made or after a chmod.
func TestAppendToANewFileWithDefaultPermissions(t *testing.T) {
	for _, chmod := range []bool{false, true} {
		wfs := newInvalidateTestWFS(t)
		wfs.option.DefaultPermissions = true
		fake := attachAppendFiler(t, wfs)
		mode := uint32(0o600)
		if chmod {
			mode = 0o640
		}
		peer := peerLog(func(e *filer_pb.Entry) { e.Attributes.FileMode = mode })
		fake.stored = proto.Clone(peer).(*filer_pb.Entry)
		fh := openNewLog(t, wfs, newLogFlags, ownRecord)
		if chmod {
			fchmodAppendHandle(t, wfs, fh, mode)
		}
		if code := flushNewLog(wfs, fh); code != fuse.OK {
			t.Fatalf("chmod %v: flush = %v, want OK", chmod, code)
		}
		wantAppendedTo(t, fh, fake, peer, len(ownRecord))
		wantStoredMode(t, fake, mode)
	}
}

// Many clients open the log at once, and each writes and flushes record after record.
// One of them creates the file. All records are in it, once.
func TestManyClientsAppendToOneNewFile(t *testing.T) {
	const clients, rounds = 8, 5
	var fake *appendFiler
	var all sync.WaitGroup
	for i := range clients {
		wfs := newInvalidateTestWFS(t)
		if fake == nil {
			fake = attachAppendFiler(t, wfs)
			fake.stored = nil
		} else {
			fake.serve(t, wfs)
		}
		fh := openNewLog(t, wfs, newLogFlags)
		record := make([]byte, 1+i) // of another length for each client
		all.Go(func() {
			for range rounds {
				writeAtEnd(t, wfs, fh, newLogFlags, record)
				if code := flushNewLog(wfs, fh); code != fuse.OK {
					t.Errorf("client %d: flush = %v, want OK", i, code)
				}
			}
		})
	}
	all.Wait()
	stored, end, count := fake.entry(), uint64(0), make(map[uint64]int)
	for _, c := range stored.GetChunks() {
		if uint64(c.Offset) != end {
			t.Fatalf("a record at %d, want %d: %v", c.Offset, end, stored.Chunks)
		}
		end += c.Size
		count[c.Size]++
	}
	for i := range clients {
		if count[uint64(1+i)] != rounds {
			t.Fatalf("client %d has %d records in the file, want %d", i, count[uint64(1+i)], rounds)
		}
	}
}

// Nothing was written to the new log, nor set on it: the other client's stays as it is.
// What is written later goes to its end, wherever the kernel takes that to be.
func TestNewFileWithNothingWrittenThatAnotherClientMade(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	fake := attachAppendFiler(t, wfs)
	peer := peerLog(nil)
	fake.stored = proto.Clone(peer).(*filer_pb.Entry)
	dropped := make(chan uint64, 4)
	notify := kernelInodeNotify
	kernelInodeNotify = func(_ *fuse.Server, inode uint64, _, _ int64) fuse.Status {
		dropped <- inode
		return fuse.OK
	}
	t.Cleanup(func() { kernelInodeNotify = notify })
	wfs.fuseServer = &fuse.Server{}
	fh := openNewLog(t, wfs, newLogFlags)
	if code := flushNewLog(wfs, fh); code != fuse.OK {
		t.Fatalf("flush = %v, want OK", code)
	}
	if got := fake.entry(); !proto.Equal(got, peer) {
		t.Fatalf("stored %v, want what was there: %v", got, peer)
	}
	wantAppendedTo(t, fh, fake, peer, 0)
	select {
	case inode := <-dropped:
		if inode != fh.inode {
			t.Fatalf("dropped the kernel's cache of inode %d, want %d", inode, fh.inode)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the kernel still takes the file for an empty one")
	}

	writeRecordAt(t, fh, 0, ownRecord)
	if code := flushNewLog(wfs, fh); code != fuse.OK {
		t.Fatalf("second flush = %v, want OK", code)
	}
	wantAppendedTo(t, fh, fake, peer, len(ownRecord))
	if creates, lookups, appends := fake.creates.Load(), fake.lookups.Load(), fake.appends.Load(); creates != 1 || lookups != 3 || appends != 1 {
		t.Fatalf("%d creates, %d lookups, %d appends, want 1, 3 (is the name free, is the file empty, what is there) and 1", creates, lookups, appends)
	}
}

// What a program has set through the handle is set on the file that is there.
func TestAttributesOfANewFileThatAnotherClientMade(t *testing.T) {
	const mtime = 1600000000
	for _, tc := range []struct {
		name    string
		records [][]byte
	}{{"with a record", [][]byte{ownRecord}}, {"with nothing written", nil}} {
		t.Run(tc.name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			fake := attachAppendFiler(t, wfs)
			peer := peerLog(nil)
			fake.stored = proto.Clone(peer).(*filer_pb.Entry)
			fh := openNewLog(t, wfs, newLogFlags, tc.records...)
			fchmodAppendHandle(t, wfs, fh, 0o640)
			setNewLogMtime(t, wfs, fh, mtime)
			if code := flushNewLog(wfs, fh); code != fuse.OK {
				t.Fatalf("flush = %v, want OK", code)
			}
			wantAppendedTo(t, fh, fake, peer, len(tc.records)*len(ownRecord))
			wantStoredMode(t, fake, 0o640)
			if got := fake.entry().Attributes.Mtime; got != mtime {
				t.Fatalf("stored mtime %d, want %d", got, mtime)
			}
		})
	}
	t.Run("the time now, on a file of another user", func(t *testing.T) {
		wfs := newInvalidateTestWFS(t)
		fake := attachAppendFiler(t, wfs)
		peer := peerLog(func(e *filer_pb.Entry) { e.Attributes.Uid, e.Attributes.FileMode = 2001, 0o666 })
		fake.stored = proto.Clone(peer).(*filer_pb.Entry)
		fh := openNewLog(t, wfs, newLogFlags, ownRecord)
		setNewLogMtime(t, wfs, fh, mtime, fuse.FATTR_MTIME_NOW)
		if code := flushNewLog(wfs, fh); code != fuse.OK {
			t.Fatalf("flush = %v, want OK", code)
		}
		wantAppendedTo(t, fh, fake, peer, len(ownRecord))
		wantStoredMode(t, fake, 0o666)
	})
}

func setNewLogMtime(t *testing.T, wfs *WFS, fh *FileHandle, mtime uint64, now ...uint32) {
	t.Helper()
	in := &fuse.SetAttrIn{}
	in.NodeId, in.Valid, in.Mtime = fh.inode, fuse.FATTR_MTIME, mtime
	for _, valid := range now {
		in.Valid |= valid
	}
	if code := wfs.SetAttr(nil, in, &fuse.AttrOut{}); code != fuse.OK {
		t.Fatalf("futimens = %v", code)
	}
}

// By the time the refused create looks, the other file is gone: the name is this
// create's, with or without O_APPEND.
func TestNewFileWhoseNameIsFreeAgain(t *testing.T) {
	for _, flags := range []uint32{newLogFlags, syscall.O_CREAT | syscall.O_WRONLY} {
		wfs := newInvalidateTestWFS(t)
		fake := attachAppendFiler(t, wfs)
		fake.stored = peerLog(nil)
		fake.afterRefused = func() { fake.stored = nil }
		fh := openNewLog(t, wfs, flags, ownRecord)
		publication := &contentPublication{writes: fh.pageWrites.Load()}
		if err := fh.dirtyPages.FlushData(); err != nil {
			t.Fatal(err)
		}
		if err := wfs.flushMetadataToFiler(context.Background(), fh, "/dir", "file", 0, 0, nil, publication); err != nil {
			t.Fatalf("flush = %v", err)
		}
		if publication.refused {
			t.Fatal("the content still counts as refused, which the writeback cache would give up for")
		}
		stored := fake.entry()
		if len(stored.GetChunks()) != 1 || filer.FileSize(stored) != uint64(len(ownRecord)) || stored.Attributes.FileMode != 0o600 {
			t.Fatalf("stored %v, want this client's file", stored)
		}
		if creates, appends := fake.creates.Load(), fake.appends.Load(); creates != 2 || appends != 0 {
			t.Fatalf("%d creates and %d appends, want 2 and none", creates, appends)
		}
	}
}

// An open with O_EXCL was told that the file is its own. With the writeback cache its
// create waits as well, and the name that another client had since is not taken again.
func TestExclusiveCreateWhoseNameIsFreeAgain(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.option.WritebackCache = true
	fake := attachAppendFiler(t, wfs)
	fake.stored = peerLog(nil)
	fake.afterRefused = func() { fake.stored = nil }
	fh := openNewLog(t, wfs, newLogFlags|syscall.O_EXCL, ownRecord)
	if err := fh.dirtyPages.FlushData(); err != nil {
		t.Fatal(err)
	}
	if err := wfs.flushMetadataToFiler(context.Background(), fh, "/dir", "file", 0, 0, nil); err == nil {
		t.Fatalf("flush = OK, stored %v", fake.entry())
	}
	if creates := fake.creates.Load(); creates != 1 || fake.entry() != nil {
		t.Fatalf("%d creates, stored %v, want one that is refused", creates, fake.entry())
	}
}

// Another program here has the new log open too. What each of them could do with the file
// made here, it could with the other client's.
func TestTwoOpensOfANewFileThatAnotherClientMade(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	fake := attachAppendFiler(t, wfs)
	peer := peerLog(nil)
	fake.stored = proto.Clone(peer).(*filer_pb.Entry)
	fh := openNewLog(t, wfs, syscall.O_CREAT|syscall.O_RDWR|syscall.O_APPEND, ownRecord)
	wfs.fhMap.AcquireFileHandle(wfs, fh.inode, nil, 0, 0, true)
	if code := flushNewLog(wfs, fh); code != fuse.OK {
		t.Fatalf("flush = %v, want OK", code)
	}
	wantAppendedTo(t, fh, fake, peer, len(ownRecord))
}

// A link or a directory rename holds the handle open while it has the create stored. That
// is no other program's open.
func TestNewFileHeldByTheMountThatAnotherClientMade(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	fake := attachAppendFiler(t, wfs)
	peer := peerLog(func(e *filer_pb.Entry) { e.Attributes.Uid, e.Attributes.FileMode = 2001, 0o666 })
	fake.stored = proto.Clone(peer).(*filer_pb.Entry)
	fh := openNewLog(t, wfs, newLogFlags, ownRecord)
	if code := wfs.publishHeld(fh, 0); code != fuse.OK {
		t.Fatalf("flush = %v, want OK", code)
	}
	wantAppendedTo(t, fh, fake, peer, len(ownRecord))
	if len(fh.holds) != 0 {
		t.Fatalf("the holds %v are left", fh.holds)
	}
}

// The filer does not append the records to the other client's file. The flush fails,
// and the next one starts over: it appends them, or creates the file if the name is
// free. After a write that is no append it is refused, and the file stays as it is.
func TestNewFileWhoseRecordsAreNotAppended(t *testing.T) {
	sleep := metadataFlushSleep
	metadataFlushSleep = func(context.Context, time.Duration) {}
	t.Cleanup(func() { metadataFlushSleep = sleep })
	for _, tc := range []struct {
		name string
		fail func(fake *appendFiler)
	}{
		{"another file has the name", func(fake *appendFiler) {
			fake.beforeAppend = func() { fake.stored.Attributes.Inode++ }
		}},
		{"the file is gone", func(fake *appendFiler) { fake.beforeAppend = func() { fake.stored = nil } }},
		{"the filer is not the write owner", func(fake *appendFiler) { fake.notOwnerFor.Store(1 << 20) }},
		{"the filer has no such call", func(fake *appendFiler) {
			fake.failAppends = status.Error(codes.Unimplemented, "unknown method AppendToEntry")
		}},
	} {
		failed := func(t *testing.T) (*WFS, *FileHandle, *appendFiler, *filer_pb.Entry) {
			wfs := newInvalidateTestWFS(t)
			fake := attachAppendFiler(t, wfs)
			fake.stored = peerLog(nil)
			fh := openNewLog(t, wfs, newLogFlags, ownRecord)
			fchmodAppendHandle(t, wfs, fh, 0o640)
			tc.fail(fake)
			if code := flushNewLog(wfs, fh); code == fuse.OK {
				t.Fatal("flush = OK, want an error")
			}
			fake.notOwnerFor.Store(0)
			fake.failAppends = nil
			wantStillACreate(t, fh, len(ownRecord))
			if !fh.markSince(nil).chmod {
				t.Fatal("the handle has forgotten the chmod")
			}
			return wfs, fh, fake, fake.entry()
		}
		t.Run(tc.name, func(t *testing.T) {
			wfs, fh, fake, there := failed(t)
			if there == nil {
				there = &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{Inode: fh.inode, Crtime: 1, Uid: 2000, Gid: 20}}
			}
			writeAtEnd(t, wfs, fh, newLogFlags, laterRecord)
			if code := flushNewLog(wfs, fh); code != fuse.OK {
				t.Fatalf("the next flush = %v, want OK", code)
			}
			wantAppendedTo(t, fh, fake, there, len(ownRecord)+len(laterRecord))
			wantStoredMode(t, fake, 0o640)
		})
		t.Run(tc.name+", then a write that is no append", func(t *testing.T) {
			wfs, fh, fake, there := failed(t)
			if there == nil {
				return
			}
			writeAtEnd(t, wfs, fh, syscall.O_WRONLY, laterRecord)
			if code := flushNewLog(wfs, fh); code != fuse.EIO {
				t.Fatalf("the next flush = %v, want EIO", code)
			}
			if got := fake.entry(); !proto.Equal(got, there) {
				t.Fatalf("stored %v, want what was there: %v", got, there)
			}
			wantStillACreate(t, fh, len(ownRecord)+len(laterRecord))
		})
	}
}

// The filer appends the records to the other client's file, and none of its answers
// arrives. The flush fails. The next one finds the records in the file.
func TestAppendToANewFileWithoutAnAnswer(t *testing.T) {
	quickFlushRetries(t)
	wfs := newInvalidateTestWFS(t)
	fake := attachAppendFiler(t, wfs)
	fake.capabilities = append(fake.capabilities, filer_pb.CapabilityAppendResend)
	startFakeFiler(t, wfs, &resendFiler{appendFiler: fake, dropReplies: unansweredAppends})
	wfs.option.VolumeServerAccess = "direct"
	peer := peerLog(nil)
	fake.stored = proto.Clone(peer).(*filer_pb.Entry)
	fh := openNewLog(t, wfs, newLogFlags, ownRecord)
	if code := flushNewLog(wfs, fh); code != fuse.EIO {
		t.Fatalf("flush = %v, want EIO", code)
	}
	if fh.unpublishedCreate() || !fh.dirtyMetadata.Load() || fh.entryVersionTsNs.Load() != appendLogTsNs {
		t.Fatalf("the handle holds %v, want the other client's file and a record to send again", fh.GetEntry().GetEntry())
	}
	if code := flushNewLog(wfs, fh); code != fuse.OK {
		t.Fatalf("the next flush = %v, want OK", code)
	}
	wantAppendedTo(t, fh, fake, peer, len(ownRecord))
	if creates := fake.creates.Load(); creates != 1 {
		t.Fatalf("%d creates, want one", creates)
	}
}

// As above, and the periodic flush comes before the next one. The handle has the records where
// the kernel put them, from the start of the file, and the filer appends them: once.
func TestPeriodicFlushOfRecordsKeptForANewFile(t *testing.T) {
	quickFlushRetries(t)
	for name, filer := range map[string]*resendFiler{
		"the filer has them": {dropReplies: unansweredAppends},
		"it does not":        {refuse: unansweredAppends, refused: status.Error(codes.Unavailable, "connection reset")},
	} {
		t.Run(name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			fake := attachAppendFiler(t, wfs)
			fake.capabilities = append(fake.capabilities, filer_pb.CapabilityAppendResend)
			filer.appendFiler = fake
			startFakeFiler(t, wfs, filer)
			wfs.option.VolumeServerAccess = "direct"
			peer := peerLog(nil)
			fake.stored = proto.Clone(peer).(*filer_pb.Entry)
			fh := openNewLog(t, wfs, newLogFlags, ownRecord)
			if code := flushNewLog(wfs, fh); code != fuse.EIO {
				t.Fatalf("flush = %v, want EIO", code)
			}
			if err := wfs.flushFileMetadata(fh); err != nil {
				t.Fatal(err)
			}
			wantBehind(t, fh, fake, peer, len(ownRecord))
			writeAtEnd(t, wfs, fh, newLogFlags, laterRecord)
			if err := wfs.flushFileMetadata(fh); err != nil {
				t.Fatal(err)
			}
			if code := flushNewLog(wfs, fh); code != fuse.OK {
				t.Fatalf("the next flush = %v, want OK", code)
			}
			wantAppendedTo(t, fh, fake, peer, len(ownRecord)+len(laterRecord))
		})
	}
}

// The append is stored, its answer is lost, and the filer is one that does not take it
// again. Nor does it answer a lookup. The next flush finds the records in the file.
func TestAppendToANewFileOfUnknownOutcome(t *testing.T) {
	shortFilerRetry(t)
	wfs := newInvalidateTestWFS(t)
	fake := attachAppendFiler(t, wfs)
	peer := peerLog(nil)
	fake.stored = proto.Clone(peer).(*filer_pb.Entry)
	fake.dropAppendReply = true
	fake.afterAppend = func() { fake.failLookups.Store(true) }
	fh := openNewLog(t, wfs, newLogFlags, ownRecord)
	if code := flushNewLog(wfs, fh); code != fuse.EIO {
		t.Fatalf("flush = %v, want EIO", code)
	}
	if fh.unpublishedCreate() || !fh.dirtyMetadata.Load() {
		t.Fatalf("the handle holds %v, want the other client's file, which may have the record", fh.GetEntry().GetEntry())
	}
	fake.failLookups.Store(false)
	if code := flushNewLog(wfs, fh); code != fuse.OK {
		t.Fatalf("the next flush = %v, want OK", code)
	}
	wantAppendedTo(t, fh, fake, peer, len(ownRecord))
	if appends := fake.appends.Load(); appends != 1 {
		t.Fatalf("%d appends, want one", appends)
	}
}

// These creates stay refused, with a record to append and with nothing written: the next
// record would go to where the kernel takes the end of an empty file to be. They leave the
// file that is there and what they hold.
func TestCreateThatDoesNotAppendToAnotherClientsFile(t *testing.T) {
	shortFilerRetry(t)
	lookup := lookupSupplementaryGroupIDs
	clearSupplementaryGroupCache()
	t.Cleanup(func() { lookupSupplementaryGroupIDs = lookup; clearSupplementaryGroupCache() })
	lookupSupplementaryGroupIDs = func(uint32) ([]string, error) { return nil, nil }
	someoneElses := func(mode uint32) *filer_pb.Entry {
		return peerLog(func(e *filer_pb.Entry) { e.Attributes.Uid, e.Attributes.Gid, e.Attributes.FileMode = 2001, 21, mode })
	}
	for _, tc := range []struct {
		name  string
		flags uint32
		peer  *filer_pb.Entry
		setup func(t *testing.T, wfs *WFS, fh *FileHandle, fake *appendFiler)
	}{
		{"an open without O_APPEND", syscall.O_CREAT | syscall.O_WRONLY, peerLog(nil), nil},
		{"an open with O_TRUNC, over a file with another mode", newLogFlags | syscall.O_TRUNC, peerLog(nil), nil},
		{"an open with O_EXCL", newLogFlags | syscall.O_EXCL, peerLog(nil), nil},
		{"an open for reading as well, of a file that the user may only write", syscall.O_CREAT | syscall.O_RDWR | syscall.O_APPEND, someoneElses(0o622), nil},
		{"another open here, which that file's mode may not admit", newLogFlags, peerLog(func(e *filer_pb.Entry) { e.Attributes.FileMode = 0o600 }), func(_ *testing.T, wfs *WFS, fh *FileHandle, _ *appendFiler) {
			fh.UpdateEntry(func(e *filer_pb.Entry) { e.Attributes.FileMode = 0o666 })
			wfs.fhMap.AcquireFileHandle(wfs, fh.inode, nil, 0, 0, true)
		}},
		{"another open here, of a file of someone else", newLogFlags, someoneElses(0o666), func(_ *testing.T, wfs *WFS, fh *FileHandle, _ *appendFiler) {
			wfs.fhMap.AcquireFileHandle(wfs, fh.inode, nil, 0, 0, true)
		}},
		{"default_permissions, a file with a stricter mode", newLogFlags, peerLog(func(e *filer_pb.Entry) { e.Attributes.FileMode = 0o600 }), func(_ *testing.T, wfs *WFS, fh *FileHandle, _ *appendFiler) {
			wfs.option.DefaultPermissions = true
			fh.UpdateEntry(func(e *filer_pb.Entry) { e.Attributes.FileMode = 0o644 })
		}},
		{"default_permissions, a file with a wider mode", newLogFlags, peerLog(nil), func(_ *testing.T, wfs *WFS, _ *FileHandle, _ *appendFiler) {
			wfs.option.DefaultPermissions = true
		}},
		{"default_permissions, a file of another user", newLogFlags, peerLog(func(e *filer_pb.Entry) { e.Attributes.Uid, e.Attributes.FileMode = 2001, 0o666 }), func(_ *testing.T, wfs *WFS, fh *FileHandle, _ *appendFiler) {
			wfs.option.DefaultPermissions = true
			fh.UpdateEntry(func(e *filer_pb.Entry) { e.Attributes.FileMode = 0o666 })
		}},
		{"default_permissions, a file of another group", newLogFlags, peerLog(func(e *filer_pb.Entry) { e.Attributes.Gid, e.Attributes.FileMode = 21, 0o600 }), func(_ *testing.T, wfs *WFS, _ *FileHandle, _ *appendFiler) {
			wfs.option.DefaultPermissions = true
		}},
		{"a write without O_APPEND", newLogFlags, peerLog(nil), func(t *testing.T, wfs *WFS, fh *FileHandle, _ *appendFiler) {
			writeAtEnd(t, wfs, fh, syscall.O_WRONLY, laterRecord)
		}},
		{"a truncate", newLogFlags, peerLog(nil), func(_ *testing.T, _ *WFS, fh *FileHandle, _ *appendFiler) { fh.noteTruncate(0) }},
		{"a rename that took the name", newLogFlags, peerLog(nil), func(_ *testing.T, _ *WFS, fh *FileHandle, _ *appendFiler) { fh.nameTaken = true }},
		{"the writeback cache", newLogFlags, peerLog(nil), func(_ *testing.T, wfs *WFS, _ *FileHandle, _ *appendFiler) { wfs.option.WritebackCache = true }},
		{"an earlier filer", newLogFlags, peerLog(nil), func(_ *testing.T, _ *WFS, _ *FileHandle, fake *appendFiler) { fake.capabilities = nil }},
		{"a filer that does not answer the lookup", newLogFlags, peerLog(nil), func(_ *testing.T, _ *WFS, _ *FileHandle, fake *appendFiler) { fake.failLookups.Store(true) }},
		{"a chmod of someone else's file", newLogFlags, someoneElses(0o666), func(t *testing.T, wfs *WFS, fh *FileHandle, _ *appendFiler) {
			fchmodAppendHandle(t, wfs, fh, 0o640)
		}},
		{"a time set on someone else's file", newLogFlags, someoneElses(0o666), func(t *testing.T, wfs *WFS, fh *FileHandle, _ *appendFiler) {
			setNewLogMtime(t, wfs, fh, 1600000000)
		}},
		{"a file that the user may not write", newLogFlags, someoneElses(0o644), nil},
		{"a file of the group that the directory gave", newLogFlags, someoneElses(0o660), func(_ *testing.T, _ *WFS, fh *FileHandle, _ *appendFiler) {
			fh.UpdateEntry(func(e *filer_pb.Entry) { e.Attributes.Gid = 21 })
		}},
		{"a file sealed by a WORM rule", newLogFlags, peerLog(func(e *filer_pb.Entry) { e.WormEnforcedAtTsNs = 1 }), nil},
		{"a file with another name", newLogFlags, peerLog(func(e *filer_pb.Entry) { e.HardLinkId, e.HardLinkCounter = []byte(appendHardLinkId), 2 }), nil},
		{"a file with inline content", newLogFlags, peerLog(func(e *filer_pb.Entry) { e.Chunks, e.Content = nil, firstRecord }), nil},
		{"a file with an object in remote storage", newLogFlags, peerLog(func(e *filer_pb.Entry) { e.RemoteEntry = &filer_pb.RemoteEntry{StorageName: "s3", RemoteSize: 14} }), nil},
		{"an encrypted object", newLogFlags, peerLog(func(e *filer_pb.Entry) { e.Chunks[0].SseType = filer_pb.SSEType_SSE_C }), nil},
		{"a file longer than its chunks", newLogFlags, peerLog(func(e *filer_pb.Entry) { e.Attributes.FileSize++ }), nil},
		{"a symlink", newLogFlags, peerLog(func(e *filer_pb.Entry) {
			e.Chunks, e.Attributes.FileMode, e.Attributes.SymlinkTarget = nil, uint32(1<<27)|0o777, "/elsewhere"
		}), nil},
		{"a directory", newLogFlags, peerLog(func(e *filer_pb.Entry) {
			e.Chunks, e.IsDirectory, e.Attributes.FileMode = nil, true, uint32(1<<31)|0o755
		}), nil},
	} {
		for with, records := range map[string][][]byte{"a record": {ownRecord}, "nothing written": nil} {
			t.Run(tc.name+", with "+with, func(t *testing.T) {
				wfs := newInvalidateTestWFS(t)
				fake := attachAppendFiler(t, wfs)
				fake.stored = proto.Clone(tc.peer).(*filer_pb.Entry)
				fh := openNewLog(t, wfs, tc.flags, records...)
				if tc.setup != nil {
					tc.setup(t, wfs, fh, fake)
				}
				made := proto.Clone(fh.GetEntry().GetEntry()).(*filer_pb.Entry)
				size := int(filer.FileSize(made))
				if code := flushNewLog(wfs, fh); code != fuse.EIO {
					t.Fatalf("flush = %v, want EIO", code)
				}
				if a, b := fh.GetEntry().GetEntry().Attributes, made.Attributes; a.Uid != b.Uid || a.Gid != b.Gid || a.FileMode != b.FileMode {
					t.Fatalf("the handle has the owner and mode of %v, want still those of %v", a, b)
				}
				if got := fake.entry(); !proto.Equal(got, tc.peer) {
					t.Fatalf("stored %v, want what was there: %v", got, tc.peer)
				}
				wantStillACreate(t, fh, size)
			})
		}
	}
}

// The file was there at the open, with a second name, and another file has this one by
// now. The handle holds what was in its file too, not only what it appended.
func TestFileThatWasThereIsNotTakenForANewFile(t *testing.T) {
	shortFilerRetry(t)
	wfs := newInvalidateTestWFS(t)
	fake := attachAppendFiler(t, wfs)
	other := peerLog(func(e *filer_pb.Entry) { e.Attributes.Inode++; e.Chunks[0].FileId = peerChunkFid })
	fake.stored = proto.Clone(other).(*filer_pb.Entry)
	fh := openNewLog(t, wfs, newLogFlags)
	linked := peerLog(func(e *filer_pb.Entry) {
		e.Attributes.Uid, e.HardLinkId, e.HardLinkCounter = 1000, []byte(appendHardLinkId), 2
	})
	fh.SetEntry(proto.Clone(linked).(*filer_pb.Entry))
	fh.setAuthoritativeBase(linked)
	writeAtEnd(t, wfs, fh, newLogFlags, ownRecord)
	if code := flushNewLog(wfs, fh); code != fuse.EIO {
		t.Fatalf("flush = %v, want EIO", code)
	}
	if got := fake.entry(); !proto.Equal(got, other) {
		t.Fatalf("stored %v, want what was there: %v", got, other)
	}
}

// The filer stores the create, its answer is lost, and another client changes the file
// before the create is sent again: it appends to it, or writes its content anew, in other
// chunks. The record is in the file already.
func TestCreateWhoseAnswerWasLostIsNotAppendedAgain(t *testing.T) {
	shortFilerRetry(t)
	for name, change := range map[string]func(fake *appendFiler){
		"appended to": peerAppends,
		"written anew": func(fake *appendFiler) {
			fake.mu.Lock()
			fake.stored.Chunks = []*filer_pb.FileChunk{{FileId: peerChunkFid, Size: uint64(len(ownRecord)), ModifiedTsNs: 2}}
			fake.mu.Unlock()
		},
	} {
		t.Run(name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			fake := attachAppendFiler(t, wfs)
			fake.stored = nil
			var changed *filer_pb.Entry
			fake.loseCreate = func() {
				change(fake)
				changed = fake.entry()
			}
			fh := openNewLog(t, wfs, newLogFlags, ownRecord)
			if code := flushNewLog(wfs, fh); code != fuse.EIO {
				t.Fatalf("flush = %v, want EIO", code)
			}
			if got := fake.entry(); !proto.Equal(got, changed) || fake.appends.Load() != 0 {
				t.Fatalf("stored %v after %d appends, want what the other client left: %v", got, fake.appends.Load(), changed)
			}
		})
	}
}

// Another program opens the new log while its flush goes over to the other client's
// file, which that program may not read.
func TestOpenWhileANewFileGoesOverToAnotherClients(t *testing.T) {
	private := peerLog(func(e *filer_pb.Entry) { e.Attributes.FileMode = 0o600 })
	setup := func(t *testing.T) (*WFS, *FileHandle, *appendFiler) {
		wfs := newInvalidateTestWFS(t)
		fake := attachAppendFiler(t, wfs)
		fake.stored = proto.Clone(private).(*filer_pb.Entry)
		fh := openNewLog(t, wfs, newLogFlags, ownRecord)
		fh.UpdateEntry(func(e *filer_pb.Entry) { e.Attributes.FileMode = 0o644 })
		return wfs, fh, fake
	}

	t.Run("the open checks once more when it is in the handle", func(t *testing.T) {
		wfs, fh, fake := setup(t)
		lookup := lookupSupplementaryGroupIDs
		t.Cleanup(func() {
			lookupSupplementaryGroupIDs = lookup
			clearSupplementaryGroupCache()
		})
		clearSupplementaryGroupCache()
		var once sync.Once
		lookupSupplementaryGroupIDs = func(uint32) ([]string, error) { // during the first check
			once.Do(func() {
				if code := flushNewLog(wfs, fh); code != fuse.OK {
					t.Errorf("flush = %v, want OK", code)
				}
			})
			return nil, nil
		}
		if _, _, code := wfs.AcquireHandle(context.Background(), fh.inode, syscall.O_RDONLY, 3000, 3000); code != fuse.EACCES {
			t.Fatalf("open = %v, want EACCES", code)
		}
		wantAppendedTo(t, fh, fake, private, len(ownRecord))
	})

	// With the map locked in turns, the flush stops at its look for other opens.
	t.Run("the handle is marked before the look for opens", func(t *testing.T) {
		marked := false
		for try := 0; try < 20 && !marked; try++ {
			wfs, fh, _ := setup(t)
			flushed := make(chan fuse.Status, 1)
			go func() { flushed <- flushNewLog(wfs, fh) }()
			for len(flushed) == 0 {
				wfs.fhMap.Lock()
				time.Sleep(200 * time.Microsecond)
				fh.entry.RLock()
				marked = marked || fh.joining.Load()%2 != 0 && fh.entry.Attributes.FileMode&0o777 == 0o644
				fh.entry.RUnlock()
				wfs.fhMap.Unlock()
			}
			if code := <-flushed; code != fuse.OK {
				t.Fatalf("flush = %v, want OK", code)
			}
		}
		if !marked {
			t.Fatal("an open after the look for opens does not wait")
		}
	})

	// The handle shows the other client's file, and goes back to the one made here.
	for _, tc := range []struct {
		name        string
		made, peers uint32
		want        fuse.Status
	}{
		{"may read the other client's file only", 0o600, 0o644, fuse.EACCES},
		{"may read the file made here only", 0o644, 0o600, fuse.OK},
	} {
		t.Run("the append is refused during the open, which "+tc.name, func(t *testing.T) {
			wfs, fh, fake := setup(t)
			fh.UpdateEntry(func(e *filer_pb.Entry) { e.Attributes.FileMode = tc.made })
			fake.stored.Attributes.FileMode = tc.peers
			opened := make(chan fuse.Status, 1)
			fake.beforeAppend = func() {
				go func() {
					_, openFh, code := wfs.AcquireHandle(context.Background(), fh.inode, syscall.O_RDONLY, 3000, 3000)
					if code == fuse.OK {
						wfs.ReleaseHandle(openFh)
					}
					opened <- code
				}()
				select {
				case code := <-opened:
					t.Errorf("open = %v before it is settled which file the handle has", code)
					opened <- code
				case <-time.After(100 * time.Millisecond):
				}
				fake.stored.Attributes.Inode++
			}
			if code := flushNewLog(wfs, fh); code == fuse.OK {
				t.Fatal("flush = OK, want an error")
			}
			if code := <-opened; code != tc.want {
				t.Fatalf("open = %v, want %v", code, tc.want)
			}
			wantStillACreate(t, fh, len(ownRecord))
		})
	}
}
