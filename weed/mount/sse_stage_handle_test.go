package mount

import (
	"context"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
	"sync"
	"syscall"
	"testing"
)

func newSSEHandle(t *testing.T) (*WFS, *csiSSETestFiler, *fakeSSES3Gateway, *FileHandle, fuse.WriteIn) {
	t.Helper()
	w, f, g := newCSISSES3TestMount(t)
	var out fuse.CreateOut
	if code := w.Create(nil, createIn(syscall.O_CREAT|syscall.O_RDWR), "stage", &out); code != fuse.OK {
		t.Fatal(code)
	}
	in := fuse.WriteIn{InHeader: fuse.InHeader{NodeId: out.NodeId}, Fh: out.Fh}
	return w, f, g, w.GetHandle(FileHandleId(out.Fh)), in
}

func TestCSISSEStageHandle(t *testing.T) {
	w, f, _, fh, in := newSSEHandle(t)
	path := fh.FullPath()
	fh.entry.Entry.Attributes.FileMode |= 06000
	in.WriteFlags = fuse.WRITE_KILL_SUIDGID
	if _, code := w.Write(nil, &in, []byte("abc")); code != fuse.OK {
		t.Fatal(code)
	}
	if fh.entry.Entry.Attributes.FileMode&06000 != 0 {
		t.Error("set-id bits retained")
	}
	if fh.handoverBlocker() == "" {
		t.Error("stage can cross handover")
	}
	for whence, want := range map[uint32]uint64{SEEK_DATA: 0, SEEK_HOLE: 3} {
		var out fuse.LseekOut
		if code := w.Lseek(nil, &fuse.LseekIn{Fh: in.Fh, Whence: whence}, &out); code != fuse.OK || out.Offset != want {
			t.Errorf("seek %d: %v %d", whence, code, out.Offset)
		}
	}
	stage := fh.sseStage
	fh.sseStage = nil
	fh.sseWriteErr = fuse.EIO
	if fh.handoverBlocker() == "" {
		t.Error("failed sequence can cross handover")
	}
	fh.sseWriteErr = fuse.OK
	fh.sseStage = stage
	peer := f.stored(path)
	peer.Attributes.FileMode = 0604
	peer.CommitTsNs++
	w.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: path, Entry: peer, TsNs: 10001})
	if a := fh.entry.Entry.Attributes; a.FileMode != 0604 || a.FileSize != 3 {
		t.Error("peer metadata and staged size not preserved")
	}
	ack := proto.Clone(peer).(*filer_pb.Entry)
	ack.Attributes.FileMode = 0600
	w.retainAcknowledgedAttributes(fh.inode, ack, ack.CommitTsNs, func(live, acked *filer_pb.Entry) { live.Attributes.FileMode = acked.Attributes.FileMode })
	if fh.entry.Entry.Attributes.FileMode != 0600 {
		t.Error("acknowledged chmod lost")
	}
	peer.Attributes.Inode++
	_, _, detached := w.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: path, Entry: peer, TsNs: 10002})
	if !detached || !fh.isDeleted || !fh.hasDirtySSEStage() {
		t.Fatal("replacement must detach name but preserve open data")
	}
}

func TestCSISSEStageSparseAndQuota(t *testing.T) {
	w, f, g, fh, in := newSSEHandle(t)
	base := f.stored(fh.FullPath())
	base.Extended = nil
	base.Chunks = nil
	base.Attributes.Md5 = nil
	base.Attributes.FileSize = 64
	f.put(fh.FullPath(), base)
	if got := sseCSIBaseETag(base, 64); got != "\"\"" {
		t.Errorf("all-hole validator %s", got)
	}
	w.option.Quota = 1
	in.Offset = 66
	if _, code := w.Write(nil, &in, []byte("abc")); code != fuse.Status(syscall.ENOSPC) || g.getCalls.Load() != 0 {
		t.Errorf("quota: %v, GETs %d", code, g.getCalls.Load())
	}
}

func TestCSISSEStageInterruptedWriteIsRetryable(t *testing.T) {
	w, _, _, fh, in := newSSEHandle(t)
	if _, code := w.Write(nil, &in, []byte("abc")); code != fuse.OK {
		t.Fatal(code)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if code := w.stageCSIEncryptedWrite(ctx, fh, 3, []byte("def"), false); code != fuse.EINTR {
		t.Fatalf("interrupted write = %v", code)
	}
	in.Offset = 3
	if _, code := w.Write(nil, &in, []byte("def")); code != fuse.OK {
		t.Fatalf("retried write = %v", code)
	}
	buf := make([]byte, 8)
	n, _, err := fh.readFromChunksWithContext(context.Background(), buf, 0)
	if err != nil || string(buf[:n]) != "abcdef" {
		t.Fatalf("staged bytes %q, %v", buf[:n], err)
	}
}

func TestCSISSEStagePeerMetadataKeepsPrivilegesCleared(t *testing.T) {
	w, f, _, fh, in := newSSEHandle(t)
	path := fh.FullPath()
	if _, code := w.Write(nil, &in, []byte("abc")); code != fuse.OK {
		t.Fatal(code)
	}
	peer := f.stored(path)
	peer.Attributes.FileMode |= 06000
	if peer.Extended == nil {
		peer.Extended = map[string][]byte{}
	}
	peer.Extended["xattr-security.capability"] = []byte{1}
	peer.CommitTsNs++
	w.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: path, Entry: peer, TsNs: 10001})
	live := fh.entry.Entry
	if live.Attributes.FileMode&06000 != 0 || live.Extended["xattr-security.capability"] != nil || live.Attributes.FileSize != 3 {
		t.Errorf("live entry mode %o, capability %v, size %d", live.Attributes.FileMode, live.Extended["xattr-security.capability"] != nil, live.Attributes.FileSize)
	}
	if fh.sseStage.base.Attributes.FileMode&06000 != 06000 {
		t.Error("stage base must keep the stored mode for the conditional publish")
	}
}

// A clean stage does not serve reads, so a peer chmod keeps the committed size.
func TestCSISSEStagePeerMetadataKeepsCommittedSizeOfCleanStage(t *testing.T) {
	w, f, _, fh, in := newSSEHandle(t)
	path := fh.FullPath()
	if _, code := w.Write(nil, &in, []byte("abc")); code != fuse.OK {
		t.Fatal(code)
	}
	fh.sseStage.dirty = false
	peer := f.stored(path)
	committed := filer.FileSize(peer)
	peer.Attributes.FileMode ^= 0o004
	peer.CommitTsNs++
	w.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: path, Entry: peer, TsNs: 10001})
	if got := fh.entry.Entry.Attributes.FileSize; got != committed {
		t.Errorf("live size %d, want the committed %d", got, committed)
	}
}

func TestCSISSEStageOlderAckKeepsNewerPeerMode(t *testing.T) {
	for _, peerFirst := range []bool{false, true} {
		w, f, _, fh, in := newSSEHandle(t)
		path := fh.FullPath()
		// The stage begins from mtime 50, which the peer keeps: only the
		// acknowledged change undoes the write's mtime.
		f.mu.Lock()
		f.entries[path].Attributes.Mtime, f.entries[path].Attributes.MtimeNs = 50, 0
		f.mu.Unlock()
		if _, code := w.Write(nil, &in, []byte("abc")); code != fuse.OK {
			t.Fatal(code)
		}
		ack := f.stored(path)
		ack.Attributes.FileMode, ack.Attributes.Mtime, ack.Attributes.MtimeNs = 0600, 50, 0
		ack.CommitTsNs++
		peer := proto.Clone(ack).(*filer_pb.Entry)
		peer.Attributes.FileMode = 0604
		peer.CommitTsNs++
		setattr := &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{Valid: fuse.FATTR_MODE | fuse.FATTR_MTIME, Mode: 0600, Mtime: 50}}
		retain := func() {
			w.retainAcknowledgedAttributes(fh.inode, ack, ack.CommitTsNs, func(live, acked *filer_pb.Entry) { retainSetAttr(setattr, live, acked) })
		}
		if !peerFirst {
			retain()
		}
		w.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: path, Entry: peer, TsNs: 10001})
		if peerFirst {
			retain()
		}
		if a := fh.entry.Entry.Attributes; a.FileMode&07777 != 0604 || a.Mtime != 50 {
			t.Errorf("peer first %v: mode %o mtime %d, want the newer peer mode 604 and the acknowledged mtime 50", peerFirst, a.FileMode&07777, a.Mtime)
		}
	}
}

func TestCSISSEStageAckRevision(t *testing.T) {
	chmod := func(e *filer_pb.Entry) fuse.Status { e.Attributes.FileMode = 0600; return fuse.OK }
	keep := func(live, acked *filer_pb.Entry) { live.Attributes.FileMode = acked.Attributes.FileMode }
	t.Run("staged before the commit", func(t *testing.T) {
		w, f, _, fh, in := newSSEHandle(t)
		path := fh.FullPath()
		if _, code := w.Write(nil, &in, []byte("abc")); code != fuse.OK {
			t.Fatal(code)
		}
		if _, code := w.saveEntryAttributes(context.Background(), path, f.stored(path), 0, chmod, keep); code != fuse.OK {
			t.Fatal(code)
		}
		if got, want := fh.sseStage.base.CommitTsNs, f.stored(path).CommitTsNs; got != want {
			t.Errorf("stage base revision %d, want the stored %d", got, want)
		}
		if fh.entry.Entry.Attributes.FileMode != 0600 {
			t.Error("acknowledged chmod lost")
		}
	})
	t.Run("staged after the commit", func(t *testing.T) {
		w, f, _, fh, in := newSSEHandle(t)
		path := fh.FullPath()
		f.afterUpdate = func() {
			f.afterUpdate = nil
			if _, code := w.Write(nil, &in, []byte("abc")); code != fuse.OK {
				t.Error(code)
			}
		}
		if _, code := w.saveEntryAttributes(context.Background(), path, f.stored(path), 0, chmod, keep); code != fuse.OK {
			t.Fatal(code)
		}
		if fh.sseStage == nil {
			t.Fatal("no stage")
		}
		if fh.entry.Entry.Attributes.FileMode != 0600 {
			t.Error("acknowledged chmod lost")
		}
	})
}

func TestCSISSEStageWriteAfterAckedCommitKeepsItsMtime(t *testing.T) {
	utimens := &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{Valid: fuse.FATTR_MTIME, Mtime: 50}}
	keep := func(live, acked *filer_pb.Entry) { retainSetAttr(utimens, live, acked) }
	ackAndPeer := func(f *csiSSETestFiler, fh *FileHandle) (ack, peer *filer_pb.Entry) {
		ack = f.stored(fh.FullPath())
		ack.Attributes.Mtime, ack.Attributes.MtimeNs = 50, 0
		ack.CommitTsNs++
		peer = proto.Clone(ack).(*filer_pb.Entry)
		peer.Attributes.FileMode = 0604
		peer.CommitTsNs++
		return ack, peer
	}
	check := func(t *testing.T, fh *FileHandle) {
		if a := fh.GetEntry().Attributes; a.Mtime == 50 {
			t.Errorf("mtime %d.%d: the late acknowledgment undid a later write's mtime", a.Mtime, a.MtimeNs)
		}
	}
	t.Run("write after a newer peer revision reached the stage", func(t *testing.T) {
		w, f, _, fh, in := newSSEHandle(t)
		if _, code := w.Write(nil, &in, []byte("abc")); code != fuse.OK {
			t.Fatal(code)
		}
		ack, peer := ackAndPeer(f, fh)
		w.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: fh.FullPath(), Entry: peer, TsNs: 10001})
		in.Offset = 3
		if _, code := w.Write(nil, &in, []byte("d")); code != fuse.OK {
			t.Fatal(code)
		}
		w.retainAcknowledgedAttributes(fh.inode, ack, ack.CommitTsNs, keep)
		check(t, fh)
	})
	t.Run("stage begun from a newer revision", func(t *testing.T) {
		w, f, _, fh, in := newSSEHandle(t)
		ack, peer := ackAndPeer(f, fh)
		f.put(fh.FullPath(), peer)
		if _, code := w.Write(nil, &in, []byte("abc")); code != fuse.OK {
			t.Fatal(code)
		}
		w.retainAcknowledgedAttributes(fh.inode, ack, ack.CommitTsNs, keep)
		check(t, fh)
	})
	t.Run("stage begun from the acknowledged revision", func(t *testing.T) {
		w, f, _, fh, in := newSSEHandle(t)
		f.afterUpdate = func() {
			f.afterUpdate = nil
			if _, code := w.Write(nil, &in, []byte("abc")); code != fuse.OK {
				t.Error(code)
			}
		}
		setMtime := func(e *filer_pb.Entry) fuse.Status { e.Attributes.Mtime, e.Attributes.MtimeNs = 50, 0; return fuse.OK }
		if _, code := w.saveEntryAttributes(context.Background(), fh.FullPath(), f.stored(fh.FullPath()), 0, setMtime, keep); code != fuse.OK {
			t.Fatal(code)
		}
		if fh.sseStage == nil {
			t.Fatal("no stage")
		}
		check(t, fh)
	})
}

func TestCSISSEStageFallocate(t *testing.T) {
	w, _, _, fh, in := newSSEHandle(t)
	if _, code := w.Write(nil, &in, []byte("abc")); code != fuse.OK {
		t.Fatal(code)
	}
	if code := w.Fallocate(nil, &fuse.FallocateIn{Fh: in.Fh, Length: 100}); code != fuse.ENOTSUP {
		t.Errorf("staged growth = %v, want ENOTSUP", code)
	}
	if code := w.Fallocate(nil, &fuse.FallocateIn{Fh: in.Fh, Length: 100, Mode: FALLOC_FL_KEEP_SIZE}); code != fuse.OK {
		t.Errorf("KEEP_SIZE = %v", code)
	}
	if code := w.Fallocate(nil, &fuse.FallocateIn{Fh: in.Fh, Length: 3}); code != fuse.OK {
		t.Errorf("in-size allocation = %v, want OK", code)
	}
	if fh.dirtyMetadata.Load() || fh.GetEntry().Attributes.FileSize != 3 || fh.sseStage.data.size != 3 {
		t.Fatal("fallocate changed the staged size or dirtied metadata")
	}
	in.Offset = 3
	if _, code := w.Write(nil, &in, []byte("def")); code != fuse.OK {
		t.Fatalf("write after fallocate = %v", code)
	}
	if size := fh.entry.Entry.Attributes.FileSize; size != 6 {
		t.Errorf("size %d, want 6", size)
	}
}

func TestCSISSEConditionalUpdateFixture(t *testing.T) {
	_, f, _, fh, _ := newSSEHandle(t)
	p := fh.FullPath()
	dir, _ := p.DirAndName()
	old := f.stored(p)
	next := proto.Clone(old).(*filer_pb.Entry)
	next.Attributes.FileMode ^= 0100
	req := &filer_pb.UpdateEntryRequest{Directory: dir, Entry: next, Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: old}}}}
	resp, err := f.UpdateEntry(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	got := f.stored(p)
	if got.CommitTsNs <= old.CommitTsNs || !proto.Equal(resp.MetadataEvent.EventNotification.NewEntry, got) {
		t.Fatal("missing acknowledged revision")
	}
	if _, err = f.UpdateEntry(t.Context(), req); err == nil || !proto.Equal(f.stored(p), got) {
		t.Fatal("stale update accepted")
	}
}

func TestCSISSEStagePeerUtimens(t *testing.T) {
	for _, peerFirst := range []bool{false, true} {
		w, f, _, fh, in := newSSEHandle(t)
		path := fh.FullPath()
		if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK {
			t.Fatal(st)
		}
		ack := f.stored(path)
		ack.Attributes.Mtime, ack.Attributes.MtimeNs = 50, 12
		ack.CommitTsNs++
		peer := proto.Clone(ack).(*filer_pb.Entry)
		peer.Attributes.Mtime, peer.Attributes.MtimeNs = 60, 34
		peer.CommitTsNs++
		retain := func() {
			w.retainAcknowledgedAttributes(fh.inode, ack, ack.CommitTsNs, func(live, acked *filer_pb.Entry) {
				live.Attributes.Mtime, live.Attributes.MtimeNs = acked.Attributes.Mtime, acked.Attributes.MtimeNs
			})
		}
		if !peerFirst {
			retain()
		}
		w.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: path, Entry: peer, TsNs: 10001})
		if peerFirst {
			retain()
		}
		if a := fh.GetEntry().Attributes; a.Mtime != 60 || a.MtimeNs != 34 || a.FileSize != 3 {
			t.Fatalf("peer first=%v mtime=%d.%d size=%d", peerFirst, a.Mtime, a.MtimeNs, a.FileSize)
		}
	}
}

func TestCSIWritePathFollowsPeerMove(t *testing.T) {
	w, _, _, fh, _ := newSSEHandle(t)
	oldPath := fh.FullPath()
	newPath := oldPath + "-moved"
	held := w.fhLockTable.AcquireLock("test", fh.fh, util.ExclusiveLock)
	releaseHeld := sync.OnceFunc(func() { w.fhLockTable.ReleaseLock(fh.fh, held) })
	locked := make(chan func(), 1)
	var release func()
	t.Cleanup(func() {
		releaseHeld()
		if release == nil {
			release = <-locked
		}
		release()
	})
	go func() {
		unlock, st := w.lockCSIWritePath(fh)
		if st != fuse.OK {
			t.Error(st)
			unlock = func() {}
		}
		locked <- unlock
	}()
	waitForHandleLockWaiter(t, "lockCSIWritePath")
	w.inodeToPath.MovePath(oldPath, newPath, 0)
	releaseHeld()
	release = sync.OnceFunc(<-locked)

	renamed := make(chan struct{})
	go func() {
		w.lockDirRename(newPath)()
		close(renamed)
	}()
	waitForHandleLockWaiter(t, "lockDirRename")
	select {
	case <-renamed:
		t.Fatal("a rename of the new name did not wait for the writer")
	default:
	}
	release()
	<-renamed
}

// An acknowledged utimens the handle still shows survives the publication of
// writes staged before it. A later write or a peer's mtime supersedes it.
func TestCSISSEStagePublishesAcknowledgedMtime(t *testing.T) {
	for _, after := range []string{"none", "write", "peer"} {
		t.Run(after, func(t *testing.T) {
			w, f, _, fh, in := newSSEHandle(t)
			path := fh.FullPath()
			if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK {
				t.Fatal(st)
			}
			setattr := &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{Valid: fuse.FATTR_MTIME, Mtime: 50, Mtimensec: 12}}
			utimens := func(e *filer_pb.Entry) fuse.Status { e.Attributes.Mtime, e.Attributes.MtimeNs = 50, 12; return fuse.OK }
			keep := func(live, acked *filer_pb.Entry) { retainSetAttr(setattr, live, acked) }
			if _, st := w.saveEntryAttributes(context.Background(), path, f.stored(path), 0, utimens, keep); st != fuse.OK {
				t.Fatal(st)
			}
			switch after {
			case "write":
				in.Offset = 3
				if _, st := w.Write(nil, &in, []byte("d")); st != fuse.OK {
					t.Fatal(st)
				}
			case "peer":
				peer := f.stored(path)
				peer.Attributes.Mtime, peer.Attributes.MtimeNs = 60, 34
				peer.CommitTsNs++
				f.put(path, peer)
				w.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: path, Entry: peer, TsNs: 10001})
			}
			if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: in.InHeader, Fh: in.Fh}); st != fuse.OK {
				t.Fatal(st)
			}
			a := f.stored(path).Attributes
			size := uint64(3)
			if after == "write" {
				size = 4
			}
			if kept := a.Mtime == 50 && a.MtimeNs == 12; kept != (after == "none") || a.FileSize != size {
				t.Fatalf("stored size %d mtime %d.%d", a.FileSize, a.Mtime, a.MtimeNs)
			}
		})
	}
}
