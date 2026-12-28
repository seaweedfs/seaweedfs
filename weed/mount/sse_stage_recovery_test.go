package mount

import (
	"bytes"
	"context"
	"net/http"
	"runtime"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestIncrementalSSES3PeerChangesWhileDirty(t *testing.T) {
	for _, remove := range []bool{true, false} {
		name := "replaced"
		if remove {
			name = "removed"
		}
		t.Run(name, func(t *testing.T) {
			w, _, g, fh, header, handle := openIncrementalSSES3(t)
			if _, st := w.Write(nil, &fuse.WriteIn{InHeader: header, Fh: handle, Offset: 7, Size: 1}, []byte{6}); st != fuse.OK {
				t.Fatal(st)
			}
			const key = "/b/pvc1/peer"
			g.mu.Lock()
			if remove {
				delete(g.objects, key)
			} else {
				peer := g.objects[key]
				peer.etag = "\"replaced\""
				g.objects[key] = peer
			}
			g.mu.Unlock()
			if remove {
				w.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: fh.FullPath(), Deleted: true, TsNs: 1000})
			}
			buf := make([]byte, 8)
			read := func(off uint64) fuse.Status {
				r, st := w.Read(nil, &fuse.ReadIn{InHeader: header, Fh: handle, Size: 8, Offset: off}, buf)
				if st == fuse.OK {
					defer r.Done()
				}
				return st
			}
			if st := read(64 << 10); st != fuse.Status(syscall.ESTALE) {
				t.Fatalf("vanished clean extent: %v", st)
			}
			if st := read(0); st != fuse.OK || !bytes.Equal(buf, []byte{5, 5, 5, 5, 5, 5, 5, 6}) {
				t.Fatalf("staged extent: %v", st)
			}
		})
	}
}

func TestCSISSEFirstWriteRetiresBeforeReopen(t *testing.T) {
	w, f, _, fh, in := newSSEHandle(t)
	w.option.Quota = 1
	if _, st := w.Write(nil, &in, []byte("ab")); st != fuse.Status(syscall.ENOSPC) {
		t.Fatal(st)
	}
	// The Filer stops at the comparison. An open that slipped past the
	// wait must still be told to discard its pre-rollback entry.
	observed := make(chan bool, 1)
	f.beforeRollback = func(stored *filer_pb.Entry) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		blocked := !w.waitForPendingAsyncFlush(ctx, fh.inode)
		_, _, _, draining := w.fhMap.AcquireFileHandle(w, fh.inode, stored, 0, 0)
		observed <- blocked && draining
	}
	w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
	select {
	case ok := <-observed:
		if !ok {
			t.Fatal("open admitted while rollback was in flight")
		}
	default:
		t.Fatal("missing rollback")
	}
	if _, ok := w.fhMap.FindFileHandle(fh.inode); ok {
		t.Fatal("retired handle still visible")
	}
	if _, _, _, retry := w.fhMap.acquireFileHandle(w, fh.inode, nil, 0, 0, false, fh, nil); !retry {
		t.Fatal("attached using a retired handle's metadata")
	}
	if _, _, st := w.AcquireHandle(t.Context(), fh.inode, syscall.O_RDWR, 0, 0); st == fuse.OK {
		t.Fatal("reopened deleted placeholder")
	}
}

func TestCSISSERollbackNeedsSingleOwner(t *testing.T) {
	w, f, _, fh, in := newSSEHandle(t)
	defer w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
	path, placeholder := fh.FullPath(), fh.sseCreate.entry
	called := false
	f.beforeRollback = func(*filer_pb.Entry) { called = true }
	addrs := w.option.FilerAddresses
	w.option.FilerAddresses = append(addrs, "other:8888")
	try := func() {
		t.Helper()
		if w.deleteSSEPlaceholder(path, fh.inode, placeholder) || called {
			t.Fatal("attempted a delete without a single stable Filer owner")
		}
	}
	try()
	w.option.FilerAddresses = addrs
	w.lockClient = cluster.NewLockClient(w.option.GrpcDialOption, addrs[0])
	try()
	w.lockClient.SetRing([]pb.ServerAddress{"other:8888"}, 1)
	try()
	w.lockClient.SetRing(addrs, 2)
	try()
}

// Our first upload commits late while a second one is still unconfirmed.
// The clean-extent read that notices it rebases the stage and succeeds.
func TestIncrementalSSES3ReadAfterLateCommitWithPendingUpload(t *testing.T) {
	t.Run("rebased", func(t *testing.T) { testIncrementalSSES3ReadAfterLateCommit(t, false) })
	t.Run("interrupted lookup", func(t *testing.T) { testIncrementalSSES3ReadAfterLateCommit(t, true) })
}

func testIncrementalSSES3ReadAfterLateCommit(t *testing.T, interrupt bool) {
	const key = "/b/pvc1/peer"
	w, f, g, fh, header, handle := openIncrementalSSES3(t)
	path := fh.FullPath()
	sync := func() fuse.Status { return w.Fsync(nil, &fuse.FsyncIn{InHeader: header, Fh: handle}) }
	if _, st := w.Write(nil, &fuse.WriteIn{InHeader: header, Fh: handle, Offset: 7, Size: 1}, []byte{6}); st != fuse.OK {
		t.Fatal(st)
	}
	g.mu.Lock()
	g.failPUT = http.StatusServiceUnavailable
	g.mu.Unlock()
	if sync() == fuse.OK || len(fh.sseStage.priorIDs) != 1 {
		t.Fatal("unconfirmed upload not remembered")
	}
	f.failLookup.Store(true)
	if sync() == fuse.OK || fh.sseStage.uploadID == "" {
		t.Fatal("second upload not pending")
	}
	f.failLookup.Store(false)
	g.mu.Lock()
	g.failPUT = 0
	g.mu.Unlock()
	late := f.stored(path)
	late.CommitTsNs += 10
	late.Extended[s3_constants.ExtETagKey] = []byte("late")
	late.Extended[s3_constants.MountSSES3UploadKey] = []byte(fh.sseStage.priorIDs[0])
	f.put(path, late)
	g.mu.Lock()
	obj := g.objects[key]
	obj.etag = sseCSIBaseETag(late, filer.FileSize(late))
	g.objects[key] = obj
	g.mu.Unlock()

	buf := make([]byte, 8)
	if interrupt {
		endInterrupted(t, 0)
		cancel, release := make(chan struct{}), make(chan struct{})
		defer close(release)
		f.beforeLookup = func() {
			select {
			case <-cancel:
			default:
				close(cancel)
			}
			<-release
		}
		if _, st := w.Read(cancel, &fuse.ReadIn{InHeader: header, Fh: handle, Size: 8, Offset: 64 << 10}, buf); st != fuse.EINTR {
			t.Fatalf("interrupted recovery lookup: %v, want EINTR", st)
		}
		return
	}
	r, st := w.Read(nil, &fuse.ReadIn{InHeader: header, Fh: handle, Size: 8, Offset: 64 << 10}, buf)
	if st != fuse.OK {
		t.Fatalf("clean extent after rebase: %v", st)
	}
	data, _ := r.Bytes(buf)
	r.Done()
	if !bytes.Equal(data, bytes.Repeat([]byte{5}, 8)) {
		t.Fatalf("read %v", data)
	}
	if !fh.hasDirtySSEStage() || fh.sseStage.uploadID != "" || len(fh.sseStage.priorIDs) != 0 {
		t.Fatal("rebase must keep the edit for the next flush")
	}
}

func TestCSISSERollbackHoldsShutdownDrain(t *testing.T) {
	w, f, _, _, in := newSSEHandle(t)
	w.option.Quota = 1
	if _, st := w.Write(nil, &in, []byte("ab")); st != fuse.Status(syscall.ENOSPC) {
		t.Fatal(st)
	}
	drained := make(chan struct{})
	early := true
	f.beforeRollback = func(*filer_pb.Entry) {
		go func() {
			w.WaitForAsyncFlush()
			close(drained)
		}()
		// Wait until shutdown has closed admission, so an unscheduled
		// waiter cannot make the blocked-drain assertion pass.
		deadline := time.Now().Add(5 * time.Second)
		for {
			w.pendingAsyncFlushMu.Lock()
			closed := w.sseRollbackClosed
			w.pendingAsyncFlushMu.Unlock()
			if closed {
				break
			}
			if time.Now().After(deadline) {
				t.Error("shutdown never reached the drain")
				return
			}
			runtime.Gosched()
		}
		select {
		case <-drained:
		case <-time.After(100 * time.Millisecond):
			early = false
		}
	}
	w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
	if early {
		t.Fatal("shutdown drain did not wait for the rollback")
	}
	select {
	case <-drained:
	case <-time.After(5 * time.Second):
		t.Fatal("drain still waiting after the rollback")
	}
}

// An edit that fails on an unreachable owner keeps the stage. A later write
// past it must not let fsync publish zeros in its place.
func TestIncrementalSSES3FailedEditBlocksLaterWrites(t *testing.T) {
	const key, size = "/b/pvc1/peer", 128 << 10
	w, f, g, fh, header, handle := openIncrementalSSES3(t)
	path := fh.FullPath()
	write := func(off uint64, data []byte) fuse.Status {
		_, st := w.Write(nil, &fuse.WriteIn{InHeader: header, Fh: handle, Offset: off, Size: uint32(len(data))}, data)
		return st
	}
	sync := func() fuse.Status { return w.Fsync(nil, &fuse.FsyncIn{InHeader: header, Fh: handle}) }
	if st := write(size, []byte("abc")); st != fuse.OK {
		t.Fatal(st)
	}
	g.mu.Lock()
	g.failPUT = http.StatusServiceUnavailable
	g.mu.Unlock()
	if sync() == fuse.OK || len(fh.sseStage.priorIDs) != 1 {
		t.Fatal("unconfirmed upload not remembered")
	}
	g.mu.Lock()
	g.failPUT = 0
	g.mu.Unlock()
	// The append commits after fsync reported the failure.
	late := f.stored(path)
	late.CommitTsNs += 10
	late.Attributes.FileSize = size + 3
	late.Extended[s3_constants.ExtETagKey] = []byte("late")
	late.Extended[s3_constants.MountSSES3UploadKey] = []byte(fh.sseStage.priorIDs[0])
	f.put(path, late)
	g.mu.Lock()
	obj := g.objects[key]
	obj.ciphertext = g.cryptCTR(obj.iv, append(bytes.Repeat([]byte{5}, size), "abc"...))
	obj.etag = sseCSIBaseETag(late, size+3)
	g.objects[key] = obj
	g.mu.Unlock()

	f.failLookup.Store(true)
	if st := write(size-1, []byte("12345678")); st == fuse.OK {
		t.Fatal("edit against the replaced revision succeeded without the owner")
	}
	f.failLookup.Store(false)
	if st := write(size+7, []byte{9}); st != fuse.EIO {
		t.Fatalf("write past the failed edit = %v, want EIO", st)
	}
	if st := sync(); st != fuse.EIO {
		t.Fatalf("fsync before the failed edit is retried = %v, want EIO", st)
	}
	if st := write(size-1, []byte("12345678")); st != fuse.OK {
		t.Fatalf("retried edit: %v", st)
	}
	if st := write(size+7, []byte{9}); st != fuse.OK {
		t.Fatalf("write after the retry: %v", st)
	}
	buf := make([]byte, 10)
	if n, _, err := fh.readFromChunksWithContext(context.Background(), buf, size-1); err != nil || string(buf[:n]) != "12345678\x09" {
		t.Fatalf("staged %q, %v", buf[:n], err)
	}
}

func TestCSISSEInterruptedWriteBlocksOtherRanges(t *testing.T) {
	w, _, g, fh, in := newSSEHandle(t)
	if _, st := w.Write(nil, &in, []byte("abc")); st != fuse.OK {
		t.Fatal(st)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if st := w.stageCSIEncryptedWrite(ctx, fh, 3, []byte("def"), false); st != fuse.EINTR {
		t.Fatal(st)
	}
	in.Offset = 6
	if _, st := w.Write(nil, &in, []byte("g")); st != fuse.EIO {
		t.Fatalf("write past the interrupted one = %v, want EIO", st)
	}
	if st := w.resizeCSIEncryptedFile(context.Background(), fh, 4); st != fuse.EIO {
		t.Fatalf("resize keeping the interrupted range = %v, want EIO", st)
	}
	// Truncating below the interrupted write abandons it.
	if st := w.resizeCSIEncryptedFile(context.Background(), fh, 3); st != fuse.OK {
		t.Fatalf("resize below the interrupted range: %v", st)
	}
	if data, ok := g.decrypted("/b/pvc1/stage"); !ok || string(data) != "abc" {
		t.Fatalf("published %q", data)
	}
}

func TestIncrementalSSES3RenameDuringRangeRead(t *testing.T) {
	w, _, g, fh, header, handle := openIncrementalSSES3(t)
	const eof = 128 << 10
	if _, st := w.Write(nil, &fuse.WriteIn{InHeader: header, Fh: handle, Offset: eof, Size: 1}, []byte{6}); st != fuse.OK {
		t.Fatal(st)
	}
	const old = "/b/pvc1/peer"
	g.blockKey, g.block, g.blockHit = old, make(chan struct{}), make(chan struct{}, 1)
	release := sync.OnceFunc(func() { close(g.block) })
	defer release()
	buf := make([]byte, eof+1)
	read := make(chan fuse.Status, 1)
	go func() {
		r, st := w.Read(nil, &fuse.ReadIn{InHeader: header, Fh: handle, Size: uint32(len(buf))}, buf)
		if st == fuse.OK {
			r.Done()
		}
		read <- st
	}()
	select {
	case <-g.blockHit:
	case <-time.After(5 * time.Second):
		t.Fatal("missing GET at original name")
	}
	g.mu.Lock()
	g.objects["/b/pvc1/moved"] = g.objects[old]
	delete(g.objects, old)
	g.mu.Unlock()
	go w.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: fh.FullPath(), RenamedTo: "/buckets/b/pvc1/moved", TsNs: 100})
	// Queue the rename ahead of the read's lock upgrade. A second shared
	// lock can only be refused once the exclusive waiter is in line.
	deadline := time.Now().Add(5 * time.Second)
	for {
		l, ok := w.fhLockTable.TryAcquireLock("probe", fh.fh, util.SharedLock)
		if !ok {
			break
		}
		w.fhLockTable.ReleaseLock(fh.fh, l)
		if time.Now().After(deadline) {
			t.Fatal("rename was not queued")
		}
		runtime.Gosched()
	}
	release()
	if st := <-read; st != fuse.OK || !bytes.Equal(buf, append(bytes.Repeat([]byte{5}, eof), 6)) || g.getCalls.Load() != 2 {
		t.Fatalf("read across rename: %v, GETs %d", st, g.getCalls.Load())
	}
}

func TestCSISSEInterruptedAppendPastLimitHoldsNothing(t *testing.T) {
	w, _, _, fh, in := newSSEHandle(t)
	in.Offset = maxCSIEncryptedFileBytes - 1
	if _, st := w.Write(nil, &in, []byte("z")); st != fuse.OK {
		t.Fatal(st)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if st := w.stageCSIEncryptedWrite(ctx, fh, 0, []byte("a"), true); st != fuse.EINTR {
		t.Fatal(st)
	}
	in.Offset = 0
	if _, st := w.Write(nil, &in, []byte("a")); st != fuse.OK {
		t.Fatalf("write after an append that could never land = %v", st)
	}
}

func TestCSISSELateReleaseAfterDrain(t *testing.T) {
	w, f, _, fh, in := newSSEHandle(t)
	path := fh.FullPath()
	w.option.Quota = 1
	if _, st := w.Write(nil, &in, []byte("ab")); st != fuse.Status(syscall.ENOSPC) {
		t.Fatal(st)
	}
	w.WaitForAsyncFlush()
	f.beforeRollback = func(*filer_pb.Entry) { t.Error("rollback started after shutdown") }
	w.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: in.Fh})
	if _, ok := w.fhMap.FindFileHandle(fh.inode); ok || f.stored(path) == nil {
		t.Fatal("late release must close the handle and leave the placeholder")
	}
}

func TestCSISSEFinalReleaseDuringRename(t *testing.T) {
	w, f, _, fh, in := newSSEHandle(t)
	old := fh.FullPath()
	w.option.Quota = 1
	if _, st := w.Write(nil, &in, []byte("ab")); st != fuse.Status(syscall.ENOSPC) {
		t.Fatal(st)
	}
	f.beforeRename = func() { w.ReleaseHandle(FileHandleId(in.Fh)) }
	if st := renameWithFlags(w, 1, "stage", "renamed", 0); st != fuse.OK {
		t.Fatal(st)
	}
	if f.stored(old) != nil || f.stored("/buckets/b/pvc1/renamed") != nil || f.deletes != 1 {
		t.Fatal("final release did not retire the moved placeholder")
	}
}

func TestIncrementalSSES3StalePreparation(t *testing.T) {
	w, f, g, fh, header, handle := openIncrementalSSES3(t)
	in := &fuse.WriteIn{InHeader: header, Fh: handle, Offset: 7, Size: 1}
	if _, st := w.Write(nil, in, []byte{6}); st != fuse.OK {
		t.Fatal(st)
	}
	fh.sseStage.partial.rebased = true // force full preparation
	peer := f.stored(fh.FullPath())
	peer.CommitTsNs++
	peer.Extended[s3_constants.ExtETagKey] = []byte("other")
	f.put(fh.FullPath(), peer)
	g.mu.Lock()
	obj := g.objects["/b/pvc1/peer"]
	obj.etag = "\"other\""
	g.objects["/b/pvc1/peer"] = obj
	g.mu.Unlock()
	if st := w.Fsync(nil, &fuse.FsyncIn{InHeader: header, Fh: handle}); st != fuse.Status(syscall.ESTALE) || fh.sseStage != nil || g.postCalls.Load() != 0 {
		t.Fatalf("stale preparation: %v, stage kept=%t", st, fh.sseStage != nil)
	}
	if _, st := w.Write(nil, in, []byte{9}); st != fuse.Status(syscall.ESTALE) {
		t.Fatal(st)
	}
}

func TestIncrementalSSES3ReadConflictDoesNotCacheOwner(t *testing.T) {
	w, f, _, fh, header, handle := openIncrementalSSES3(t)
	if _, st := w.Write(nil, &fuse.WriteIn{InHeader: header, Fh: handle, Offset: 128 << 10, Size: 1}, []byte{7}); st != fuse.OK {
		t.Fatal(st)
	}
	stage := fh.sseStage
	stage.uploadID = "unconfirmed"
	peer := f.stored(fh.FullPath())
	peer.CommitTsNs++
	peer.Extended[s3_constants.ExtETagKey] = []byte("peer")
	f.put(fh.FullPath(), peer)
	if st := w.recoverCSIReadLocked(t.Context(), fh, stage); st != fuse.Status(syscall.ESTALE) || stage.owner != nil {
		t.Fatalf("read recovery: %v, stale snapshot retained=%t", st, stage.owner != nil)
	}
}
