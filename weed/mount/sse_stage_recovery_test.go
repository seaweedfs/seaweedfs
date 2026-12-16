package mount

import (
	"bytes"
	"context"
	"net/http"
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
