//go:build !freebsd

package mount

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/chunk_cache"
)

const remoteReadData = "0123456789abcdefghijABCDEFGHIJ9876543210"

type concurrentCacheFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	beforeReply func()
}

func (s *concurrentCacheFiler) CacheRemoteObjectToLocalCluster(ctx context.Context, req *filer_pb.CacheRemoteObjectToLocalClusterRequest) (*filer_pb.CacheRemoteObjectToLocalClusterResponse, error) {
	s.beforeReply()
	return &filer_pb.CacheRemoteObjectToLocalClusterResponse{LogTsNs: 1, Entry: &filer_pb.Entry{
		Name:       req.Name,
		Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(remoteReadData))},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: uint64(len(remoteReadData))}},
	}}, nil
}

func openRemoteReadHandle(t *testing.T, beforeReply func()) *FileHandle {
	t.Helper()
	wfs := newInvalidateTestWFS(t)
	wfs.option.ConcurrentWriters = 1
	wfs.concurrentWriters = util.NewLimitedConcurrentExecutor(1)
	wfs.option.CacheDirForWrite = t.TempDir()
	wfs.chunkCache = chunk_cache.NewTieredChunkCache(2, t.TempDir(), 0, 1, nil)
	t.Cleanup(wfs.chunkCache.Shutdown)
	wfs.inodeToPath.Lookup("/dir", 1, true, false, 0, false)
	inode := wfs.inodeToPath.Lookup("/dir/file", 1, false, false, 0, false)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, &filer_pb.Entry{
		Name:        "file",
		Attributes:  &filer_pb.FuseAttributes{FileSize: uint64(len(remoteReadData))},
		RemoteEntry: &filer_pb.RemoteEntry{RemoteSize: int64(len(remoteReadData))},
	}, 0, 0)
	startProxyFiler(t, wfs, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Protecting only the pointer load would let SetEntry close the group
		// here, even if the in-flight read still returned the right bytes.
		if fh.entryLock.TryLock() {
			fh.entryLock.Unlock()
			t.Error("chunk group not pinned during fetch")
		}
		_, _ = w.Write([]byte(remoteReadData))
	}), &concurrentCacheFiler{beforeReply: beforeReply})
	t.Cleanup(func() { pb.InvalidateGrpcConnection(wfs.option.FilerAddresses[0].ToGrpcAddress()) })
	t.Cleanup(fh.ReleaseHandle)
	return fh
}

func readRemoteRange(t *testing.T, fh *FileHandle, off int) {
	t.Helper()
	buf := make([]byte, 20)
	result, code := fh.wfs.Read(nil, &fuse.ReadIn{
		InHeader: fuse.InHeader{NodeId: fh.inode},
		Fh:       uint64(fh.fh),
		Offset:   uint64(off),
		Size:     uint32(len(buf)),
	}, buf)
	if code != fuse.OK {
		t.Errorf("Read at %d: %v", off, code)
		return
	}
	defer result.Done()
	got, status := result.Bytes(buf)
	if want := remoteReadData[off : off+len(buf)]; status != fuse.OK || string(got) != want {
		t.Errorf("Read at %d returned %q, %v; want %q, OK", off, got, status, want)
	}
}

// Both readers see a remote-only file before either can install the chunk.
func TestConcurrentRemoteReads(t *testing.T) {
	downloads := make(chan struct{})
	fh := openRemoteReadHandle(t, func() {
		select {
		case downloads <- struct{}{}:
		case <-downloads:
		case <-time.After(10 * time.Second):
			t.Error("second cache request never arrived")
		}
	})
	var reads sync.WaitGroup
	reads.Go(func() { readRemoteRange(t, fh, 0) })
	reads.Go(func() { readRemoteRange(t, fh, 20) })
	reads.Wait()
}

// Let other operations look up the entry as the first reply returns. Later
// readers can still be building their cache requests during the install.
func TestRemoteReadSharedHandle(t *testing.T) {
	started := make(chan struct{})
	fh := openRemoteReadHandle(t, sync.OnceFunc(func() { close(started) }))
	wfs := fh.wfs
	inode := wfs.inodeToPath.Lookup("/dir/out", 1, false, false, 0, false)
	dst, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, &filer_pb.Entry{Name: "out", Attributes: &filer_pb.FuseAttributes{}}, 0, 0)
	defer dst.ReleaseHandle()
	wfs.copyBufferPool.New = func() any { return make([]byte, 1024) }
	var reads sync.WaitGroup
	reads.Go(func() { readRemoteRange(t, fh, 0) })
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("no cache request")
	}
	for i := range 8 {
		reads.Go(func() { readRemoteRange(t, fh, i*2) })
	}
	// A zero-length copy checks the source without changing the destination.
	for range 128 {
		if n, code := wfs.CopyFileRange(nil, &fuse.CopyFileRangeIn{FhIn: uint64(fh.fh), FhOut: uint64(dst.fh)}); code != fuse.OK || n != 0 {
			t.Errorf("copy: %d, %v", n, code)
			break
		}
		if n, code := lseek(wfs, fh, 1, SEEK_DATA); code != fuse.OK || n != 1 {
			t.Errorf("seek: %d, %v", n, code)
			break
		}
	}
	reads.Wait()
}

func TestRemoteReadDuringUpload(t *testing.T) {
	reply := make(chan struct{})
	fh := openRemoteReadHandle(t, func() { close(reply) })
	// Complete a full page upload as the read installs the cached entry.
	save := &flakySave{onCall: func() {
		select {
		case <-reply:
		case <-time.After(10 * time.Second):
			t.Error("no cache request")
		}
	}}
	fh.dirtyPages.randomWriter.(*ChunkedDirtyPages).saveDataAsChunk = save.saveDataAsChunk
	in := &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: fh.inode}, Fh: uint64(fh.fh), Offset: 1024, Size: 1024}
	if n, code := fh.wfs.Write(nil, in, make([]byte, in.Size)); code != fuse.OK || n != in.Size {
		t.Fatalf("write: %d, %v", n, code)
	}
	readRemoteRange(t, fh, 0)
	if err := fh.dirtyPages.FlushData(); err != nil || save.calls != 1 {
		t.Fatalf("flush: %v, uploads: %d", err, save.calls)
	}
}

// At the minimum readRetryTime, RetryOnError can return without calling
// the filer. There is no reply to install on the handle, and no bytes to
// read.
func TestRemoteReadWithoutCacheAttempt(t *testing.T) {
	fh := openRemoteReadHandle(t, func() { t.Error("unexpected cache request") })
	prev := util.RetryWaitTime
	util.RetryWaitTime = time.Second
	defer func() { util.RetryWaitTime = prev }()
	var reads sync.WaitGroup
	for _, off := range []uint64{0, 20} {
		reads.Go(func() {
			in := &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: fh.inode}, Fh: uint64(fh.fh), Offset: off, Size: 20}
			result, code := fh.wfs.Read(nil, in, make([]byte, in.Size))
			if result != nil {
				result.Done()
			}
			if code == fuse.OK {
				t.Errorf("Read at %d returned OK without the remote object", off)
			}
		})
	}
	reads.Wait()
	if !fh.GetEntry().GetEntry().IsInRemoteOnly() {
		t.Error("installed a local entry without a cache reply")
	}
}
