//go:build !freebsd

package mount

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/mount/page_writer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// remoteCachePeer holds a file that is only in remote storage until the
// mount has the filer cache it. The remote object is object, or
// inlineTestContent when that is empty. The filer's clock is clockAhead
// ahead of the mount's. The cached chunk is encrypted with sseType. With
// evictAfterCache the filer uncaches the object right after it answers.
type remoteCachePeer struct {
	*g6ConditionalPeer
	caches          int
	object          string
	clockAhead      time.Duration
	sseType         filer_pb.SSEType
	evictAfterCache bool
}

func (s *remoteCachePeer) CacheRemoteObjectToLocalCluster(_ context.Context, r *filer_pb.CacheRemoteObjectToLocalClusterRequest) (*filer_pb.CacheRemoteObjectToLocalClusterResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entry.IsInRemoteOnly() {
		s.caches++
		object := s.object
		if object == "" {
			object = inlineTestContent
		}
		now := time.Now().Add(s.clockAhead).UnixNano()
		chunk := &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 1, FileKey: uint64(s.caches), Cookie: 1}, Size: uint64(len(object)), ModifiedTsNs: now, SseType: s.sseType}
		s.blobs[chunk.GetFileIdString()] = []byte(object)
		s.entry.Chunks = []*filer_pb.FileChunk{chunk}
		s.entry.RemoteEntry.LastLocalSyncTsNs = now
		s.clock = max(max(s.clock, s.entry.CommitTsNs), 10000) + 1
		s.entry.CommitTsNs = s.clock
	}
	resp := &filer_pb.CacheRemoteObjectToLocalClusterResponse{Entry: proto.Clone(s.entry).(*filer_pb.Entry), LogTsNs: s.entry.CommitTsNs}
	if s.evictAfterCache {
		s.evict()
	}
	return resp, nil
}

// evict drops the cached copy, as the filer does under capacity pressure.
func (s *remoteCachePeer) evict() {
	s.entry.Chunks = nil
	s.entry.RemoteEntry.LastLocalSyncTsNs = 0
	s.clock++
	s.entry.CommitTsNs = s.clock
}

func openRemoteOnlyFile(t *testing.T) (*WFS, uint64, *remoteCachePeer) {
	t.Helper()
	base := &filer_pb.Entry{
		Name:        "file",
		RemoteEntry: &filer_pb.RemoteEntry{StorageName: "cloud1", RemoteMtime: 1, RemoteSize: int64(len(inlineTestContent))},
		Attributes: &filer_pb.FuseAttributes{
			Inode: 42, Uid: 2000, Gid: 20, FileMode: 0644, FileSize: uint64(len(inlineTestContent)), Mtime: 10,
		},
		CommitTsNs: 100,
	}
	peer := &remoteCachePeer{g6ConditionalPeer: &g6ConditionalPeer{entry: proto.Clone(base).(*filer_pb.Entry), blobs: make(map[string][]byte)}}
	w, handle := openPeerFile(t, base, peer.g6ConditionalPeer, peer)
	return w, handle, peer
}

// A write to a file only in remote storage stored the written chunk alone,
// so the rest of the object read as zeros. The object is cached first, and
// the write lands over it.
func TestWriteToRemoteOnlyFileKeepsTheBytesItLeavesAlone(t *testing.T) {
	for _, tc := range []struct {
		name   string
		offset uint64
		data   string
		want   string
	}{
		{"an append", 10, "XY", "0123456789XY"},
		{"in the middle", 3, "AB", "012AB56789"},
		{"past the end", 12, "Q", "0123456789\x00\x00Q"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, handle, peer := openRemoteOnlyFile(t)
			writeInlineFile(t, w, handle, tc.offset, tc.data)
			if got := storedInlineFile(t, w, handle, peer.g6ConditionalPeer); string(got) != tc.want {
				t.Fatalf("stored %q, want %q", got, tc.want)
			}
			if peer.caches != 1 {
				t.Fatalf("cached the remote object %d times, want once", peer.caches)
			}
		})
	}
}

// The filer stamps the chunks it caches with its own clock: one ahead of the
// mount's put the cached bytes over the writes that came after the cache.
func TestWritesAfterTheCacheWinOverAFilerClockAhead(t *testing.T) {
	w, handle, peer := openRemoteOnlyFile(t)
	peer.mu.Lock()
	peer.clockAhead = time.Hour
	peer.mu.Unlock()
	writeInlineFile(t, w, handle, 3, "AB")
	writeInlineFile(t, w, handle, 4, "C")
	if got, want := storedInlineFile(t, w, handle, peer.g6ConditionalPeer), "012AC56789"; string(got) != want {
		t.Fatalf("stored %q, want %q", got, want)
	}
}

// With the writeback cache a truncate through a handle waits for the flush;
// caching the object for a later write must not undo it.
func TestTruncateOfRemoteOnlyFileHoldsThroughALaterWrite(t *testing.T) {
	for _, tc := range []struct {
		name string
		size uint64
		want string
	}{
		{"grown", 14, "012AB56789\x00\x00\x00\x00"},
		{"cut", 6, "012AB5"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, handle, peer := openRemoteOnlyFile(t)
			w.option.WritebackCache = true
			w.GetHandle(FileHandleId(handle)).writebackContentError = new(atomic.Bool)
			resizeInlineFile(t, w, tc.size)
			writeInlineFile(t, w, handle, 3, "AB")
			if got := storedInlineFile(t, w, handle, peer.g6ConditionalPeer); string(got) != tc.want {
				t.Fatalf("stored %q, want %q", got, tc.want)
			}
		})
	}
}

// Without an open handle, a truncate stored the new size and left the
// object remote, and the cache for a later write brought the cut bytes back.
func TestTruncateOfRemoteOnlyFileWithoutAHandleHoldsThroughALaterWrite(t *testing.T) {
	w, handle, peer := openRemoteOnlyFile(t)
	w.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: 42}, Fh: handle})
	resizeInlineFile(t, w, 6)
	out := &fuse.OpenOut{}
	if code := w.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: 42}, Flags: syscall.O_RDWR}, out); code != fuse.OK {
		t.Fatalf("open: %v", code)
	}
	g6AppendUploader(t, w.GetHandle(FileHandleId(out.Fh)), 200, peer.g6ConditionalPeer)
	writeInlineFile(t, w, out.Fh, 3, "AB")
	if got, want := storedInlineFile(t, w, out.Fh, peer.g6ConditionalPeer), "012AB5"; string(got) != want {
		t.Fatalf("stored %q, want %q", got, want)
	}
}

// The filer uncached the object between the cache and the save: the retry
// stored the new size on the remote-only entry, so a later cache brought the
// cut bytes back.
func TestTruncateWithoutAHandleRefusesAnObjectUncachedBeforeTheSave(t *testing.T) {
	w, handle, peer := openRemoteOnlyFile(t)
	w.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: 42}, Fh: handle})
	peer.mu.Lock()
	peer.evictAfterCache = true
	peer.mu.Unlock()

	in := &fuse.SetAttrIn{}
	in.NodeId, in.Valid, in.Size = 42, fuse.FATTR_SIZE, 6
	if code := w.SetAttr(nil, in, &fuse.AttrOut{}); code != fuse.Status(syscall.EAGAIN) {
		t.Fatalf("truncate over the uncached object: %v, want EAGAIN", code)
	}
	peer.mu.Lock()
	defer peer.mu.Unlock()
	if !peer.entry.IsInRemoteOnly() || peer.entry.GetAttributes().GetFileSize() != uint64(len(inlineTestContent)) {
		t.Fatalf("the remote-only entry became %v", peer.entry)
	}
}

// The filer uncached the object after the write's cache: a merging flush
// published the write's chunk alone, and the rest of the file read as zeros.
func TestFlushRefusesAnObjectUncachedAfterTheWrite(t *testing.T) {
	for _, merge := range []bool{false, true} {
		t.Run(fmt.Sprintf("merge=%v", merge), func(t *testing.T) {
			w, handle, peer := openRemoteOnlyFile(t)
			w.option.ConcurrentWriteMerge = merge
			writeInlineFile(t, w, handle, 3, "AB")
			peer.mu.Lock()
			peer.evict()
			uncached := proto.Clone(peer.entry).(*filer_pb.Entry)
			peer.mu.Unlock()
			if code := w.Fsync(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: 42}, Fh: handle}); code != fuse.EIO {
				t.Fatalf("flush over the uncached object: %v, want EIO", code)
			}
			peer.mu.Lock()
			defer peer.mu.Unlock()
			if peer.rejected == 0 {
				t.Fatal("the flush failed before its conditional create")
			}
			if !proto.Equal(peer.entry, uncached) {
				t.Fatalf("the uncached entry became %v", peer.entry)
			}
		})
	}
}

// The filer evicted the cached object after the write and a read cached it
// again, stamping the copy with the time of that fetch: a merging flush kept
// those times, and the copy hid the write.
func TestMergingFlushKeepsTheWriteOverAnObjectCachedAgain(t *testing.T) {
	for _, event := range []bool{false, true} {
		t.Run(fmt.Sprintf("event=%v", event), func(t *testing.T) {
			w, handle, peer := openRemoteOnlyFile(t)
			w.option.ConcurrentWriteMerge = true
			writeInlineFile(t, w, handle, 3, "AB")
			peer.mu.Lock()
			peer.evict()
			peer.mu.Unlock()
			resp, err := peer.CacheRemoteObjectToLocalCluster(context.Background(), &filer_pb.CacheRemoteObjectToLocalClusterRequest{Directory: "/dir", Name: "file"})
			if err != nil {
				t.Fatalf("cache again: %v", err)
			}
			if event {
				w.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: "/dir/file", Entry: resp.Entry, TsNs: resp.LogTsNs})
				if base := w.GetHandle(FileHandleId(handle)).baseEntry.Load(); base.GetRemoteEntry().GetLastLocalSyncTsNs() != resp.Entry.RemoteEntry.LastLocalSyncTsNs {
					t.Fatalf("the handle did not merge the new copy: base %v", base)
				}
			}
			if got, want := storedInlineFile(t, w, handle, peer.g6ConditionalPeer), "012AB56789"; string(got) != want {
				t.Fatalf("stored %q, want %q", got, want)
			}
		})
	}
}

// peerWriteBeside stores a peer's write of data at offset. Its chunks change
// without a fresh sync stamp, so the filer clears the stamp.
func (s *remoteCachePeer) peerWriteBeside(offset int64, data string) *filer_pb.Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	chunk := &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 2, FileKey: uint64(len(s.entry.Chunks)), Cookie: 1}, Offset: offset, Size: uint64(len(data)), ModifiedTsNs: time.Now().UnixNano()}
	s.blobs[chunk.GetFileIdString()] = []byte(data)
	s.entry.Chunks = append(s.entry.Chunks, chunk)
	s.entry.RemoteEntry.LastLocalSyncTsNs = 0
	s.clock = max(s.clock, s.entry.CommitTsNs) + 1
	s.entry.CommitTsNs = s.clock
	return proto.Clone(s.entry).(*filer_pb.Entry)
}

// The handle merged the new copy from its update event, then a peer wrote
// another range: merging that write gave the copy back the time of its
// fetch, and the copy hid the handle's write.
func TestMergedCopyKeepsItsOrderThroughALaterPeerWrite(t *testing.T) {
	w, handle, peer := openRemoteOnlyFile(t)
	w.option.ConcurrentWriteMerge = true
	writeInlineFile(t, w, handle, 3, "AB")
	peer.mu.Lock()
	peer.evict()
	peer.mu.Unlock()
	resp, err := peer.CacheRemoteObjectToLocalCluster(context.Background(), &filer_pb.CacheRemoteObjectToLocalClusterRequest{Directory: "/dir", Name: "file"})
	if err != nil {
		t.Fatalf("cache again: %v", err)
	}
	w.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: "/dir/file", Entry: resp.Entry, TsNs: resp.LogTsNs})
	wrote := peer.peerWriteBeside(8, "P")
	w.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: "/dir/file", Entry: wrote, TsNs: wrote.CommitTsNs})
	if base := w.GetHandle(FileHandleId(handle)).baseEntry.Load(); len(base.GetChunks()) != len(wrote.Chunks) {
		t.Fatalf("the handle did not merge the peer's write: base %v", base)
	}
	if got, want := storedInlineFile(t, w, handle, peer.g6ConditionalPeer), "012AB567P9"; string(got) != want {
		t.Fatalf("stored %q, want %q", got, want)
	}
}

// The filer evicted the cached object after the write, a read cached it
// again, and a peer wrote another range, which cleared the copy's sync
// stamp: the copy's chunks cannot be told from the peer's, and they are
// newer than the handle's write. A merging flush stored the copy over it.
func TestMergingFlushRefusesACopyAPeerWroteInto(t *testing.T) {
	for _, event := range []bool{false, true} {
		t.Run(fmt.Sprintf("event=%v", event), func(t *testing.T) {
			w, handle, peer := openRemoteOnlyFile(t)
			w.option.ConcurrentWriteMerge = true
			writeInlineFile(t, w, handle, 3, "AB")
			peer.mu.Lock()
			peer.evict()
			peer.mu.Unlock()
			if _, err := peer.CacheRemoteObjectToLocalCluster(context.Background(), &filer_pb.CacheRemoteObjectToLocalClusterRequest{Directory: "/dir", Name: "file"}); err != nil {
				t.Fatalf("cache again: %v", err)
			}
			wrote := peer.peerWriteBeside(8, "P")
			fh := w.GetHandle(FileHandleId(handle))
			base := proto.Clone(fh.baseEntry.Load()).(*filer_pb.Entry)
			if event {
				w.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: "/dir/file", Entry: wrote, TsNs: wrote.CommitTsNs})
				if !proto.Equal(fh.baseEntry.Load(), base) {
					t.Fatalf("the handle merged a copy it cannot order: base %v", fh.baseEntry.Load())
				}
			}
			if code := w.Fsync(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: 42}, Fh: handle}); code != fuse.EIO {
				t.Fatalf("flush over the copy: %v, want EIO", code)
			}
			peer.mu.Lock()
			defer peer.mu.Unlock()
			if peer.rejected == 0 {
				t.Fatal("the flush failed before its conditional create")
			}
			if !proto.Equal(peer.entry, wrote) {
				t.Fatalf("the peer's entry became %v", peer.entry)
			}
		})
	}
}

func TestFallocateOfRemoteOnlyFileKeepsItsContent(t *testing.T) {
	w, handle, peer := openRemoteOnlyFile(t)
	if code := w.Fallocate(nil, &fuse.FallocateIn{InHeader: fuse.InHeader{NodeId: 42}, Fh: handle, Offset: 0, Length: 16}); code != fuse.OK {
		t.Fatalf("fallocate: %v", code)
	}
	want := inlineTestContent + "\x00\x00\x00\x00\x00\x00"
	if got := storedInlineFile(t, w, handle, peer.g6ConditionalPeer); string(got) != want {
		t.Fatalf("stored %q, want %q", got, want)
	}
}

// The filer caches the remote object as it is now, which can be larger than
// the handle saw: a fallocate inside it changes nothing.
func TestFallocateKeepsTheLargerObjectTheFilerCached(t *testing.T) {
	w, handle, peer := openRemoteOnlyFile(t)
	const object = "0123456789abcdefghij"
	peer.mu.Lock()
	peer.object = object
	peer.entry.RemoteEntry.RemoteSize = int64(len(object))
	peer.entry.Attributes.FileSize = uint64(len(object))
	peer.mu.Unlock()
	if code := w.Fallocate(nil, &fuse.FallocateIn{InHeader: fuse.InHeader{NodeId: 42}, Fh: handle, Offset: 0, Length: 16}); code != fuse.OK {
		t.Fatalf("fallocate: %v", code)
	}
	if got := storedInlineFile(t, w, handle, peer.g6ConditionalPeer); string(got) != object {
		t.Fatalf("stored %q, want %q", got, object)
	}
}

// A fallocate refused for the quota leaves the object remote.
func TestRefusedFallocateDoesNotCacheTheRemoteObject(t *testing.T) {
	w, handle, peer := openRemoteOnlyFile(t)
	w.option.Quota, w.IsOverQuota = 1, true
	if code := w.Fallocate(nil, &fuse.FallocateIn{InHeader: fuse.InHeader{NodeId: 42}, Fh: handle, Offset: 0, Length: 16}); code != fuse.Status(syscall.ENOSPC) {
		t.Fatalf("fallocate over quota: %v", code)
	}
	peer.mu.Lock()
	defer peer.mu.Unlock()
	if peer.caches != 0 {
		t.Fatalf("cached the remote object %d times for a refused fallocate", peer.caches)
	}
}

func openCopySource(t *testing.T, w *WFS) *FileHandle {
	t.Helper()
	w.copyBufferPool.New = func() any { return make([]byte, 1024) }
	path := util.FullPath("/dir/src")
	inode := w.inodeToPath.Lookup(path, 1, false, false, 43, true)
	src, _, _, _ := w.fhMap.AcquireFileHandle(w, inode, &filer_pb.Entry{
		Name:       "src",
		Content:    []byte("abcdef"),
		Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, FileSize: 6, Inode: inode},
	}, 0, 0)
	src.RememberPath(path)
	t.Cleanup(src.dirtyPages.Destroy)
	return src
}

func TestCopyFileRangeIntoRemoteOnlyFileKeepsItsContent(t *testing.T) {
	w, handle, peer := openRemoteOnlyFile(t)
	src := openCopySource(t, w)

	written, code := w.CopyFileRange(nil, &fuse.CopyFileRangeIn{FhIn: uint64(src.fh), FhOut: handle, OffIn: 1, OffOut: 4, Len: 3})
	if code != fuse.OK || written != 3 {
		t.Fatalf("copy: %d %v", written, code)
	}
	if got, want := storedInlineFile(t, w, handle, peer.g6ConditionalPeer), "0123bcd789"; string(got) != want {
		t.Fatalf("stored %q, want %q", got, want)
	}
}

// A copy from the source's end writes nothing, and needs nothing of the
// destination's remote object.
func TestCopyFileRangeFromTheSourceEndLeavesTheRemoteObject(t *testing.T) {
	w, handle, peer := openRemoteOnlyFile(t)
	src := openCopySource(t, w)
	written, code := w.CopyFileRange(nil, &fuse.CopyFileRangeIn{FhIn: uint64(src.fh), FhOut: handle, OffIn: 6, OffOut: 4, Len: 3})
	if code != fuse.OK || written != 0 {
		t.Fatalf("copy: %d %v", written, code)
	}
	if peer.caches != 0 {
		t.Fatalf("cached the remote object %d times for a copy of nothing", peer.caches)
	}
}

// failingDirtyPages fails the reads of the source's buffered bytes from
// offset from on.
type failingDirtyPages struct {
	page_writer.DirtyPages
	from int64
}

func (s *failingDirtyPages) ReadDirtyDataAt(data []byte, offset int64, tsNs int64) (int64, error) {
	if offset >= s.from {
		return 0, errors.New("read failed")
	}
	return s.DirtyPages.ReadDirtyDataAt(data, offset, tsNs)
}

// A source read that failed after the copy had buffered bytes reported none
// copied, while the next flush stored the bytes buffered before it.
func TestCopyFileRangeReportsTheBytesBufferedBeforeASourceReadFails(t *testing.T) {
	w, handle, peer := openRemoteOnlyFile(t)
	src := openCopySource(t, w)
	w.copyBufferPool.New = func() any { return make([]byte, 3) }
	src.dirtyPages.randomWriter = &failingDirtyPages{DirtyPages: src.dirtyPages.randomWriter, from: 3}
	written, code := w.CopyFileRange(nil, &fuse.CopyFileRangeIn{FhIn: uint64(src.fh), FhOut: handle, OffIn: 0, OffOut: 8, Len: 6})
	if code != fuse.OK || written != 3 {
		t.Fatalf("copy: %d %v, want 3 bytes", written, code)
	}
	if got, want := storedInlineFile(t, w, handle, peer.g6ConditionalPeer), "01234567abc"; string(got) != want {
		t.Fatalf("stored %q, want %q", got, want)
	}
}

// A peer put another file at the name before this mount heard of it: the
// cache answers with that file, which a write through the handle must not
// go into.
func TestWriteDoesNotGoIntoAFileThatTookTheRemoteOnlyName(t *testing.T) {
	w, handle, peer := openRemoteOnlyFile(t)
	chunk := &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 2, FileKey: 7, Cookie: 1}, Size: 3, ModifiedTsNs: 1}
	peer.mu.Lock()
	peer.blobs[chunk.GetFileIdString()] = []byte("xyz")
	peer.entry = &filer_pb.Entry{
		Name:       "file",
		Attributes: &filer_pb.FuseAttributes{Inode: 77, Uid: 2000, Gid: 20, FileMode: 0644, FileSize: 3, Mtime: 20},
		Chunks:     []*filer_pb.FileChunk{chunk},
		CommitTsNs: 20000,
	}
	replacement := proto.Clone(peer.entry).(*filer_pb.Entry)
	peer.mu.Unlock()

	write := func(offset uint64, data string) fuse.Status {
		_, code := w.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: 42}, Fh: handle, Offset: offset, Size: uint32(len(data))}, []byte(data))
		return code
	}
	if code := write(3, "AB"); code == fuse.OK {
		t.Fatal("write into the file that took the name succeeded")
	}
	fh := w.GetHandle(FileHandleId(handle))
	if inode := fh.GetEntry().GetEntry().GetAttributes().GetInode(); inode != 42 {
		t.Fatalf("the handle took the file that took the name, inode %d", inode)
	}
	if inode := fh.baseEntry.Load().GetAttributes().GetInode(); inode != 42 {
		t.Fatalf("the handle's base is the file that took the name, inode %d", inode)
	}
	write(0, "Q")
	w.Fsync(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: 42}, Fh: handle})
	peer.mu.Lock()
	defer peer.mu.Unlock()
	if !proto.Equal(peer.entry, replacement) {
		t.Fatalf("the file that took the name became %v", peer.entry)
	}
}

// Without an open handle, a truncate took the cache's answer as the file to
// cut, so a file that took the remote-only name lost its tail.
func TestTruncateWithoutAHandleDoesNotCutAFileThatTookTheRemoteOnlyName(t *testing.T) {
	w, handle, peer := openRemoteOnlyFile(t)
	w.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: 42}, Fh: handle})
	chunk := &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 2, FileKey: 7, Cookie: 1}, Size: 12, ModifiedTsNs: 1}
	peer.mu.Lock()
	peer.blobs[chunk.GetFileIdString()] = []byte("abcdefghijkl")
	peer.entry = &filer_pb.Entry{
		Name:       "file",
		Attributes: &filer_pb.FuseAttributes{Inode: 77, Uid: 2000, Gid: 20, FileMode: 0644, FileSize: 12, Mtime: 20},
		Chunks:     []*filer_pb.FileChunk{chunk},
		CommitTsNs: 20000,
	}
	replacement := proto.Clone(peer.entry).(*filer_pb.Entry)
	peer.mu.Unlock()

	in := &fuse.SetAttrIn{}
	in.NodeId, in.Valid, in.Size = 42, fuse.FATTR_SIZE, 6
	if code := w.SetAttr(nil, in, &fuse.AttrOut{}); code == fuse.OK {
		t.Fatal("the truncate went into the file that took the name")
	}
	peer.mu.Lock()
	defer peer.mu.Unlock()
	if !proto.Equal(peer.entry, replacement) {
		t.Fatalf("the file that took the name became %v", peer.entry)
	}
}

// The filer's entry was encrypted after the handle took its view: a write
// buffered after the cache put plain bytes among the ciphertext.
func TestWriteRefusesAnObjectTheCacheShowsEncrypted(t *testing.T) {
	w, handle, peer := openRemoteOnlyFile(t)
	peer.mu.Lock()
	peer.sseType = filer_pb.SSEType_SSE_S3
	peer.mu.Unlock()
	if _, code := w.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: 42}, Fh: handle, Offset: 3, Size: 2}, []byte("AB")); code != fuse.ENOTSUP {
		t.Fatalf("write into an encrypted object: %v, want ENOTSUP", code)
	}
	if fh := w.GetHandle(FileHandleId(handle)); fh.dirtyPages.HasWrites() {
		t.Fatal("the write was buffered into the encrypted object")
	}
}

// The cache can install a newer entry of the file, encrypted or under WORM
// since the handle took its view: a fallocate checked only that view and
// grew the file anyway.
func TestFallocateRefusesWhatTheCacheShows(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  func(w *WFS, peer *remoteCachePeer)
		want fuse.Status
	}{
		{"encrypted", func(w *WFS, peer *remoteCachePeer) { peer.sseType = filer_pb.SSEType_SSE_S3 }, fuse.ENOTSUP},
		{"under worm", func(w *WFS, peer *remoteCachePeer) {
			w.FilerConf = filer.NewFilerConf()
			if err := w.FilerConf.AddLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/", Worm: proto.Bool(true)}); err != nil {
				t.Fatal(err)
			}
			peer.entry.WormEnforcedAtTsNs = time.Now().UnixNano()
		}, fuse.EPERM},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, handle, peer := openRemoteOnlyFile(t)
			peer.mu.Lock()
			tc.set(w, peer)
			peer.mu.Unlock()
			if code := w.Fallocate(nil, &fuse.FallocateIn{InHeader: fuse.InHeader{NodeId: 42}, Fh: handle, Offset: 0, Length: 16}); code != tc.want {
				t.Fatalf("fallocate: %v, want %v", code, tc.want)
			}
			if size := w.GetHandle(FileHandleId(handle)).GetEntry().GetEntry().GetAttributes().GetFileSize(); size != uint64(len(inlineTestContent)) {
				t.Fatalf("fallocate grew the file to %d", size)
			}
		})
	}
}

func TestCopyFileRangeRefusesAnObjectTheCacheShowsEncrypted(t *testing.T) {
	w, handle, peer := openRemoteOnlyFile(t)
	src := openCopySource(t, w)
	peer.mu.Lock()
	peer.sseType = filer_pb.SSEType_SSE_S3
	peer.mu.Unlock()
	if _, code := w.CopyFileRange(nil, &fuse.CopyFileRangeIn{FhIn: uint64(src.fh), FhOut: handle, OffIn: 1, OffOut: 4, Len: 3}); code != fuse.ENOTSUP {
		t.Fatalf("copy into an encrypted object: %v, want ENOTSUP", code)
	}
	if w.GetHandle(FileHandleId(handle)).dirtyPages.HasWrites() {
		t.Fatal("the copy was buffered into the encrypted object")
	}
}

// A write after the clock stepped back ordered below the handle's earlier one.
func TestWriteTsNsOrdersAfterTheHandlesEarlierWrites(t *testing.T) {
	fh := &FileHandle{}
	first := fh.writeTsNs(1000)
	if second := fh.writeTsNs(500); second <= first {
		t.Fatalf("a write after a clock step back ordered at %d, before %d", second, first)
	}
}

// A peer's chunks a merge installed, stamped by a clock ahead of this one,
// hid the handle's next write.
func TestRebaseOrdersTheNextWriteAfterThePeersChunks(t *testing.T) {
	w, handle, _ := openRemoteOnlyFile(t)
	fh := w.GetHandle(FileHandleId(handle))
	sent := proto.Clone(fh.GetEntry().GetEntry()).(*filer_pb.Entry)
	merged := proto.Clone(sent).(*filer_pb.Entry)
	ahead := time.Now().Add(time.Hour).UnixNano()
	merged.Chunks = append(merged.Chunks, &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 2, FileKey: 9, Cookie: 1}, Size: 4, ModifiedTsNs: ahead})
	fh.rebaseEntry(merged, sent)
	if ts := fh.writeTsNs(time.Now().UnixNano()); ts <= ahead {
		t.Fatalf("the next write ordered at %d, below the peer's chunk at %d", ts, ahead)
	}
}

// Setting the size an encrypted object already has changes nothing; the
// cache through the handle showed the encryption only after the request
// passed that check, and the resize refused it.
func TestSameSizeSetAttrAcceptsAnObjectTheCacheShowsEncrypted(t *testing.T) {
	w, handle, peer := openRemoteOnlyFile(t)
	peer.mu.Lock()
	peer.sseType = filer_pb.SSEType_SSE_S3
	peer.mu.Unlock()
	resizeInlineFile(t, w, uint64(len(inlineTestContent)))
	fh := w.GetHandle(FileHandleId(handle))
	if fh.dirtyContent || fh.dirtyPages.HasWrites() {
		t.Fatal("a same-size set marked the encrypted object's content changed")
	}
	in := &fuse.SetAttrIn{}
	in.NodeId, in.Valid, in.Size = 42, fuse.FATTR_SIZE, 6
	if code := w.SetAttr(nil, in, &fuse.AttrOut{}); code != fuse.ENOTSUP {
		t.Fatalf("cut an encrypted object: %v, want ENOTSUP", code)
	}
}
