package s3api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// chunkCopyFixture is a source object of four 4-byte chunks on the fake volume
// server; the first chunk's needle is missing, so copying it fails.
type chunkCopyFixture struct {
	volume  *fakeVolumeServer
	s3a     *S3ApiServer
	entry   *filer_pb.Entry
	srcFids []string
}

func newChunkCopyFixture(t *testing.T) *chunkCopyFixture {
	t.Helper()
	volume := startFakeVolumeServer(t)
	filerImpl := &ambiguousPutFiler{volume: volume, entries: map[string]*filer_pb.Entry{}}
	s3a := newPutTestServer(t, startFakeFiler(t, filerImpl))
	util_http.InitGlobalHttpClient()

	f := &chunkCopyFixture{volume: volume, s3a: s3a, entry: &filer_pb.Entry{
		Name:       "src",
		Attributes: &filer_pb.FuseAttributes{FileSize: 16},
	}}
	for i := 0; i < 4; i++ {
		fid := fmt.Sprintf("3,%016x%08x", 101+2*i, 202+2*i)
		f.srcFids = append(f.srcFids, fid)
		f.entry.Chunks = append(f.entry.Chunks, &filer_pb.FileChunk{FileId: fid, Offset: int64(4 * i), Size: 4})
		if i > 0 {
			volume.stored[fid] = []byte("data")
		}
	}
	return f
}

// copiedFids are the needles written to the destination so far.
func (f *chunkCopyFixture) copiedFids() []string {
	f.volume.mu.Lock()
	defer f.volume.mu.Unlock()
	var fids []string
	for fid := range f.volume.stored {
		if !slices.Contains(f.srcFids, fid) {
			fids = append(fids, fid)
		}
	}
	slices.Sort(fids)
	return fids
}

func (f *chunkCopyFixture) deletedFids() []string {
	fids := f.volume.deleted()
	slices.Sort(fids)
	return fids
}

// holdCopiesUntilFailure makes chunk 0 fail only after the other three copies
// have reached the destination volume, and keeps those three in flight for a
// further 100ms. It returns once the hooks are armed; done is closed when the
// held copies have been let go.
func (f *chunkCopyFixture) holdCopiesUntilFailure(t *testing.T) (done <-chan struct{}) {
	t.Helper()
	var arrived atomic.Int32
	allArrived := make(chan struct{})
	release := make(chan struct{})
	f.volume.beforeStore = func(string) {
		if arrived.Add(1) == 3 {
			close(allArrived)
			time.AfterFunc(100*time.Millisecond, func() { close(release) })
		}
		<-release
	}
	f.volume.beforeRead = func(fid string) {
		if fid != f.srcFids[0] {
			return
		}
		select {
		case <-allArrived:
		case <-time.After(10 * time.Second):
		}
	}
	return release
}

// A copy that fails on one chunk must not return while the others are still
// being written, and must delete what they wrote: the failed request leaves no
// entry that references those needles.
func TestCopyChunksFailureDeletesCopiedChunksAfterInFlightFinish(t *testing.T) {
	f := newChunkCopyFixture(t)
	release := f.holdCopiesUntilFailure(t)

	dstChunks, err := f.s3a.copyChunks(f.entry, "/buckets/b/dst")
	if err == nil || !strings.Contains(err.Error(), "chunk 0") {
		t.Fatalf("copyChunks = %v, %v; want the error of chunk 0", dstChunks, err)
	}
	copied := f.copiedFids()
	if len(copied) != 3 {
		t.Fatalf("copyChunks returned with %d of 3 chunk copies finished; the others were still in flight", len(copied))
	}
	if deleted := f.deletedFids(); !slices.Equal(deleted, copied) {
		t.Fatalf("deleted chunks = %v, want exactly the copied chunks %v", deleted, copied)
	}
	<-release
}

// The range copy behind UploadPartCopy cleans up the same way.
func TestCopyChunksForRangeFailureDeletesCopiedChunksAfterInFlightFinish(t *testing.T) {
	f := newChunkCopyFixture(t)
	release := f.holdCopiesUntilFailure(t)

	dstChunks, partMd5, err := f.s3a.copyChunksForRange(f.entry, 0, 15, "/buckets/b/dst")
	if err == nil || !strings.Contains(err.Error(), "chunk 0") {
		t.Fatalf("copyChunksForRange = %v, %x, %v; want the error of chunk 0", dstChunks, partMd5, err)
	}
	copied := f.copiedFids()
	if len(copied) != 3 {
		t.Fatalf("copyChunksForRange returned with %d of 3 chunk copies finished; the others were still in flight", len(copied))
	}
	if deleted := f.deletedFids(); !slices.Equal(deleted, copied) {
		t.Fatalf("deleted chunks = %v, want exactly the copied chunks %v", deleted, copied)
	}
	<-release
}

// The sequential per-chunk copies of a multipart SSE object delete the chunks
// they already wrote when a later one fails.
func TestCopyMultipartSSEKMSChunksFailureDeletesCopiedChunks(t *testing.T) {
	f := newChunkCopyFixture(t)
	// the failing chunk is last: reorder so chunks 1..3 are copied first
	f.entry.Chunks = append(f.entry.Chunks[1:], f.entry.Chunks[0])

	if chunks, _, err := f.s3a.copyMultipartSSEKMSChunks(f.entry, "", nil, false, "/buckets/b/dst", "b"); err == nil {
		t.Fatalf("copyMultipartSSEKMSChunks = %v, want an error", chunks)
	}
	copied := f.copiedFids()
	if len(copied) != 3 {
		t.Fatalf("copied %d chunks before the failure, want 3", len(copied))
	}
	if deleted := f.deletedFids(); !slices.Equal(deleted, copied) {
		t.Fatalf("deleted chunks = %v, want exactly the copied chunks %v", deleted, copied)
	}
}

// Chunks the source entry also holds are not the copy's to delete: the SSE-KMS
// same-key rotation hands the source chunks back as the destination's.
func TestCopyOwnedChunksSkipsSourceChunks(t *testing.T) {
	src := []*filer_pb.FileChunk{{FileId: "3,0100000000000001"}, {FileId: "3,0100000000000002"}}
	copied := []*filer_pb.FileChunk{{FileId: "3,0200000000000003"}, nil}
	manifest := &filer_pb.FileChunk{FileId: "3,0200000000000004", IsChunkManifest: true}

	owned := func(dst, entry []*filer_pb.FileChunk) []string {
		var fids []string
		for _, c := range copyOwnedChunks(src, dst, entry) {
			fids = append(fids, c.FileId)
		}
		return fids
	}
	if got := owned(src, src); len(got) != 0 {
		t.Fatalf("shared source chunks marked for deletion: %v", got)
	}
	if got := owned(src, []*filer_pb.FileChunk{manifest}); !slices.Equal(got, []string{manifest.FileId}) {
		t.Fatalf("a manifest folded over shared chunks: owned = %v, want only %s", got, manifest.FileId)
	}
	if got := owned(copied, []*filer_pb.FileChunk{manifest}); !slices.Equal(got, []string{"3,0200000000000003", manifest.FileId}) {
		t.Fatalf("owned = %v, want the copied chunk and the manifest", got)
	}
}

// copyLeakServer is keepAliveCopyServer with a real volume server behind the
// filer, so the handlers' chunk deletes are observable, and a copy step that
// returns the two chunks it "wrote".
func copyLeakServer(t *testing.T, filerImpl *ambiguousPutFiler) (*S3ApiServer, *copyACLFiler, []*filer_pb.FileChunk) {
	t.Helper()
	oldDelay, oldObject, oldPart := copyKeepAliveDelay, copyObjectData, copyPartData
	t.Cleanup(func() { copyKeepAliveDelay, copyObjectData, copyPartData = oldDelay, oldObject, oldPart })
	copyKeepAliveDelay = time.Hour

	copied := []*filer_pb.FileChunk{
		{FileId: "3,0200000000000002", Offset: 0, Size: 2},
		{FileId: "3,0200000000000004", Offset: 2, Size: 2},
	}
	copyObjectData = func(*S3ApiServer, *filer_pb.Entry, *http.Request, string, string, string, string, bool) ([]*filer_pb.FileChunk, map[string][]byte, error) {
		return copied, nil, nil
	}
	copyPartData = func(*S3ApiServer, *filer_pb.Entry, int64, int64, string) ([]*filer_pb.FileChunk, []byte, error) {
		return copied, []byte("0123456789abcdef"), nil
	}

	filer := &copyACLFiler{ambiguousPutFiler: filerImpl}
	s3a := newPutTestServer(t, startFakeFiler(t, filer))
	s3a.iam = &IdentityAccessManagement{}
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set(keepAliveSrc, &BucketConfig{Name: keepAliveSrc, Ownership: s3_constants.OwnershipObjectWriter})
	s3a.bucketConfigCache.Set(keepAliveDst, &BucketConfig{Name: keepAliveDst, Ownership: s3_constants.OwnershipObjectWriter})
	filer.entries["/buckets/"+keepAliveSrc+"/"+keepAliveObject] = &filer_pb.Entry{
		Name:       keepAliveObject,
		Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode, FileSize: 4, Md5: []byte("0123456789abcdef")},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,0100000000000001", Offset: 0, Size: 4}},
	}
	return s3a, filer, copied
}

func fidsOf(chunks []*filer_pb.FileChunk) []string {
	var fids []string
	for _, c := range chunks {
		fids = append(fids, c.FileId)
	}
	slices.Sort(fids)
	return fids
}

// CopyObject whose destination write fails, with no entry stored, deletes the
// chunks it copied and still answers the write's error.
func TestCopyObjectWriteFailureDeletesCopiedChunks(t *testing.T) {
	volume := startFakeVolumeServer(t)
	s3a, _, copied := copyLeakServer(t, &ambiguousPutFiler{
		volume: volume, entries: map[string]*filer_pb.Entry{},
		createErr: status.Error(codes.InvalidArgument, "refused"),
	})
	rr := httptest.NewRecorder()
	s3a.CopyObjectHandler(rr, copyObjectRequest("/"+keepAliveSrc+"/"+keepAliveObject))
	if rr.Code != http.StatusInternalServerError && rr.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want the write's error; body %q", rr.Code, rr.Body.String())
	}
	if got := volume.deleted(); !slices.Equal(slices.Sorted(slices.Values(got)), fidsOf(copied)) {
		t.Fatalf("deleted chunks = %v, want exactly the copied chunks %v", got, fidsOf(copied))
	}
}

// A failed write over an older entry proves nothing about the copy's own
// entry: another filer may hold it, newer than the one the lookup found. The
// copied chunks stay, as putToFiler keeps its chunks when an entry exists.
func TestCopyObjectWriteFailureOverExistingEntryKeepsCopiedChunks(t *testing.T) {
	volume := startFakeVolumeServer(t)
	s3a, _, _ := copyLeakServer(t, &ambiguousPutFiler{
		volume: volume,
		entries: map[string]*filer_pb.Entry{
			"/buckets/" + keepAliveDst + "/" + keepAliveObject: {
				Name:       keepAliveObject,
				Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode, FileSize: 1},
			},
		},
		createErr: status.Error(codes.InvalidArgument, "refused"),
	})
	rr := httptest.NewRecorder()
	s3a.CopyObjectHandler(rr, copyObjectRequest("/"+keepAliveSrc+"/"+keepAliveObject))
	if rr.Code == http.StatusOK {
		t.Fatalf("status = %d, want the write's error", rr.Code)
	}
	if got := volume.deleted(); len(got) != 0 {
		t.Fatalf("deleted the copied chunks %v although an entry exists at the destination", got)
	}
}

// A write that failed in transport may still commit after any lookup, so a
// lookup that finds no entry proves nothing: the copied chunks stay.
func TestCopyObjectWriteTransportFailureKeepsCopiedChunks(t *testing.T) {
	volume := startFakeVolumeServer(t)
	s3a, _, _ := copyLeakServer(t, &ambiguousPutFiler{
		volume: volume, entries: map[string]*filer_pb.Entry{},
		createErr: status.Error(codes.Unavailable, "connection reset"),
	})
	rr := httptest.NewRecorder()
	s3a.CopyObjectHandler(rr, copyObjectRequest("/"+keepAliveSrc+"/"+keepAliveObject))
	if rr.Code == http.StatusOK {
		t.Fatalf("status = %d, want the write's error", rr.Code)
	}
	if got := volume.deleted(); len(got) != 0 {
		t.Fatalf("deleted the copied chunks %v of a write whose outcome is unknown", got)
	}
}

// A write that failed only in its answer has stored the entry: its chunks
// must stay, or the object would read from deleted needles.
func TestCopyObjectAmbiguousWriteKeepsCopiedChunks(t *testing.T) {
	volume := startFakeVolumeServer(t)
	s3a, filer, _ := copyLeakServer(t, &ambiguousPutFiler{
		volume: volume, entries: map[string]*filer_pb.Entry{}, apply: true,
		createErr: status.Error(codes.InvalidArgument, "lost response"),
	})
	rr := httptest.NewRecorder()
	s3a.CopyObjectHandler(rr, copyObjectRequest("/"+keepAliveSrc+"/"+keepAliveObject))
	if filer.entries["/buckets/"+keepAliveDst+"/"+keepAliveObject] == nil {
		t.Fatalf("the fixture did not store the entry; status %d", rr.Code)
	}
	if got := volume.deleted(); len(got) != 0 {
		t.Fatalf("deleted the chunks of a stored entry: %v", got)
	}
}

// A destination precondition that fails after the copy ran (another writer
// created the key meanwhile) leaves the copied chunks without an entry, too.
func TestCopyObjectPreconditionFailureDeletesCopiedChunks(t *testing.T) {
	volume := startFakeVolumeServer(t)
	s3a, filer, copied := copyLeakServer(t, &ambiguousPutFiler{volume: volume, entries: map[string]*filer_pb.Entry{}})
	copyData := copyObjectData
	copyObjectData = func(s *S3ApiServer, e *filer_pb.Entry, r *http.Request, sb, db, so, do string, rs bool) ([]*filer_pb.FileChunk, map[string][]byte, error) {
		filer.mu.Lock()
		filer.entries["/buckets/"+keepAliveDst+"/"+keepAliveObject] = &filer_pb.Entry{
			Name:       keepAliveObject,
			Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode, FileSize: 1},
		}
		filer.mu.Unlock()
		return copyData(s, e, r, sb, db, so, do, rs)
	}
	req := copyObjectRequest("/" + keepAliveSrc + "/" + keepAliveObject)
	req.Header.Set("If-None-Match", "*")
	rr := httptest.NewRecorder()
	s3a.CopyObjectHandler(rr, req)
	if rr.Code != http.StatusPreconditionFailed {
		t.Fatalf("status = %d, want 412; body %q", rr.Code, rr.Body.String())
	}
	if got := volume.deleted(); !slices.Equal(slices.Sorted(slices.Values(got)), fidsOf(copied)) {
		t.Fatalf("deleted chunks = %v, want exactly the copied chunks %v", got, fidsOf(copied))
	}
}

// UploadPartCopy whose part write fails deletes the chunks it copied.
func TestCopyObjectPartWriteFailureDeletesCopiedChunks(t *testing.T) {
	volume := startFakeVolumeServer(t)
	s3a, filer, copied := copyLeakServer(t, &ambiguousPutFiler{
		volume: volume, entries: map[string]*filer_pb.Entry{},
		createErr: status.Error(codes.InvalidArgument, "refused"),
	})
	rr := httptest.NewRecorder()
	s3a.CopyObjectPartHandler(rr, partCopyRequest(s3a, filer, nil))
	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500; body %q", rr.Code, rr.Body.String())
	}
	if got := volume.deleted(); !slices.Equal(slices.Sorted(slices.Values(got)), fidsOf(copied)) {
		t.Fatalf("deleted chunks = %v, want exactly the copied chunks %v", got, fidsOf(copied))
	}
}
