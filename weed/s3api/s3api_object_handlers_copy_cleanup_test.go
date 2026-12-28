package s3api

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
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

	dstChunks, err := f.s3a.copyChunks(context.Background(), f.entry, "/buckets/b/dst")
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

	dstChunks, partMd5, err := f.s3a.copyChunksForRange(context.Background(), f.entry, 0, 15, "/buckets/b/dst")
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

	if chunks, _, err := f.s3a.copyMultipartSSEKMSChunks(context.Background(), f.entry, "", nil, false, "/buckets/b/dst", "b"); err == nil {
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
	copyObjectData = func(*S3ApiServer, *filer_pb.Entry, *http.Request, string, string, string, string) ([]*filer_pb.FileChunk, map[string][]byte, error) {
		return copied, nil, nil
	}
	copyPartData = func(*S3ApiServer, context.Context, *filer_pb.Entry, int64, int64, string) ([]*filer_pb.FileChunk, []byte, error) {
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

func TestCopyObjectVersionLookupFailureDeletesCopiedChunks(t *testing.T) {
	volume := startFakeVolumeServer(t)
	s3a, f, copied := copyLeakServer(t, &ambiguousPutFiler{
		volume: volume, entries: map[string]*filer_pb.Entry{},
	})
	s3a.bucketConfigCache.Set(keepAliveDst, &BucketConfig{
		Name: keepAliveDst, Ownership: s3_constants.OwnershipObjectWriter, Versioning: s3_constants.VersioningEnabled,
	})
	// Fail after the data copy but before the destination entry is attempted.
	copyData := copyObjectData
	copyObjectData = func(s *S3ApiServer, e *filer_pb.Entry, r *http.Request, sb, db, so, do string) ([]*filer_pb.FileChunk, map[string][]byte, error) {
		f.mu.Lock()
		f.lookupFailKey = "/buckets/" + keepAliveDst + "/" + keepAliveObject + s3_constants.VersionsFolder
		f.lookupErr = status.Error(codes.Internal, "version directory lookup failed")
		f.mu.Unlock()
		return copyData(s, e, r, sb, db, so, do)
	}
	rr := httptest.NewRecorder()
	s3a.CopyObjectHandler(rr, copyObjectRequest("/"+keepAliveSrc+"/"+keepAliveObject))
	if rr.Code != http.StatusInternalServerError || len(f.conds) != 0 {
		t.Fatalf("status = %d, create attempts = %d, want 500 before create", rr.Code, len(f.conds))
	}
	if got := volume.deleted(); !slices.Equal(slices.Sorted(slices.Values(got)), fidsOf(copied)) {
		t.Fatalf("deleted chunks = %v, want only the copied chunks %v", got, fidsOf(copied))
	}
}

// CopyObject whose destination write fails keeps the chunks it copied and
// answers the write's error. The write can have committed with its answer
// lost, or still commit (a transport failure, or a failover replay refused
// after an ambiguous first attempt), and chunks deleted under a stored entry
// would break the object, which is worse than the leak.
func TestCopyObjectWriteFailureKeepsCopiedChunks(t *testing.T) {
	for _, createErr := range []error{
		status.Error(codes.InvalidArgument, "refused"),
		status.Error(codes.Unavailable, "connection reset"),
	} {
		volume := startFakeVolumeServer(t)
		s3a, _, _ := copyLeakServer(t, &ambiguousPutFiler{
			volume: volume, entries: map[string]*filer_pb.Entry{},
			createErr: createErr,
		})
		rr := httptest.NewRecorder()
		s3a.CopyObjectHandler(rr, copyObjectRequest("/"+keepAliveSrc+"/"+keepAliveObject))
		if rr.Code == http.StatusOK {
			t.Fatalf("%v: status = %d, want the write's error", createErr, rr.Code)
		}
		if got := volume.deleted(); len(got) != 0 {
			t.Fatalf("%v: deleted the copied chunks %v after a failed write", createErr, got)
		}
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
	copyObjectData = func(s *S3ApiServer, e *filer_pb.Entry, r *http.Request, sb, db, so, do string) ([]*filer_pb.FileChunk, map[string][]byte, error) {
		filer.mu.Lock()
		filer.entries["/buckets/"+keepAliveDst+"/"+keepAliveObject] = &filer_pb.Entry{
			Name:       keepAliveObject,
			Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode, FileSize: 1},
		}
		filer.mu.Unlock()
		return copyData(s, e, r, sb, db, so, do)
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

// A copy commits in one transaction on the key's write owner, without the
// object write lock. Its conditions hold there, so it does not replace what
// another request wrote after the gateway checked them. In a suspended bucket
// only the gateway checks them, and copies take turns under the lock.
func TestCopyObjectCommitsOnTheWriteOwner(t *testing.T) {
	const dst = "/buckets/" + keepAliveDst + "/" + keepAliveObject
	for _, versioning := range []string{"", s3_constants.VersioningEnabled, s3_constants.VersioningSuspended} {
		for _, raced := range []bool{false, true} {
			suspended := versioning == s3_constants.VersioningSuspended
			t.Run(fmt.Sprintf("versioning=%q raced=%t", versioning, raced), func(t *testing.T) {
				f := &ambiguousPutFiler{volume: startFakeVolumeServer(t), entries: map[string]*filer_pb.Entry{}}
				s3a, _, copied := copyLeakServer(t, f)
				s3a.bucketConfigCache.Set(keepAliveDst, &BucketConfig{Name: keepAliveDst, Ownership: s3_constants.OwnershipObjectWriter, Versioning: versioning})
				owner := startFakeFiler(t, f)
				s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, owner)
				s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{owner}, 1)
				locks := 0
				s3a.newObjectWriteLock = func(string, string) (objectWriteLock, error) {
					locks++
					if raced && suspended {
						f.txnCheck(nil) // the other request is a copy that had the lock before
					}
					return nil, nil
				}

				req := copyObjectRequest("/" + keepAliveSrc + "/" + keepAliveObject)
				if raced {
					req.Header.Set("If-None-Match", "*")
					f.txnCheck = func(*filer_pb.ObjectTransactionRequest) {
						if versioning != s3_constants.VersioningEnabled {
							f.entries[dst] = &filer_pb.Entry{Name: keepAliveObject, Attributes: &filer_pb.FuseAttributes{FileSize: 1}}
							return
						}
						f.entries[dst+".versions"] = &filer_pb.Entry{Name: keepAliveObject + ".versions", IsDirectory: true, Extended: map[string][]byte{
							s3_constants.ExtLatestVersionIdKey:       []byte("other"),
							s3_constants.ExtLatestVersionFileNameKey: []byte("v_other"),
						}}
						f.entries[dst+".versions/v_other"] = &filer_pb.Entry{Name: "v_other", Attributes: &filer_pb.FuseAttributes{FileSize: 1}}
					}
				}
				rr := httptest.NewRecorder()
				s3a.CopyObjectHandler(rr, req)

				wantLocks, wantTxns := 0, 1
				if suspended {
					wantLocks = 1
					if raced {
						wantTxns = 0
					}
				}
				if locks != wantLocks || f.txnCount != wantTxns {
					t.Errorf("the copy took %d locks and %d transactions, want %d and %d", locks, f.txnCount, wantLocks, wantTxns)
				}
				var stored []string
				for name, entry := range f.entries {
					if strings.HasPrefix(name, dst) && slices.Equal(filer_pb.FileIdsString(entry.Chunks), filer_pb.FileIdsString(copied)) {
						stored = append(stored, name)
					}
				}
				if raced {
					if rr.Code != http.StatusPreconditionFailed || len(stored) != 0 {
						t.Errorf("status = %d, copy stored as %v, want 412 and the other request's object", rr.Code, stored)
					}
					if got := f.volume.deleted(); !slices.Equal(slices.Sorted(slices.Values(got)), fidsOf(copied)) {
						t.Errorf("deleted chunks = %v, want the copied chunks %v", got, fidsOf(copied))
					}
					return
				}
				want := dst
				if versioning == s3_constants.VersioningEnabled {
					want = dst + ".versions/" + string(f.entries[dst+".versions"].GetExtended()[s3_constants.ExtLatestVersionFileNameKey])
				}
				if rr.Code != http.StatusOK || !slices.Equal(stored, []string{want}) {
					t.Errorf("status = %d, copy stored as %v, want 200 and %s", rr.Code, stored, want)
				}
			})
		}
	}
}

// Another version is committed between the making of the copy's version id and
// its commit, and has a later id. The copy commits last, so it gets a new id and
// is the current version.
func TestCopyObjectOrdersItsVersionAtTheCommit(t *testing.T) {
	const versions = "/buckets/" + keepAliveDst + "/" + keepAliveObject + ".versions"
	f := &ambiguousPutFiler{volume: startFakeVolumeServer(t), entries: map[string]*filer_pb.Entry{}}
	s3a, _, _ := copyLeakServer(t, f)
	s3a.bucketConfigCache.Set(keepAliveDst, &BucketConfig{Name: keepAliveDst, Ownership: s3_constants.OwnershipObjectWriter, Versioning: s3_constants.VersioningEnabled})
	owner := startFakeFiler(t, f)
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, owner)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{owner}, 1)
	var other string
	f.txnCheck = func(*filer_pb.ObjectTransactionRequest) {
		if other != "" {
			return
		}
		other = generateVersionId(true)
		f.entries[versions] = &filer_pb.Entry{Name: keepAliveObject + ".versions", IsDirectory: true, Extended: map[string][]byte{
			s3_constants.ExtLatestVersionIdKey:       []byte(other),
			s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + other),
		}}
		f.entries[versions+"/v_"+other] = &filer_pb.Entry{Name: "v_" + other, Attributes: &filer_pb.FuseAttributes{FileSize: 1},
			Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(other)}}
	}

	rr := httptest.NewRecorder()
	s3a.CopyObjectHandler(rr, copyObjectRequest("/"+keepAliveSrc+"/"+keepAliveObject))

	id := rr.Header().Get("x-amz-version-id")
	if rr.Code != http.StatusOK || id == "" || f.txnCount != 2 {
		t.Fatalf("status = %d, version %q, %d transactions, want 200 at the second one", rr.Code, id, f.txnCount)
	}
	if latest := string(f.entries[versions].Extended[s3_constants.ExtLatestVersionFileNameKey]); latest != "v_"+id {
		t.Errorf("the current version is %s, want the copy v_%s and not v_%s", latest, id, other)
	}
	for name := range f.entries {
		if strings.HasPrefix(name, versions+"/") && name != versions+"/v_"+id && name != versions+"/v_"+other {
			t.Errorf("the refused commit left %s", name)
		}
	}
}

// A conditional copy whose version keeps being overtaken is not committed
// unguarded: its condition held on a version that would stay current.
func TestCopyObjectConditionalVersionConflict(t *testing.T) {
	const versions = "/buckets/" + keepAliveDst + "/" + keepAliveObject + ".versions"
	f := &ambiguousPutFiler{volume: startFakeVolumeServer(t), entries: map[string]*filer_pb.Entry{}}
	s3a, _, copied := copyLeakServer(t, f)
	s3a.bucketConfigCache.Set(keepAliveDst, &BucketConfig{Name: keepAliveDst, Ownership: s3_constants.OwnershipObjectWriter, Versioning: s3_constants.VersioningEnabled})
	owner := startFakeFiler(t, f)
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, owner)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{owner}, 1)
	f.txnCheck = func(*filer_pb.ObjectTransactionRequest) {
		other := generateVersionId(true)
		f.entries[versions] = &filer_pb.Entry{Name: keepAliveObject + ".versions", IsDirectory: true, Extended: map[string][]byte{
			s3_constants.ExtLatestVersionIdKey:       []byte(other),
			s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + other),
		}}
		f.entries[versions+"/v_"+other] = &filer_pb.Entry{Name: "v_" + other, Attributes: &filer_pb.FuseAttributes{FileSize: 1},
			Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(other)}}
	}

	req := copyObjectRequest("/" + keepAliveSrc + "/" + keepAliveObject)
	req.Header.Set("If-None-Match", `"no-such-etag"`)
	rr := httptest.NewRecorder()
	s3a.CopyObjectHandler(rr, req)

	if rr.Code != http.StatusConflict || f.txnCount != maxLatestGuardAttempts {
		t.Fatalf("status = %d after %d transactions, want 409 after %d", rr.Code, f.txnCount, maxLatestGuardAttempts)
	}
	for name, entry := range f.entries {
		if slices.Equal(filer_pb.FileIdsString(entry.Chunks), filer_pb.FileIdsString(copied)) {
			t.Errorf("the refused copy is stored as %s", name)
		}
	}
	if got := f.volume.deleted(); !slices.Equal(slices.Sorted(slices.Values(got)), fidsOf(copied)) {
		t.Errorf("deleted chunks = %v, want the copied chunks %v", got, fidsOf(copied))
	}
}

// lateFailureFiler applies its first transaction, and answers that the second
// mutation of it failed.
type lateFailureFiler struct {
	*ambiguousPutFiler
	failed atomic.Bool
}

func (f *lateFailureFiler) ObjectTransaction(ctx context.Context, req *filer_pb.ObjectTransactionRequest) (*filer_pb.ObjectTransactionResponse, error) {
	resp, err := f.ambiguousPutFiler.ObjectTransaction(ctx, req)
	if err != nil || f.failed.Swap(true) {
		return resp, err
	}
	second := int32(1)
	return &filer_pb.ObjectTransactionResponse{Error: "mutation 1: failed", FailedMutation: &second}, nil
}

// A versioned copy can fail after it became the latest version. Taking the
// version back also takes back the pointer to it.
func TestCopyObjectRollbackRestoresTheLatestVersion(t *testing.T) {
	const versions = "/buckets/" + keepAliveDst + "/" + keepAliveObject + ".versions"
	earlier := generateVersionId(true)
	f := &ambiguousPutFiler{volume: startFakeVolumeServer(t), entries: map[string]*filer_pb.Entry{
		versions: {Name: keepAliveObject + ".versions", IsDirectory: true, Extended: map[string][]byte{
			s3_constants.ExtLatestVersionIdKey:       []byte(earlier),
			s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + earlier),
		}},
		versions + "/v_" + earlier: {Name: "v_" + earlier, Attributes: &filer_pb.FuseAttributes{},
			Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(earlier)}},
	}}
	s3a, _, _ := copyLeakServer(t, f)
	s3a.bucketConfigCache.Set(keepAliveDst, &BucketConfig{Name: keepAliveDst, Ownership: s3_constants.OwnershipObjectWriter, Versioning: s3_constants.VersioningEnabled})
	owner := startFakeFiler(t, &lateFailureFiler{ambiguousPutFiler: f})
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, owner)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{owner}, 1)

	rr := httptest.NewRecorder()
	s3a.CopyObjectHandler(rr, copyObjectRequest("/"+keepAliveSrc+"/"+keepAliveObject))
	if rr.Code != http.StatusInternalServerError {
		t.Errorf("status = %d, want 500", rr.Code)
	}
	if latest := string(f.entries[versions].Extended[s3_constants.ExtLatestVersionFileNameKey]); latest != "v_"+earlier {
		t.Errorf("latest version is %s, want the earlier v_%s", latest, earlier)
	}
	if f.entries[versions+"/v_"+earlier] == nil {
		t.Error("the earlier version is gone")
	}
	for name := range f.entries {
		if strings.HasPrefix(name, versions+"/") && name != versions+"/v_"+earlier {
			t.Errorf("the failed copy left %s", name)
		}
	}
}

// UploadPartCopy whose part write fails keeps the chunks it copied, for the
// same reason.
func TestCopyObjectPartWriteFailureKeepsCopiedChunks(t *testing.T) {
	volume := startFakeVolumeServer(t)
	s3a, filer, _ := copyLeakServer(t, &ambiguousPutFiler{
		volume: volume, entries: map[string]*filer_pb.Entry{},
		createErr: status.Error(codes.InvalidArgument, "refused"),
	})
	rr := httptest.NewRecorder()
	s3a.CopyObjectPartHandler(rr, partCopyRequest(s3a, filer, nil))
	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500; body %q", rr.Code, rr.Body.String())
	}
	if got := volume.deleted(); len(got) != 0 {
		t.Fatalf("deleted the copied chunks %v after a failed part write", got)
	}
}
