package s3api

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// volumeCompleteFiler answers volume lookups for memCompleteFiler, so the
// chunks a completion deletes by file id reach the fake volume server.
type volumeCompleteFiler struct {
	*memCompleteFiler
	volume *fakeVolumeServer
	// rejectWrites makes the owner refuse every commit transaction on the
	// request's write condition, applying nothing.
	rejectWrites bool
	// afterCreate runs, under the filer's lock, after CreateEntry stored entry.
	afterCreate func(dir string, entry *filer_pb.Entry)
}

func (f *volumeCompleteFiler) CreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	resp, err := f.memCompleteFiler.CreateEntry(ctx, req)
	if err == nil && f.afterCreate != nil {
		f.mu.Lock()
		f.afterCreate(req.Directory, req.Entry)
		f.mu.Unlock()
	}
	return resp, err
}

func (f *volumeCompleteFiler) ObjectTransaction(ctx context.Context, req *filer_pb.ObjectTransactionRequest) (*filer_pb.ObjectTransactionResponse, error) {
	if f.rejectWrites {
		return &filer_pb.ObjectTransactionResponse{ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED, Error: "object exists"}, nil
	}
	return f.memCompleteFiler.ObjectTransaction(ctx, req)
}

func (f *volumeCompleteFiler) LookupVolume(_ context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	resp := &filer_pb.LookupVolumeResponse{LocationsMap: map[string]*filer_pb.Locations{}}
	for _, vid := range req.VolumeIds {
		resp.LocationsMap[vid] = &filer_pb.Locations{Locations: []*filer_pb.Location{{
			Url:       f.volume.httpAddr,
			PublicUrl: f.volume.httpAddr,
			GrpcPort:  f.volume.grpcPort,
		}}}
	}
	return resp, nil
}

const (
	requestedPartFid   = "3,01637037d6"
	unrequestedPartFid = "4,05637037d6"
)

// newUnrequestedPartTestServer stages upload u1 of b/a.bin with part 1, which
// the completions below name, and part 2, which they leave out.
func newUnrequestedPartTestServer(t *testing.T, f *memCompleteFiler, versioning string) (*S3ApiServer, *fakeVolumeServer) {
	t.Helper()
	return newUnrequestedPartTestServerWith(t, &volumeCompleteFiler{memCompleteFiler: f}, versioning)
}

func newUnrequestedPartTestServerWith(t *testing.T, vf *volumeCompleteFiler, versioning string) (*S3ApiServer, *fakeVolumeServer) {
	t.Helper()
	f := vf.memCompleteFiler
	volume := startFakeVolumeServer(t)
	vf.volume = volume
	filerAddr := startFakeFiler(t, vf)
	s3a := newFailoverTestServer(t, filerAddr)
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: versioning})
	uploadsDir := s3a.genUploadsFolder("b")
	f.put(uploadsDir, &filer_pb.Entry{
		Name:        "u1",
		IsDirectory: true,
		Extended:    map[string][]byte{s3_constants.ExtMultipartObjectKey: []byte("a.bin")},
	})
	f.put(uploadsDir+"/u1", &filer_pb.Entry{
		Name:       "0001.part",
		Attributes: &filer_pb.FuseAttributes{FileSize: 11},
		Chunks:     []*filer_pb.FileChunk{{FileId: requestedPartFid, Size: 11}},
		Extended:   map[string][]byte{s3_constants.ExtETagKey: []byte("5eb63bbbe01eeed093cb22bb8f5acdc3")},
	})
	f.put(uploadsDir+"/u1", &filer_pb.Entry{
		Name:       "0002.part",
		Attributes: &filer_pb.FuseAttributes{FileSize: 11},
		Chunks:     []*filer_pb.FileChunk{{FileId: unrequestedPartFid, Size: 11}},
		Extended:   map[string][]byte{s3_constants.ExtETagKey: []byte("0f343b0931126a20f133d67c2b018a3b")},
	})
	return s3a, volume
}

// Parts a completion does not name are not in the object, and once the upload
// is completed nothing can use them: their chunks are deleted, on each path
// that removes the upload directory metadata-only.
func TestCompleteMultipartUploadFreesUnrequestedParts(t *testing.T) {
	for _, tc := range []struct {
		name       string
		versioning string
		routed     bool
	}{
		{name: "directory removed after the commit"},
		{name: "directory removed by the commit transaction", routed: true},
		{name: "versioned commit transaction", versioning: s3_constants.VersioningEnabled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
			s3a, volume := newUnrequestedPartTestServer(t, f, tc.versioning)
			if tc.routed {
				routeToOwner(s3a)
			}

			if _, code := completeU1(s3a); code != s3err.ErrNone {
				t.Fatalf("complete = %v", s3err.GetAPIError(code).Code)
			}
			if _, ok := f.entries[s3a.genUploadsFolder("b")]["u1"]; ok {
				t.Fatal("the upload directory survived the completed upload")
			}
			if got := volume.deleted(); !slices.Equal(got, []string{unrequestedPartFid}) {
				t.Errorf("deleted chunks = %v, want exactly the unrequested part's [%s]", got, unrequestedPartFid)
			}
		})
	}
}

// A completion that fails keeps the upload open with every part, as S3 does,
// so the client can still complete it with a different list. On the routed
// path the commit transaction can refuse the write after the unused attempts
// were deleted; the unrequested part must survive that too.
func TestCompleteMultipartUploadFailureKeepsUnrequestedParts(t *testing.T) {
	t.Run("store failure", func(t *testing.T) {
		f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}, createFailure: status.Error(codes.Internal, "store failed")}
		s3a, volume := newUnrequestedPartTestServer(t, f, "")

		if _, code := completeU1(s3a); code != s3err.ErrInternalError {
			t.Fatalf("complete = %v, want InternalError", s3err.GetAPIError(code).Code)
		}
		assertUnrequestedPartKept(t, s3a, f, volume)
	})
	t.Run("routed commit refused", func(t *testing.T) {
		f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
		s3a, volume := newUnrequestedPartTestServerWith(t, &volumeCompleteFiler{memCompleteFiler: f, rejectWrites: true}, "")
		routeToOwner(s3a)

		if _, code := completeU1(s3a); code != s3err.ErrPreconditionFailed {
			t.Fatalf("complete = %v, want PreconditionFailed", s3err.GetAPIError(code).Code)
		}
		assertUnrequestedPartKept(t, s3a, f, volume)
	})
}

func assertUnrequestedPartKept(t *testing.T, s3a *S3ApiServer, f *memCompleteFiler, volume *fakeVolumeServer) {
	t.Helper()
	if got := volume.deleted(); slices.Contains(got, unrequestedPartFid) {
		t.Errorf("deleted chunks = %v, freed the unrequested part of an open upload", got)
	}
	if deleteData, ok := f.deletedData["0002.part"]; ok {
		t.Errorf("unrequested part entry deleted (with data = %v) while the upload is open", deleteData)
	}
	if _, ok := f.entries[s3a.genUploadsFolder("b")+"/u1"]["0002.part"]; !ok {
		t.Error("the failed completion removed the unrequested part")
	}
}

// routeToOwner sends the object's writes to the one fake filer as its owner.
func routeToOwner(s3a *S3ApiServer) {
	owner := s3a.option.Filers[0]
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, owner)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{owner}, 1)
}

// When another completion of the same upload committed the object, the parts
// this one did not name can be that object's: their data stays.
func TestCompleteMultipartUploadKeepsUnrequestedPartsUnderAnotherAttemptsCommit(t *testing.T) {
	other := &filer_pb.Entry{
		Name:       "a.bin",
		Attributes: &filer_pb.FuseAttributes{FileSize: 22},
		Chunks: []*filer_pb.FileChunk{
			{FileId: requestedPartFid, Size: 11},
			{FileId: unrequestedPartFid, Offset: 11, Size: 11},
		},
		Extended: map[string][]byte{
			s3_constants.SeaweedFSUploadId: []byte("u1"),
			s3_constants.ExtETagKey:        []byte("8a6d5f0e5c8f7b2f4e1d0c9b8a7f6e5d-2"),
		},
	}
	f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}, createFailure: status.Error(codes.Internal, "lost the race"),
		storedOnFailure: func(*filer_pb.Entry) *filer_pb.Entry { return other }}
	s3a, volume := newUnrequestedPartTestServer(t, f, "")

	output, code := completeU1(s3a)
	if code != s3err.ErrNone || output == nil {
		t.Fatalf("complete = %v, want success for the upload's committed object", s3err.GetAPIError(code).Code)
	}
	if got := volume.deleted(); slices.Contains(got, unrequestedPartFid) {
		t.Errorf("deleted chunks = %v, freed a part the committed object holds", got)
	}
}

// A completion without a ring owner commits under the object lock with no
// upload-directory precondition, so a routed completion of the same upload
// can commit after it, name the part it left out and remove the directory.
// Its cleanup then finds the directory gone and another object at the key:
// the part it did not name is that object's, and stays.
func TestCompleteMultipartUploadKeepsUnrequestedPartsWhenAnotherCommitFollows(t *testing.T) {
	f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
	vf := &volumeCompleteFiler{memCompleteFiler: f}
	s3a, volume := newUnrequestedPartTestServerWith(t, vf, "")
	following := &filer_pb.Entry{
		Name:       "a.bin",
		Attributes: &filer_pb.FuseAttributes{FileSize: 22},
		Chunks: []*filer_pb.FileChunk{
			{FileId: requestedPartFid, Size: 11},
			{FileId: unrequestedPartFid, Offset: 11, Size: 11},
		},
		Extended: map[string][]byte{
			s3_constants.SeaweedFSUploadId: []byte("u1"),
			s3_constants.ExtETagKey:        []byte("8a6d5f0e5c8f7b2f4e1d0c9b8a7f6e5d-2"),
		},
	}
	vf.afterCreate = func(dir string, entry *filer_pb.Entry) {
		if entry.Name == "a.bin" && entry != following {
			f.put(dir, following)
			delete(f.entries[s3a.genUploadsFolder("b")], "u1")
		}
	}

	if _, code := completeU1(s3a); code != s3err.ErrNone {
		t.Fatalf("complete = %v", s3err.GetAPIError(code).Code)
	}
	if got := volume.deleted(); slices.Contains(got, unrequestedPartFid) {
		t.Errorf("deleted chunks = %v, freed a part the following commit holds", got)
	}
}

// An unrequested part that holds manifest chunks frees the data chunks the
// manifest lists and the manifest itself.
func TestCompleteMultipartUploadFreesAnUnrequestedPartsManifest(t *testing.T) {
	f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
	s3a, volume := newUnrequestedPartTestServer(t, f, "")
	held := []*filer_pb.FileChunk{
		{Fid: &filer_pb.FileId{VolumeId: 5, FileKey: 1, Cookie: 1}, Offset: 0, Size: 6},
		{Fid: &filer_pb.FileId{VolumeId: 5, FileKey: 2, Cookie: 1}, Offset: 6, Size: 5},
	}
	serialized := []*filer_pb.FileChunk{proto.Clone(held[0]).(*filer_pb.FileChunk), proto.Clone(held[1]).(*filer_pb.FileChunk)}
	filer_pb.BeforeEntrySerialization(serialized)
	manifestData, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: serialized})
	if err != nil {
		t.Fatal(err)
	}
	manifest := &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 6, FileKey: 1, Cookie: 1}, Size: 11, IsChunkManifest: true}
	volume.mu.Lock()
	volume.stored[manifest.GetFileIdString()] = manifestData
	volume.mu.Unlock()
	f.entries[s3a.genUploadsFolder("b")+"/u1"]["0002.part"].Chunks = []*filer_pb.FileChunk{manifest}

	if _, code := completeU1(s3a); code != s3err.ErrNone {
		t.Fatalf("complete = %v", s3err.GetAPIError(code).Code)
	}
	got := volume.deleted()
	slices.Sort(got)
	want := []string{held[0].GetFileIdString(), held[1].GetFileIdString(), manifest.GetFileIdString()}
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("deleted chunks = %v, want the manifest's data chunks and the manifest %v", got, want)
	}
}

// The client waits for the completion it committed, so the cleanup keeps to
// one deadline: a part whose manifest cannot be read in time keeps its chunks,
// and the parts without manifests are freed before any manifest is read.
func TestCompleteMultipartUploadUnrequestedPartsCleanupKeepsToItsDeadline(t *testing.T) {
	f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
	s3a, volume := newUnrequestedPartTestServer(t, f, "")
	defer func(timeout time.Duration) { unrequestedPartsCleanupTimeout = timeout }(unrequestedPartsCleanupTimeout)
	unrequestedPartsCleanupTimeout = 200 * time.Millisecond

	manifest := &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 6, FileKey: 1, Cookie: 1}, Size: 11, IsChunkManifest: true}
	release := make(chan struct{})
	// registered after the volume server's own cleanup, so it runs first and
	// lets the held read finish before the server closes
	t.Cleanup(func() { close(release) })
	volume.beforeRead = func(fid string) {
		if fid == manifest.GetFileIdString() {
			<-release
		}
	}
	f.put(s3a.genUploadsFolder("b")+"/u1", &filer_pb.Entry{
		Name:       "0003.part",
		Attributes: &filer_pb.FuseAttributes{FileSize: 11},
		Chunks:     []*filer_pb.FileChunk{manifest},
		Extended:   map[string][]byte{s3_constants.ExtETagKey: []byte("6f5902ac237024bdd0c176cb93063dc4")},
	})

	start := time.Now()
	if _, code := completeU1(s3a); code != s3err.ErrNone {
		t.Fatalf("complete = %v", s3err.GetAPIError(code).Code)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("completion answered after %v, want the cleanup cut off at its deadline", elapsed)
	}
	if got := volume.deleted(); !slices.Equal(got, []string{unrequestedPartFid}) {
		t.Errorf("deleted chunks = %v, want only the part without manifests [%s]", got, unrequestedPartFid)
	}
}
