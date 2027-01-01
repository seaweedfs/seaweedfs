package s3api

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	leveldb2 "github.com/seaweedfs/seaweedfs/weed/filer/leveldb2"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	weed_server "github.com/seaweedfs/seaweedfs/weed/server"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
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
	// beforeCommit can pause a transaction and simulate a missing upload.
	beforeCommit    func(*filer_pb.ObjectTransactionRequest) bool
	selectedParts   []string
	recoveryGuarded bool
	failRemoval     bool
	// afterCreate runs, under the filer's lock, after CreateEntry stored entry.
	afterCreate func(dir string, entry *filer_pb.Entry)
	// holdLookup makes a lookup of dir/name wait for the caller to give up,
	// at most 3 s, as a filer that stopped answering.
	holdLookup func(dir, name string) bool
	// holdVolumeLookup does the same for every volume lookup.
	holdVolumeLookup bool
}

func (f *volumeCompleteFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if f.holdLookup != nil && f.holdLookup(req.Directory, req.Name) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(3 * time.Second):
			return nil, status.Error(codes.Unavailable, "filer stopped answering")
		}
	}
	return f.memCompleteFiler.LookupDirectoryEntry(ctx, req)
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
	if f.beforeCommit != nil && !f.beforeCommit(req) {
		return &filer_pb.ObjectTransactionResponse{ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED, Error: "upload removed", FailedMutation: proto.Int32(0)}, nil
	}
	if f.rejectWrites {
		return &filer_pb.ObjectTransactionResponse{ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED, Error: "object exists"}, nil
	}
	if f.failRemoval && req.Mutations[0].Type == filer_pb.ObjectMutation_PUT {
		req.Mutations = req.Mutations[:1]
		_, err := f.memCompleteFiler.ObjectTransaction(ctx, req)
		return &filer_pb.ObjectTransactionResponse{Error: "removal failed", FailedMutation: proto.Int32(1)}, err
	}
	resp, err := f.memCompleteFiler.ObjectTransaction(ctx, req)
	if err == nil {
		f.mu.Lock()
		for _, m := range req.Mutations {
			if m.Type == filer_pb.ObjectMutation_DELETE && m.Name == "u1" && m.IsRecursive {
				f.selectedParts = append(f.selectedParts, m.MultipartParts...)
				if len(req.Mutations) == 1 && m.Condition != nil {
					var hasExists, hasChunks bool
					for _, c := range m.Condition.Clauses {
						hasExists = hasExists || c.Kind == filer_pb.WriteCondition_IF_EXISTS
						hasChunks = hasChunks || c.Kind == filer_pb.WriteCondition_IF_CHUNKS_EQUAL
					}
					f.recoveryGuarded = hasExists && hasChunks
				}
			}
		}
		f.mu.Unlock()
	}
	return resp, err
}

func (f *volumeCompleteFiler) LookupVolume(ctx context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	if f.holdVolumeLookup {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(3 * time.Second):
			return nil, status.Error(codes.Unavailable, "filer stopped answering")
		}
	}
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
// so the client can still complete it with a different list. This includes
// a write refused by the routed commit transaction.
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

// An upload of "dir/" becomes a version of that key, inside the directory. The cleanup
// checks the entry the completion wrote, not what the key resolves to, and frees the
// part it did not name.
func TestCompleteMultipartUploadFreesUnrequestedPartsOfASlashKey(t *testing.T) {
	f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
	s3a, volume := newUnrequestedPartTestServer(t, f, s3_constants.VersioningEnabled)
	f.entries[s3a.genUploadsFolder("b")]["u1"].Extended[s3_constants.ExtMultipartObjectKey] = []byte("dir/")

	input := &s3.CompleteMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("dir/"), UploadId: aws.String("u1")}
	parts := &CompleteMultipartUpload{Parts: []CompletedPart{{PartNumber: 1, ETag: `"5eb63bbbe01eeed093cb22bb8f5acdc3"`}}}
	if _, code := s3a.completeMultipartUpload(httptest.NewRequest("POST", "/b/dir/?uploadId=u1", nil), input, parts); code != s3err.ErrNone {
		t.Fatalf("complete = %v", s3err.GetAPIError(code).Code)
	}
	if len(f.entries[s3a.bucketDir("b")+"/dir/"+s3_constants.VersionsFolder]) != 1 {
		t.Fatal("the completion did not write a version of dir/")
	}
	if got := volume.deleted(); !slices.Equal(got, []string{unrequestedPartFid}) {
		t.Errorf("deleted chunks = %v, want exactly the unrequested part's [%s]", got, unrequestedPartFid)
	}
}

// Reading the object back for that check also keeps to the cleanup deadline: a
// filer that stops answering after the commit holds the completion only until
// then, and the parts stay.
func TestCompleteMultipartUploadUnrequestedPartsCheckKeepsToTheDeadline(t *testing.T) {
	f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
	vf := &volumeCompleteFiler{memCompleteFiler: f}
	s3a, volume := newUnrequestedPartTestServerWith(t, vf, "")
	defer func(timeout time.Duration) { unrequestedPartsCleanupTimeout = timeout }(unrequestedPartsCleanupTimeout)
	unrequestedPartsCleanupTimeout = 200 * time.Millisecond
	var committed atomic.Bool
	vf.afterCreate = func(dir string, entry *filer_pb.Entry) {
		if entry.Name == "a.bin" {
			committed.Store(true)
		}
	}
	vf.holdLookup = func(dir, name string) bool { return name == "a.bin" && committed.Load() }

	start := time.Now()
	if _, code := completeU1(s3a); code != s3err.ErrNone {
		t.Fatalf("complete = %v", s3err.GetAPIError(code).Code)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("completion answered after %v, want the check cut off at the cleanup deadline", elapsed)
	}
	if got := volume.deleted(); len(got) != 0 {
		t.Errorf("deleted chunks = %v, want none when the object could not be read back", got)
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

// Each part whose manifests resolve is freed before the next manifest is read,
// so a later read that runs out the deadline does not strand it.
func TestCompleteMultipartUploadFreesEachResolvedUnrequestedPart(t *testing.T) {
	f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
	s3a, volume := newUnrequestedPartTestServer(t, f, "")
	defer func(timeout time.Duration) { unrequestedPartsCleanupTimeout = timeout }(unrequestedPartsCleanupTimeout)
	unrequestedPartsCleanupTimeout = time.Second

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
	resolvable := &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 6, FileKey: 1, Cookie: 1}, Size: 11, IsChunkManifest: true}
	stuck := &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: 1, Cookie: 1}, Size: 11, IsChunkManifest: true}
	volume.mu.Lock()
	volume.stored[resolvable.GetFileIdString()] = manifestData
	volume.mu.Unlock()
	release := make(chan struct{})
	// registered after the volume server's own cleanup, so it runs first
	t.Cleanup(func() { close(release) })
	volume.beforeRead = func(fid string) {
		if fid == stuck.GetFileIdString() {
			<-release
		}
	}
	uploadDir := s3a.genUploadsFolder("b") + "/u1"
	for name, chunk := range map[string]*filer_pb.FileChunk{"0003.part": resolvable, "0004.part": stuck} {
		f.put(uploadDir, &filer_pb.Entry{
			Name:       name,
			Attributes: &filer_pb.FuseAttributes{FileSize: 11},
			Chunks:     []*filer_pb.FileChunk{chunk},
			Extended:   map[string][]byte{s3_constants.ExtETagKey: []byte("6f5902ac237024bdd0c176cb93063dc4")},
		})
	}

	if _, code := completeU1(s3a); code != s3err.ErrNone {
		t.Fatalf("complete = %v", s3err.GetAPIError(code).Code)
	}
	got := volume.deleted()
	slices.Sort(got)
	want := []string{unrequestedPartFid, held[0].GetFileIdString(), held[1].GetFileIdString(), resolvable.GetFileIdString()}
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("deleted chunks = %v, want the plain part, the resolved part's chunks and its manifest %v", got, want)
	}
}

// The cleanup reads the filer on its own deadline through withFilerClient, so
// the deadline running out is not booked as a failure of the filer: more
// expiries than open the circuit leave the filer healthy for other requests.
func TestUnrequestedPartsCleanupDeadlineLeavesTheFilerHealthy(t *testing.T) {
	f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
	vf := &volumeCompleteFiler{memCompleteFiler: f, holdLookup: func(dir, name string) bool { return true }, holdVolumeLookup: true}
	s3a, _ := newUnrequestedPartTestServerWith(t, vf, "")
	filerAddr := s3a.option.Filers[0]

	for attempt := 0; attempt < 5; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		if s3a.holdsCompletedObject(ctx, "", s3a.bucketDir("b"), "a.bin", "u1", nil) {
			t.Fatal("an unanswered read counted as this completion's object")
		}
		cancel()
		ctx, cancel = context.WithTimeout(context.Background(), 50*time.Millisecond)
		s3a.deleteOrphanedChunks(ctx, []*filer_pb.FileChunk{{FileId: unrequestedPartFid}})
		cancel()
	}
	if s3a.filerClient.ShouldSkipUnhealthyFiler(filerAddr) {
		t.Error("the filer was flagged unhealthy for the cleanup's own deadline")
	}
}

// The retry sees a newer attempt for the same part. Until the owner commits,
// either completion can win, so neither may free the other's chunks.
func TestCompleteMultipartUploadRoutedDoesNotDeletePartsBeforeCommit(t *testing.T) {
	const retryFid = "3,02637037d6"
	for _, mode := range []string{"", s3_constants.VersioningEnabled, s3_constants.VersioningSuspended} {
		name := mode
		if name == "" {
			name = "unversioned"
		}
		newAttempt := func(f *memCompleteFiler, dir string) *filer_pb.Entry {
			retry := proto.Clone(f.entries[dir]["0001.part"]).(*filer_pb.Entry)
			retry.Name, retry.CommitTsNs, retry.Chunks[0].FileId = "0001_retry.part", 2, retryFid
			return retry
		}
		t.Run(name+"/concurrent_retry_preserves_committed_chunk", func(t *testing.T) {
			// Stop both requests at the owner, then apply the first PUT and
			// refuse the second on the now missing upload directory.
			f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
			pending := make(chan chan bool)
			vf := &volumeCompleteFiler{memCompleteFiler: f, beforeCommit: func(req *filer_pb.ObjectTransactionRequest) bool {
				gate := make(chan bool, 1)
				pending <- gate
				apply := <-gate
				fid := req.Mutations[0].Entry.Chunks[0].GetFileIdString()
				if apply && fid != requestedPartFid || !apply && fid != retryFid {
					t.Errorf("unexpected part %s for commit=%v", fid, apply)
				}
				return apply
			}}
			s3a, volume := newUnrequestedPartTestServerWith(t, vf, mode)
			routeToOwner(s3a)
			dir := s3a.genUploadsFolder("b") + "/u1"
			delete(f.entries[dir], "0002.part")
			start := func() (chan bool, chan s3err.ErrorCode) {
				done := make(chan s3err.ErrorCode, 1)
				go func() { _, code := completeU1(s3a); done <- code }()
				select {
				case gate := <-pending:
					t.Cleanup(func() { close(gate) })
					return gate, done
				case code := <-done:
					t.Fatalf("completion returned before commit: %v", code)
					return nil, nil
				}
			}
			first, winner := start()
			f.mu.Lock()
			f.put(dir, newAttempt(f, dir))
			f.mu.Unlock()
			second, loser := start()
			first <- true
			code1 := <-winner
			second <- false
			code2 := <-loser
			if code1 != s3err.ErrNone || code2 != s3err.ErrNone {
				t.Fatalf("completions = %v, %v", code1, code2)
			}
			if f.deletedData["0001.part"] || f.deletedData["u1"] || !slices.Equal(vf.selectedParts, []string{"0001.part"}) || slices.Contains(volume.deleted(), requestedPartFid) {
				t.Error("retry freed the committed part")
			}
		})

		t.Run(name+"/precondition_failure_preserves_parts", func(t *testing.T) {
			f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
			vf := &volumeCompleteFiler{memCompleteFiler: f, rejectWrites: true}
			s3a, volume := newUnrequestedPartTestServerWith(t, vf, mode)
			routeToOwner(s3a)
			dir := s3a.genUploadsFolder("b") + "/u1"
			retry := newAttempt(f, dir)
			f.put(dir, retry)
			input := &s3.CompleteMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("a.bin"), UploadId: aws.String("u1")}
			part := CompletedPart{PartNumber: 1, ETag: string(retry.Extended[s3_constants.ExtETagKey])}
			req := httptest.NewRequest("POST", "/b/a.bin?uploadId=u1", nil)
			req.Header.Set("If-None-Match", "*")
			if _, code := s3a.completeMultipartUpload(req, input, &CompleteMultipartUpload{Parts: []CompletedPart{part}}); code != s3err.ErrPreconditionFailed {
				t.Fatalf("completion = %v, want PreconditionFailed", code)
			}
			if f.entries[dir]["0001.part"] == nil || f.entries[dir][retry.Name] == nil || len(volume.deleted()) != 0 {
				t.Error("refused completion discarded an attempt")
			}

			// A retry with two matching attempts selects only the newest entry,
			// and internal reservation metadata must not leak onto the committed object.
			f.entries[s3a.genUploadsFolder("b")]["u1"].Extended["Seaweed-Multipart-Commit-Target"] = []byte("v_prev")
			vf.rejectWrites = false
			vf.failRemoval = mode != s3_constants.VersioningEnabled
			if _, code := s3a.completeMultipartUpload(httptest.NewRequest("POST", "/b/a.bin", nil), input, &CompleteMultipartUpload{Parts: []CompletedPart{part}}); code != s3err.ErrNone {
				t.Fatalf("retry = %v", code)
			}
			if got := volume.deleted(); f.deletedData[retry.Name] || f.deletedData["u1"] || !slices.Equal(vf.selectedParts, []string{retry.Name}) || !slices.Equal(got, []string{unrequestedPartFid}) {
				t.Errorf("deleted entries %v, selected %v, chunks %v; want only the old attempt and part 2 freed", f.deletedData, vf.selectedParts, got)
			}
			if vf.failRemoval && !vf.recoveryGuarded {
				t.Error("partial-commit recovery DELETE did not guard against object replacement")
			}
			var committed *filer_pb.Entry
			if mode == s3_constants.VersioningEnabled {
				for _, e := range f.entries[s3a.bucketDir("b")+"/a.bin"+s3_constants.VersionsFolder] {
					committed = e
				}
			} else {
				committed = f.entries[s3a.bucketDir("b")]["a.bin"]
			}
			if committed == nil {
				t.Fatal("committed object missing")
			}
			if _, leaked := committed.Extended["Seaweed-Multipart-Commit-Target"]; leaked {
				t.Error("internal multipart commit-target key leaked onto committed object")
			}
		})
	}
}

// faultLevelDBStore wraps LevelDB2Store so real FilerServer tests can inject
// failures on DeleteFolderChildren or DeleteEntry for a specific upload path.
type faultLevelDBStore struct {
	leveldb2.LevelDB2Store
	mu              sync.Mutex
	failChildrenDir util.FullPath
	failDeletePath  util.FullPath
	failUpdatePath  util.FullPath
}

var (
	activeFaultStoreMu sync.Mutex
	activeFaultStore   *faultLevelDBStore
)

type faultLevelDBStoreFactory struct {
	*faultLevelDBStore
}

func (f *faultLevelDBStoreFactory) GetName() string { return "s3api_test_fault_leveldb2" }

func (f *faultLevelDBStoreFactory) Initialize(configuration util.Configuration, prefix string) error {
	activeFaultStoreMu.Lock()
	target := activeFaultStore
	activeFaultStoreMu.Unlock()
	if target == nil {
		return fmt.Errorf("missing active fault store")
	}
	f.faultLevelDBStore = target
	return f.LevelDB2Store.Initialize(configuration, prefix)
}

func (f *faultLevelDBStore) DeleteFolderChildren(ctx context.Context, fullpath util.FullPath) error {
	f.mu.Lock()
	fail := f.failChildrenDir != "" && fullpath == f.failChildrenDir
	f.mu.Unlock()
	if fail {
		return fmt.Errorf("injected DeleteFolderChildren failure on %s", fullpath)
	}
	return f.LevelDB2Store.DeleteFolderChildren(ctx, fullpath)
}

func (f *faultLevelDBStore) DeleteEntry(ctx context.Context, fullpath util.FullPath) error {
	f.mu.Lock()
	fail := f.failDeletePath != "" && fullpath == f.failDeletePath
	f.mu.Unlock()
	if fail {
		return fmt.Errorf("injected DeleteEntry failure on %s", fullpath)
	}
	return f.LevelDB2Store.DeleteEntry(ctx, fullpath)
}

func (f *faultLevelDBStore) UpdateEntry(ctx context.Context, entry *filer.Entry) error {
	f.mu.Lock()
	fail := f.failUpdatePath != "" && entry.FullPath == f.failUpdatePath
	f.mu.Unlock()
	if fail {
		return fmt.Errorf("injected UpdateEntry failure on %s", entry.FullPath)
	}
	return f.LevelDB2Store.UpdateEntry(ctx, entry)
}

func (f *faultLevelDBStore) setUpdateFault(path util.FullPath) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failUpdatePath = path
}

func (f *faultLevelDBStore) setFaults(childrenDir, deletePath util.FullPath) {
	f.mu.Lock()
	f.failChildrenDir = childrenDir
	f.failDeletePath = deletePath
	f.mu.Unlock()
}

type fakeOwnerMaster struct {
	master_pb.UnimplementedSeaweedServer
	volume *fakeVolumeServer
}

func (m *fakeOwnerMaster) GetMasterConfiguration(context.Context, *master_pb.GetMasterConfigurationRequest) (*master_pb.GetMasterConfigurationResponse, error) {
	return &master_pb.GetMasterConfigurationResponse{}, nil
}

func (m *fakeOwnerMaster) ListClusterNodes(context.Context, *master_pb.ListClusterNodesRequest) (*master_pb.ListClusterNodesResponse, error) {
	return &master_pb.ListClusterNodesResponse{}, nil
}

func (m *fakeOwnerMaster) LookupVolume(_ context.Context, req *master_pb.LookupVolumeRequest) (*master_pb.LookupVolumeResponse, error) {
	resp := &master_pb.LookupVolumeResponse{VolumeIdLocations: make([]*master_pb.LookupVolumeResponse_VolumeIdLocation, 0, len(req.VolumeOrFileIds))}
	for _, vid := range req.VolumeOrFileIds {
		resp.VolumeIdLocations = append(resp.VolumeIdLocations, &master_pb.LookupVolumeResponse_VolumeIdLocation{
			VolumeOrFileId: vid,
			Locations: []*master_pb.Location{{
				Url:       m.volume.httpAddr,
				PublicUrl: m.volume.httpAddr,
				GrpcPort:  m.volume.grpcPort,
			}},
		})
	}
	return resp, nil
}

func (m *fakeOwnerMaster) Assign(_ context.Context, req *master_pb.AssignRequest) (*master_pb.AssignResponse, error) {
	return &master_pb.AssignResponse{
		Fid:   "9,0100000001",
		Count: 1,
		Location: &master_pb.Location{
			Url:       m.volume.httpAddr,
			PublicUrl: m.volume.httpAddr,
			GrpcPort:  m.volume.grpcPort,
		},
	}, nil
}

func (m *fakeOwnerMaster) KeepConnected(stream master_pb.Seaweed_KeepConnectedServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if err := stream.Send(&master_pb.KeepConnectedResponse{
		VolumeLocation: &master_pb.VolumeLocation{
			Url:       m.volume.httpAddr,
			PublicUrl: m.volume.httpAddr,
			GrpcPort:  m.volume.grpcPort,
			NewVids:   []uint32{3, 4},
		},
	}); err != nil {
		return err
	}
	<-stream.Context().Done()
	return nil
}

// newRealOwnerCompleteTestServer starts a real in-process FilerServer backed by
// faultLevelDBStore, wired over gRPC to S3ApiServer and fakeVolumeServer, with
// upload u1 staged for b/a.bin (part 1 = requestedPartFid, part 2 = unrequestedPartFid).
func newRealOwnerCompleteTestServer(t *testing.T, versioning string) (*S3ApiServer, *faultLevelDBStore, *fakeVolumeServer) {
	t.Helper()
	volume := startFakeVolumeServer(t)

	masterLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen fake master: %v", err)
	}
	masterSrv := grpc.NewServer()
	master_pb.RegisterSeaweedServer(masterSrv, &fakeOwnerMaster{volume: volume})
	go masterSrv.Serve(masterLis)
	t.Cleanup(func() {
		masterSrv.Stop()
		masterLis.Close()
	})
	pb.InvalidateGrpcConnection(masterLis.Addr().String())
	masterPort := masterLis.Addr().(*net.TCPAddr).Port
	masterAddr := pb.NewServerAddress("127.0.0.1", masterPort, masterPort)

	filerLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen real filer: %v", err)
	}
	pb.InvalidateGrpcConnection(filerLis.Addr().String())
	filerPort := filerLis.Addr().(*net.TCPAddr).Port
	filerAddr := pb.NewServerAddress("127.0.0.1", filerPort, filerPort)

	store := &faultLevelDBStore{}
	activeFaultStoreMu.Lock()
	activeFaultStore = store
	activeFaultStoreMu.Unlock()

	origStores := append([]filer.FilerStore(nil), filer.Stores...)
	filer.Stores = append(filer.Stores, &faultLevelDBStoreFactory{})

	v := util.GetViper()
	origLevelDB := v.Get("leveldb2.enabled")
	origFaultEnabled := v.Get("s3api_test_fault_leveldb2.enabled")
	origFaultDir := v.Get("s3api_test_fault_leveldb2.dir")
	v.Set("leveldb2.enabled", false)
	v.Set("s3api_test_fault_leveldb2.enabled", true)
	v.Set("s3api_test_fault_leveldb2.dir", t.TempDir())

	t.Cleanup(func() {
		v.Set("leveldb2.enabled", origLevelDB)
		v.Set("s3api_test_fault_leveldb2.enabled", origFaultEnabled)
		v.Set("s3api_test_fault_leveldb2.dir", origFaultDir)
		filer.Stores = origStores
		activeFaultStoreMu.Lock()
		activeFaultStore = nil
		activeFaultStoreMu.Unlock()
	})

	masters := pb.ServerAddresses(string(masterAddr)).ToServiceDiscovery()
	fs, err := weed_server.NewFilerServer(http.NewServeMux(), http.NewServeMux(), &weed_server.FilerOption{
		Masters:            masters,
		Host:               filerAddr,
		DefaultLevelDbDir:  t.TempDir(),
		DisableHttp:        true,
		DefaultReplication: "000",
	})
	if err != nil {
		t.Fatalf("NewFilerServer: %v", err)
	}
	filerSrv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(filerSrv, fs)
	go filerSrv.Serve(filerLis)
	t.Cleanup(func() {
		filerSrv.Stop()
		filerLis.Close()
		fs.Shutdown()
	})

	s3a := newFailoverTestServer(t, filerAddr)
	s3a.option.BucketsPath = "/buckets"
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: versioning})
	routeToOwner(s3a)

	ctx := context.Background()
	insert := func(e *filer.Entry) {
		if err := store.InsertEntry(ctx, e); err != nil {
			t.Fatalf("InsertEntry %s: %v", e.FullPath, err)
		}
	}
	now := time.Now()
	dirMode := os.ModeDir | 0755
	for _, p := range []string{"/buckets", "/buckets/b", "/buckets/b/.uploads"} {
		insert(&filer.Entry{FullPath: util.FullPath(p), Attr: filer.Attr{Mode: dirMode, Mtime: now, Crtime: now}})
	}
	uploadDir := s3a.genUploadsFolder("b") + "/u1"
	insert(&filer.Entry{
		FullPath: util.FullPath(uploadDir),
		Attr:     filer.Attr{Mode: dirMode, Mtime: now, Crtime: now},
		Extended: map[string][]byte{s3_constants.ExtMultipartObjectKey: []byte("a.bin")},
	})
	insert(&filer.Entry{
		FullPath: util.FullPath(uploadDir + "/0001.part"),
		Attr:     filer.Attr{Mode: 0644, FileSize: 11, Mtime: time.Unix(10, 0), Crtime: time.Unix(10, 0)},
		Chunks:   []*filer_pb.FileChunk{{FileId: requestedPartFid, Size: 11, ModifiedTsNs: 10}},
		Extended: map[string][]byte{s3_constants.ExtETagKey: []byte("5eb63bbbe01eeed093cb22bb8f5acdc3")},
	})
	insert(&filer.Entry{
		FullPath: util.FullPath(uploadDir + "/0002.part"),
		Attr:     filer.Attr{Mode: 0644, FileSize: 11, Mtime: time.Unix(10, 0), Crtime: time.Unix(10, 0)},
		Chunks:   []*filer_pb.FileChunk{{FileId: unrequestedPartFid, Size: 11, ModifiedTsNs: 10}},
		Extended: map[string][]byte{s3_constants.ExtETagKey: []byte("0f343b0931126a20f133d67c2b018a3b")},
	})
	return s3a, store, volume
}

func waitForDeleted(t *testing.T, volume *fakeVolumeServer, want ...string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		got := volume.deleted()
		all := true
		for _, fid := range want {
			if !slices.Contains(got, fid) {
				all = false
				break
			}
		}
		if all {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for volume deletions %v; got %v", want, volume.deleted())
}

func TestCompleteMultipartUploadSuspendedRetry(t *testing.T) {
	const lateAttemptFid = "3,02637037d6"
	for _, tc := range []struct {
		name           string
		deleteMarker   bool
		lateSameETag   bool
		failParentOnly bool
	}{
		{name: "prior_version"},
		{name: "delete_marker", deleteMarker: true},
		{name: "prior_version_late_same_etag", lateSameETag: true},
		{name: "delete_marker_late_same_etag", deleteMarker: true, lateSameETag: true},
		{name: "prior_version_parent_delete_fail", lateSameETag: true, failParentOnly: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a, store, volume := newRealOwnerCompleteTestServer(t, s3_constants.VersioningSuspended)
			ctx := context.Background()
			id := "7c2d"
			if tc.deleteMarker {
				id = "null"
			}
			vDir := util.FullPath(s3a.bucketDir("b") + "/a.bin" + s3_constants.VersionsFolder)
			vFile := s3a.getVersionFileName(id)
			now := time.Now()
			if err := store.InsertEntry(ctx, &filer.Entry{
				FullPath: vDir,
				Attr:     filer.Attr{Mode: os.ModeDir | 0755, Mtime: now, Crtime: now},
				Extended: map[string][]byte{
					s3_constants.ExtLatestVersionIdKey:       []byte(id),
					s3_constants.ExtLatestVersionFileNameKey: []byte(vFile),
				},
			}); err != nil {
				t.Fatal(err)
			}
			priorExt := map[string][]byte{s3_constants.ExtVersionIdKey: []byte(id)}
			if tc.deleteMarker {
				priorExt[s3_constants.ExtDeleteMarkerKey] = []byte("true")
			}
			if err := store.InsertEntry(ctx, &filer.Entry{
				FullPath: vDir.Child(vFile),
				Attr:     filer.Attr{Mode: 0644, Mtime: now, Crtime: now},
				Extended: priorExt,
			}); err != nil {
				t.Fatal(err)
			}

			uploadDir := util.FullPath(s3a.genUploadsFolder("b") + "/u1")
			const olderAttemptFid = "3,00637037d6"
			if tc.failParentOnly {
				// Stage an older superseded attempt so DeleteFolderChildren's
				// partial-delete cleanup can be observed even though parent delete fails.
				if err := store.InsertEntry(ctx, &filer.Entry{
					FullPath: uploadDir.Child("0001_old.part"),
					Attr:     filer.Attr{Mode: 0644, FileSize: 11, Mtime: time.Unix(5, 0), Crtime: time.Unix(5, 0)},
					Chunks:   []*filer_pb.FileChunk{{FileId: olderAttemptFid, Size: 11, ModifiedTsNs: 5}},
					Extended: map[string][]byte{s3_constants.ExtETagKey: []byte("5eb63bbbe01eeed093cb22bb8f5acdc3")},
				}); err != nil {
					t.Fatal(err)
				}
				store.setFaults("", uploadDir)
			} else {
				store.setFaults(uploadDir, "")
			}
			if _, code := completeU1(s3a); code != s3err.ErrInternalError {
				t.Fatalf("partial commit = %v, want InternalError", code)
			}
			if _, err := store.FindEntry(ctx, uploadDir); err != nil {
				t.Fatalf("upload dir should survive failed removal: %v", err)
			}
			if _, err := store.FindEntry(ctx, util.FullPath(s3a.bucketDir("b")+"/a.bin")); err != nil {
				t.Fatalf("hidden null object should survive failed removal: %v", err)
			}

			store.setFaults("", "")
			if tc.lateSameETag {
				// Simulate a retried UploadPart with identical ETag landing before completion retry.
				if err := store.InsertEntry(ctx, &filer.Entry{
					FullPath: uploadDir.Child("0001_late.part"),
					Attr:     filer.Attr{Mode: 0644, FileSize: 11, Mtime: time.Unix(20, 0), Crtime: time.Unix(20, 0)},
					Chunks:   []*filer_pb.FileChunk{{FileId: lateAttemptFid, Size: 11, ModifiedTsNs: 20}},
					Extended: map[string][]byte{s3_constants.ExtETagKey: []byte("5eb63bbbe01eeed093cb22bb8f5acdc3")},
				}); err != nil {
					t.Fatal(err)
				}
			}

			if _, code := completeU1(s3a); code != s3err.ErrNone {
				t.Fatalf("retry = %v", code)
			}
			obj, err := s3a.resolveObjectEntry("b", "a.bin", "")
			if err != nil || len(obj.GetChunks()) != 1 || obj.Chunks[0].GetFileIdString() != requestedPartFid {
				t.Fatalf("retry object = %v, %v; want chunk %s", obj, err, requestedPartFid)
			}
			if _, err := store.FindEntry(ctx, uploadDir); err != filer_pb.ErrNotFound {
				t.Fatalf("upload dir after retry: %v, want ErrNotFound", err)
			}
			wantDeleted := []string{}
			if tc.failParentOnly {
				wantDeleted = append(wantDeleted, olderAttemptFid)
			} else {
				wantDeleted = append(wantDeleted, unrequestedPartFid)
			}
			if tc.lateSameETag {
				wantDeleted = append(wantDeleted, lateAttemptFid)
			}
			if len(wantDeleted) > 0 {
				waitForDeleted(t, volume, wantDeleted...)
			}
			if slices.Contains(volume.deleted(), requestedPartFid) {
				t.Fatalf("committed chunk %s was deleted: %v", requestedPartFid, volume.deleted())
			}
		})
	}
}

// A completion that is sent again makes its object current only if nothing was
// written or deleted after it.
func TestCompleteMultipartUploadSuspendedReplayAfterLaterDelete(t *testing.T) {
	for _, tc := range []struct {
		name         string
		commitMode   string
		unrouted     bool
		priorMarker  bool
		failFinalize bool
		failRemoval  bool
		laterMarker  bool
	}{
		{name: "nothing_later", commitMode: s3_constants.VersioningSuspended},
		{name: "unfinished", commitMode: s3_constants.VersioningSuspended, priorMarker: true, failFinalize: true},
		{name: "unfinished_unrouted", commitMode: s3_constants.VersioningSuspended, unrouted: true, priorMarker: true, failFinalize: true},
		{name: "unfinished_then_deleted", commitMode: s3_constants.VersioningSuspended, priorMarker: true, failFinalize: true, laterMarker: true},
		{name: "unfinished_unrouted_then_deleted", commitMode: s3_constants.VersioningSuspended, unrouted: true, priorMarker: true, failFinalize: true, laterMarker: true},
		{name: "unfinished_removal_then_deleted", commitMode: s3_constants.VersioningSuspended, priorMarker: true, failRemoval: true, laterMarker: true},
		{name: "unversioned_then_deleted", laterMarker: true},
		{name: "finished_then_deleted", commitMode: s3_constants.VersioningSuspended, laterMarker: true},
		{name: "finished_unrouted_then_deleted", commitMode: s3_constants.VersioningSuspended, unrouted: true, laterMarker: true},
		{name: "finished_over_marker_then_deleted", commitMode: s3_constants.VersioningSuspended, priorMarker: true, laterMarker: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a, store, _ := newRealOwnerCompleteTestServer(t, tc.commitMode)
			if tc.unrouted {
				s3a.objectWriteLockClient = nil
			}
			versionsDir := util.FullPath(s3a.bucketDir("b") + "/a.bin" + s3_constants.VersionsFolder)
			createMarker := func() {
				if exists, _ := s3a.exists(s3a.bucketDir("b"), versionsDir.Name(), true); !exists {
					if err := s3a.mkdir(s3a.bucketDir("b"), versionsDir.Name(), nil); err != nil {
						t.Fatal(err)
					}
				}
				if _, _, err := s3a.createDeleteMarker("b", "a.bin"); err != nil {
					t.Fatal(err)
				}
			}
			if tc.priorMarker {
				createMarker()
			}
			wantFirst := s3err.ErrNone
			if tc.failFinalize {
				store.setUpdateFault(versionsDir)
				wantFirst = s3err.ErrInternalError
			}
			if tc.failRemoval {
				store.setFaults(util.FullPath(s3a.genUploadsFolder("b")+"/u1"), "")
				wantFirst = s3err.ErrInternalError
			}
			if _, code := completeU1(s3a); code != wantFirst {
				t.Fatalf("completion = %v, want %v", code, wantFirst)
			}
			store.setUpdateFault("")
			store.setFaults("", "")
			if tc.laterMarker {
				createMarker()
			}
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningSuspended})

			_, code := completeU1(s3a)
			latest, err := s3a.getLatestObjectVersion("b", "a.bin")
			if err != nil {
				t.Fatal(err)
			}
			if tc.laterMarker {
				if code != s3err.ErrNoSuchUpload || !isDeleteMarkerEntry(latest) {
					t.Fatalf("replay = %v, latest = %v; want NoSuchUpload and the delete marker", code, latest)
				}
			} else if code != s3err.ErrNone || string(latest.Extended[s3_constants.SeaweedFSUploadId]) != "u1" {
				t.Fatalf("retry = %v, latest = %v; want the object of the upload", code, latest)
			}
		})
	}
}

// A suspended delete that lands between the read of the latest pointer and the
// commit is older than the stored object, so the retry finishes the upload.
func TestCompleteMultipartUploadSuspendedRetryAfterInterposedNullDelete(t *testing.T) {
	s3a, store, _ := newRealOwnerCompleteTestServer(t, s3_constants.VersioningSuspended)
	versionsDir := util.FullPath(s3a.bucketDir("b") + "/a.bin" + s3_constants.VersionsFolder)
	if err := s3a.mkdir(s3a.bucketDir("b"), versionsDir.Name(), nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s3a.createDeleteMarker("b", "a.bin"); err != nil {
		t.Fatal(err)
	}
	store.setUpdateFault(versionsDir)
	if _, code := completeU1(s3a); code != s3err.ErrInternalError {
		t.Fatalf("completion = %v, want InternalError", code)
	}
	store.setUpdateFault("")
	// The stored object names the older marker, as after a stale read.
	if err := s3a.createNullDeleteMarker("b", "a.bin"); err != nil {
		t.Fatal(err)
	}
	if _, code := completeU1(s3a); code != s3err.ErrNone {
		t.Fatalf("retry = %v, want the object of the upload", code)
	}
	obj, err := s3a.resolveObjectEntry("b", "a.bin", "")
	if err != nil || string(obj.GetExtended()[s3_constants.SeaweedFSUploadId]) != "u1" {
		t.Fatalf("object after the retry = %v, %v", obj, err)
	}
}

// A delete of a key with others below it leaves a directory with the upload id.
func TestCompleteMultipartUploadSuspendedReplayOnBareDirectory(t *testing.T) {
	s3a, store, _ := newRealOwnerCompleteTestServer(t, s3_constants.VersioningSuspended)
	if _, code := completeU1(s3a); code != s3err.ErrNone {
		t.Fatalf("completion = %v", code)
	}
	ctx := context.Background()
	now := time.Now()
	versionsDir := util.FullPath(s3a.bucketDir("b") + "/a.bin" + s3_constants.VersionsFolder)
	marker := versionsDir.Child(s3a.getVersionFileName("null"))
	dirAttr := filer.Attr{Mode: os.ModeDir | 0755, Mtime: now, Crtime: now}
	for _, e := range []*filer.Entry{
		{FullPath: util.FullPath(s3a.toFilerPath("b", "a.bin")), Attr: dirAttr, Extended: map[string][]byte{s3_constants.SeaweedFSUploadId: []byte("u1")}},
		{FullPath: versionsDir, Attr: dirAttr},
		{FullPath: marker, Attr: filer.Attr{Mode: 0644, Mtime: now, Crtime: now}, Extended: map[string][]byte{
			s3_constants.ExtVersionIdKey: []byte("null"), s3_constants.ExtDeleteMarkerKey: []byte("true"),
		}},
	} {
		if err := store.InsertEntry(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	if _, code := completeU1(s3a); code != s3err.ErrNoSuchUpload {
		t.Fatalf("replay = %v, want NoSuchUpload", code)
	}
	if _, err := store.FindEntry(ctx, marker); err != nil {
		t.Fatalf("null delete marker after the replay: %v", err)
	}
}

func TestCompleteMultipartUploadRoutedInterposedReplay(t *testing.T) {
	const lateAttemptFid = "3,02637037d6"
	for _, tc := range []struct {
		name string
		mode string
	}{
		{name: "unversioned", mode: ""},
		{name: "suspended", mode: s3_constants.VersioningSuspended},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a, store, volume := newRealOwnerCompleteTestServer(t, tc.mode)
			ctx := context.Background()
			uploadDir := util.FullPath(s3a.genUploadsFolder("b") + "/u1")
			// Stage a newer attempt for part 1 so the winner commits lateAttemptFid and
			// requestedPartFid (0001.part) is the superseded attempt that must be reclaimed.
			if err := store.InsertEntry(ctx, &filer.Entry{
				FullPath: uploadDir.Child("0001_late.part"),
				Attr:     filer.Attr{Mode: 0644, FileSize: 11, Mtime: time.Unix(20, 0), Crtime: time.Unix(20, 0)},
				Chunks:   []*filer_pb.FileChunk{{FileId: lateAttemptFid, Size: 11, ModifiedTsNs: 20}},
				Extended: map[string][]byte{s3_constants.ExtETagKey: []byte("5eb63bbbe01eeed093cb22bb8f5acdc3")},
			}); err != nil {
				t.Fatal(err)
			}
			// Fail Mutation 1 (and skip winner's immediate recovery by keeping the fault active
			// through the first call) so the committed object is visible while .uploads/u1 stays intact.
			store.setFaults(uploadDir, "")
			if _, code := completeU1(s3a); code != s3err.ErrNone {
				t.Fatalf("winner completion = %v, want ErrNone (visible commit)", code)
			}
			if _, err := store.FindEntry(ctx, uploadDir); err != nil {
				t.Fatalf("upload dir should still exist before replay: %v", err)
			}
			// Clear the fault and issue an intervening replay: it must match committed.Chunks
			// and reclaim the superseded attempt (requestedPartFid) while keeping lateAttemptFid.
			store.setFaults("", "")
			if _, code := completeU1(s3a); code != s3err.ErrNone {
				t.Fatalf("interposed replay = %v, want ErrNone", code)
			}
			if _, err := store.FindEntry(ctx, uploadDir); err != filer_pb.ErrNotFound {
				t.Fatalf("upload dir after replay: %v, want ErrNotFound", err)
			}
			waitForDeleted(t, volume, requestedPartFid)
			if slices.Contains(volume.deleted(), lateAttemptFid) {
				t.Fatalf("committed chunk %s was deleted by replay: %v", lateAttemptFid, volume.deleted())
			}
		})
	}
}
