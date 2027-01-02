package s3api

import (
	"context"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// memCompleteFiler keeps entries in memory. A failing CreateEntry still
// stores what storedOnFailure returns, and a failing ObjectTransaction still
// applies its mutations, as a filer whose commit landed before the call failed.
type memCompleteFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu              sync.Mutex
	entries         map[string]map[string]*filer_pb.Entry
	createFailure   error
	storedOnFailure func(*filer_pb.Entry) *filer_pb.Entry
	deletedData     map[string]bool
	// before, when set, runs before a call on the directory is answered
	before func(call, dir string)
}

func (f *memCompleteFiler) put(dir string, entry *filer_pb.Entry) {
	if f.entries[dir] == nil {
		f.entries[dir] = map[string]*filer_pb.Entry{}
	}
	f.entries[dir][entry.Name] = entry
}

func (f *memCompleteFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if f.before != nil {
		f.before("lookup", req.Directory)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if entry := f.entries[req.Directory][req.Name]; entry != nil {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: entry}, nil
	}
	return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
}

// ListEntries pages like the filer: in name order, from StartFromFileName on,
// at most Limit entries.
func (f *memCompleteFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	if f.before != nil {
		f.before("list", req.Directory)
	}
	f.mu.Lock()
	var entries []*filer_pb.Entry
	for name, entry := range f.entries[req.Directory] {
		if !strings.HasPrefix(name, req.Prefix) {
			continue
		}
		if req.StartFromFileName != "" && (name < req.StartFromFileName || name == req.StartFromFileName && !req.InclusiveStartFrom) {
			continue
		}
		entries = append(entries, entry)
	}
	f.mu.Unlock()
	slices.SortFunc(entries, func(a, b *filer_pb.Entry) int { return strings.Compare(a.Name, b.Name) })
	if req.Limit > 0 && len(entries) > int(req.Limit) {
		entries = entries[:req.Limit]
	}
	for _, entry := range entries {
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: entry}); err != nil {
			return err
		}
	}
	return nil
}

func (f *memCompleteFiler) CreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.createFailure == nil {
		f.put(req.Directory, req.Entry)
		return &filer_pb.CreateEntryResponse{}, nil
	}
	if f.storedOnFailure != nil {
		if entry := f.storedOnFailure(req.Entry); entry != nil {
			f.put(req.Directory, entry)
		}
	}
	return nil, f.createFailure
}

func (f *memCompleteFiler) DeleteEntry(ctx context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.remove(req.Directory, req.Name, req.IsDeleteData)
	return &filer_pb.DeleteEntryResponse{}, nil
}

func (f *memCompleteFiler) remove(dir, name string, isDeleteData bool) {
	delete(f.entries[dir], name)
	if f.deletedData == nil {
		f.deletedData = map[string]bool{}
	}
	f.deletedData[name] = isDeleteData
}

// ObjectTransaction applies PUT and DELETE as given and points a recompute at
// the transaction's PUT, the newest version; without a PUT the recompute scans
// by name as the filer does.
func (f *memCompleteFiler) ObjectTransaction(ctx context.Context, req *filer_pb.ObjectTransactionRequest) (*filer_pb.ObjectTransactionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var put *filer_pb.Entry
	for _, m := range req.Mutations {
		switch m.Type {
		case filer_pb.ObjectMutation_PUT:
			put = m.Entry
			f.put(m.Directory, m.Entry)
		case filer_pb.ObjectMutation_DELETE:
			f.remove(m.Directory, m.Name, m.IsDeleteData)
			if m.RemoveEmptyParent && len(f.entries[m.Directory]) == 0 {
				dir, name := util.FullPath(m.Directory).DirAndName()
				delete(f.entries[dir], name)
			}
		case filer_pb.ObjectMutation_RECOMPUTE_LATEST:
			if put == nil {
				f.recomputeLatest(m)
				continue
			}
			f.put(m.Directory, &filer_pb.Entry{Name: m.Name, IsDirectory: true, Extended: map[string][]byte{
				s3_constants.ExtLatestVersionIdKey:       put.Extended[s3_constants.ExtVersionIdKey],
				s3_constants.ExtLatestVersionFileNameKey: []byte(put.Name),
			}})
		}
	}
	if f.createFailure != nil {
		return nil, f.createFailure
	}
	return &filer_pb.ObjectTransactionResponse{}, nil
}

func (f *memCompleteFiler) recomputeLatest(m *filer_pb.ObjectMutation) {
	rc := m.Recompute
	pointer := f.entries[m.Directory][m.Name]
	if pointer == nil || rc.OnlyIfCurrentName != "" && string(pointer.Extended[rc.NameToKey]) != rc.OnlyIfCurrentName {
		return
	}
	if pointer.Extended == nil {
		pointer.Extended = map[string][]byte{}
	}
	var chosen *filer_pb.Entry
	for name, entry := range f.entries[rc.ScanDir] {
		if name != rc.ExcludeName && (chosen == nil || (name > chosen.Name) == rc.Descending) {
			chosen = entry
		}
	}
	delete(pointer.Extended, rc.NameToKey)
	for pointerKey, sourceKey := range rc.CopyExtended {
		delete(pointer.Extended, pointerKey)
		if chosen != nil && chosen.Extended[sourceKey] != nil {
			pointer.Extended[pointerKey] = chosen.Extended[sourceKey]
		}
	}
	if chosen != nil {
		pointer.Extended[rc.NameToKey] = []byte(chosen.Name)
	}
}

func newCompleteTestServer(t *testing.T, f *memCompleteFiler) *S3ApiServer {
	t.Helper()
	s3a := newFailoverTestServer(t, startFakeFiler(t, f))
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b"})
	uploadsDir := s3a.genUploadsFolder("b")
	f.put(uploadsDir, &filer_pb.Entry{
		Name:        "u1",
		IsDirectory: true,
		Extended:    map[string][]byte{s3_constants.ExtMultipartObjectKey: []byte("a.bin")},
	})
	f.put(uploadsDir+"/u1", &filer_pb.Entry{
		Name:       "0001.part",
		Attributes: &filer_pb.FuseAttributes{FileSize: 11},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 11}},
		Extended:   map[string][]byte{s3_constants.ExtETagKey: []byte("5eb63bbbe01eeed093cb22bb8f5acdc3")},
	})
	// An earlier upload of part 1 the completion does not use.
	f.put(uploadsDir+"/u1", &filer_pb.Entry{
		Name:       "0001_old.part",
		Attributes: &filer_pb.FuseAttributes{FileSize: 11},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 11}},
		Extended:   map[string][]byte{s3_constants.ExtETagKey: []byte("0f343b0931126a20f133d67c2b018a3b")},
	})
	return s3a
}

func completionOfU1() (*s3.CompleteMultipartUploadInput, *CompleteMultipartUpload) {
	input := &s3.CompleteMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("a.bin"), UploadId: aws.String("u1")}
	return input, &CompleteMultipartUpload{Parts: []CompletedPart{{PartNumber: 1, ETag: `"5eb63bbbe01eeed093cb22bb8f5acdc3"`}}}
}

func completeU1(s3a *S3ApiServer) (*CompleteMultipartUploadResult, s3err.ErrorCode) {
	input, parts := completionOfU1()
	return s3a.completeMultipartUpload(httptest.NewRequest("POST", "/b/a.bin?uploadId=u1", nil), input, parts)
}

// A completion whose commit landed but whose call failed answers success, as
// its retry would, instead of a 500 the client cannot interpret.
func TestCompleteMultipartUploadCommittedDespiteFailure(t *testing.T) {
	f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}, createFailure: status.Error(codes.Internal, "response lost after commit"),
		storedOnFailure: func(entry *filer_pb.Entry) *filer_pb.Entry { return entry }}
	s3a := newCompleteTestServer(t, f)

	output, code := completeU1(s3a)
	if code != s3err.ErrNone || output == nil {
		t.Fatalf("code = %v, want success for the committed object", s3err.GetAPIError(code).Code)
	}
	entry := f.entries[s3a.bucketDir("b")]["a.bin"]
	if entry == nil || string(entry.Extended[s3_constants.SeaweedFSUploadId]) != "u1" {
		t.Fatalf("object entry = %v, want the committed upload u1", entry)
	}
	if got, want := aws.StringValue(output.ETag), getEtagFromEntry(entry); got != want {
		t.Errorf("ETag = %s, want the committed object's %s", got, want)
	}
	if _, ok := f.entries[s3a.genUploadsFolder("b")]["u1"]; ok {
		t.Error("the upload directory survived the completed upload")
	}
	if deleteData, ok := f.deletedData["0001_old.part"]; !ok || !deleteData {
		t.Errorf("unused part deleted = %v, with data = %v; want its data freed as on success", ok, deleteData)
	}
	if deleteData, ok := f.deletedData["u1"]; !ok || deleteData {
		t.Errorf("upload directory deleted = %v, with data = %v; want metadata only, its parts are the object's", ok, deleteData)
	}
}

// assigningCompleteFiler is a memCompleteFiler that manifests can be saved through.
type assigningCompleteFiler struct {
	*memCompleteFiler
	volumes *ambiguousPutFiler
}

func (f *assigningCompleteFiler) AssignVolume(ctx context.Context, req *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	return f.volumes.AssignVolume(ctx, req)
}

func (f *assigningCompleteFiler) LookupVolume(ctx context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	return f.volumes.LookupVolume(ctx, req)
}

// A filer can fail after it stored the object, and another one may not know the object
// yet, so not finding it does not free the manifests it may hold.
func TestCompleteMultipartUploadFailureKeepsManifests(t *testing.T) {
	util_http.InitGlobalHttpClient()
	for _, versioning := range []string{"", s3_constants.VersioningSuspended} {
		for _, failure := range []codes.Code{codes.Unavailable, codes.Internal} {
			t.Run(versioning+failure.String(), func(t *testing.T) {
				volume := startFakeVolumeServer(t)
				f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}, createFailure: status.Error(failure, "failed")}
				s3a := newCompleteTestServer(t, f)
				addr := startFakeFiler(t, &assigningCompleteFiler{f, &ambiguousPutFiler{volume: volume}})
				s3a.option.Filers = []pb.ServerAddress{addr}
				s3a.filerClient = wdclient.NewFilerClient(s3a.option.Filers, s3a.option.GrpcDialOption, "")
				s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: versioning})
				part := f.entries[s3a.genUploadsFolder("b")+"/u1"]["0001.part"]
				part.Chunks = nil
				for i := range filer.SmallChunkManifestBatch {
					part.Chunks = append(part.Chunks, &filer_pb.FileChunk{FileId: fmt.Sprintf("3,%x01637037d6", i+1), Offset: int64(i), Size: 1})
				}
				part.Attributes.FileSize = filer.SmallChunkManifestBatch

				if _, code := completeU1(s3a); code != s3err.ErrInternalError {
					t.Fatalf("code = %v, want InternalError", s3err.GetAPIError(code).Code)
				}
				if volume.uploads != 1 {
					t.Fatalf("saved %d manifests, want 1", volume.uploads)
				}
				if got := volume.deleted(); len(got) != 0 {
					t.Errorf("deleted chunks = %v, want none", got)
				}
			})
		}
	}
}

// bucketlessCompleteFiler loses the bucket, and the upload with it, as the
// completion commits.
type bucketlessCompleteFiler struct {
	*assigningCompleteFiler
	deleteBucket func()
}

func (f *bucketlessCompleteFiler) CreateEntry(context.Context, *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.deleteBucket()
	return &filer_pb.CreateEntryResponse{Error: filer_pb.ErrBucketDeleted.Error(), ErrorCode: filer_pb.FilerError_BUCKET_DELETED}, nil
}

func (f *bucketlessCompleteFiler) ObjectTransaction(context.Context, *filer_pb.ObjectTransactionRequest) (*filer_pb.ObjectTransactionResponse, error) {
	f.deleteBucket()
	return &filer_pb.ObjectTransactionResponse{Error: filer_pb.ErrBucketDeleted.Error(), ErrorCode: filer_pb.FilerError_BUCKET_DELETED}, nil
}

func TestCompleteMultipartUploadIntoDeletedBucketFreesManifests(t *testing.T) {
	util_http.InitGlobalHttpClient()
	for _, versioning := range []string{"", s3_constants.VersioningSuspended, s3_constants.VersioningEnabled} {
		t.Run(versioning, func(t *testing.T) {
			volume := startFakeVolumeServer(t)
			f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
			s3a := newCompleteTestServer(t, f)
			uploads := s3a.genUploadsFolder("b")
			addr := startFakeFiler(t, &bucketlessCompleteFiler{&assigningCompleteFiler{f, &ambiguousPutFiler{volume: volume}}, func() {
				f.mu.Lock()
				defer f.mu.Unlock()
				delete(f.entries, uploads)
				delete(f.entries, uploads+"/u1")
			}})
			s3a.option.Filers = []pb.ServerAddress{addr}
			s3a.filerClient = wdclient.NewFilerClient(s3a.option.Filers, s3a.option.GrpcDialOption, "")
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: versioning})
			part := f.entries[uploads+"/u1"]["0001.part"]
			part.Chunks = nil
			for i := range filer.SmallChunkManifestBatch {
				part.Chunks = append(part.Chunks, &filer_pb.FileChunk{FileId: fmt.Sprintf("3,%x01637037d6", i+1), Offset: int64(i), Size: 1})
			}
			part.Attributes.FileSize = filer.SmallChunkManifestBatch

			if _, code := completeU1(s3a); code != s3err.ErrNoSuchBucket {
				t.Errorf("code = %v, want NoSuchBucket", s3err.GetAPIError(code).Code)
			}
			if got := volume.deleted(); volume.uploads != 1 || len(got) != 1 {
				t.Errorf("saved %d manifests and deleted %v, want the one manifest deleted", volume.uploads, got)
			}
		})
	}
}

// A client that gives up waiting for a completion sends it again. The two run
// side by side, and the first one commits the object and removes the upload
// between the second one's look for the object and its look for the upload.
func TestCompleteMultipartUploadSentTwiceAtOnce(t *testing.T) {
	for _, versioning := range []string{"", s3_constants.VersioningEnabled, s3_constants.VersioningSuspended} {
		for _, gap := range []struct{ call, dir string }{{"list", "/u1"}, {"lookup", ""}} {
			t.Run(versioning+" "+gap.call, func(t *testing.T) {
				f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
				s3a := newCompleteTestServer(t, f)
				s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: versioning})

				var first *CompleteMultipartUploadResult
				var firstCode s3err.ErrorCode
				var sent atomic.Bool
				f.before = func(call, dir string) {
					if call == gap.call && dir == s3a.genUploadsFolder("b")+gap.dir && sent.CompareAndSwap(false, true) {
						first, firstCode = completeU1(s3a)
					}
				}
				second, code := completeU1(s3a)
				if !sent.Load() || firstCode != s3err.ErrNone || code != s3err.ErrNone {
					t.Fatalf("answers = %s and %s, want success for both", s3err.GetAPIError(firstCode).Code, s3err.GetAPIError(code).Code)
				}
				if aws.StringValue(second.ETag) != aws.StringValue(first.ETag) || aws.StringValue(second.VersionId) != aws.StringValue(first.VersionId) {
					t.Errorf("the second answer names %s version %q, the first %s version %q", aws.StringValue(second.ETag), aws.StringValue(second.VersionId), aws.StringValue(first.ETag), aws.StringValue(first.VersionId))
				}
				if versions := f.entries[s3a.bucketDir("b")+"/a.bin"+s3_constants.VersionsFolder]; versioning == s3_constants.VersioningEnabled && len(versions) != 1 {
					t.Errorf("%d versions stored, want 1", len(versions))
				}
			})
		}
	}
}

// The recovered completion is the commit's only answer, so it carries the
// commit to the event; one answered from another attempt's commit does not.
func TestCompleteMultipartUploadCommittedDespiteFailureNotesTheCommit(t *testing.T) {
	other := &filer_pb.Entry{
		Name:       "a.bin",
		Attributes: &filer_pb.FuseAttributes{FileSize: 11},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 11}},
		Extended:   map[string][]byte{s3_constants.SeaweedFSUploadId: []byte("u1")},
	}
	const ownerStamp = 1796165098673197123
	for _, c := range []struct {
		name      string
		stored    func(*filer_pb.Entry) *filer_pb.Entry
		want      bool
		wantStamp int64
	}{
		{"own commit", func(entry *filer_pb.Entry) *filer_pb.Entry {
			entry.CommitTsNs = ownerStamp
			return entry
		}, true, ownerStamp},
		{"own commit from a filer without commit stamps", func(entry *filer_pb.Entry) *filer_pb.Entry { return entry }, true, 0},
		{"another attempt's commit", func(*filer_pb.Entry) *filer_pb.Entry { return other }, false, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}, createFailure: status.Error(codes.Internal, "response lost after commit"), storedOnFailure: c.stored}
			s3a := newCompleteTestServer(t, f)
			input := &s3.CompleteMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("a.bin"), UploadId: aws.String("u1")}
			parts := &CompleteMultipartUpload{Parts: []CompletedPart{{PartNumber: 1, ETag: `"5eb63bbbe01eeed093cb22bb8f5acdc3"`}}}
			r, commit := withObjectCommit(httptest.NewRequest("POST", "/b/a.bin?uploadId=u1", nil))
			if _, code := s3a.completeMultipartUpload(r, input, parts); code != s3err.ErrNone {
				t.Fatalf("code = %v, want success", s3err.GetAPIError(code).Code)
			}
			if commit.committed() != c.want {
				t.Fatalf("committed = %v, want %v", commit.committed(), c.want)
			}
			logTsNs, size := commit.noted()
			if c.want && size != 11 {
				t.Errorf("noted size %d, want 11", size)
			}
			// the stored entry's commit stamp sequences the event, as the routed commit's would have
			if logTsNs != c.wantStamp {
				t.Errorf("noted stamp %d, want %d", logTsNs, c.wantStamp)
			}
		})
	}
}

func newVersionedCommitTestServer(t *testing.T, versioning string) (*S3ApiServer, *memCompleteFiler) {
	t.Helper()
	f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
	s3a := newFailoverTestServer(t, startFakeFiler(t, f))
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: versioning})
	return s3a, f
}

func pointLatestVersion(f *memCompleteFiler, s3a *S3ApiServer, versionId string, version *filer_pb.Entry) {
	f.put(s3a.bucketDir("b"), &filer_pb.Entry{Name: "a.bin" + s3_constants.VersionsFolder, IsDirectory: true, Extended: map[string][]byte{
		s3_constants.ExtLatestVersionIdKey:       []byte(versionId),
		s3_constants.ExtLatestVersionFileNameKey: []byte(version.Name),
	}})
	f.put(s3a.bucketDir("b")+"/a.bin"+s3_constants.VersionsFolder, version)
}

// On a versioned bucket the committed version is read through the latest
// pointer, and the answer carries its version id and checksum.
func TestCommittedCompletionReadsTheLatestVersion(t *testing.T) {
	s3a, f := newVersionedCommitTestServer(t, s3_constants.VersioningEnabled)
	pointLatestVersion(f, s3a, "3a1b", &filer_pb.Entry{Name: "v_3a1b", Attributes: &filer_pb.FuseAttributes{FileSize: 11}, Extended: map[string][]byte{
		s3_constants.SeaweedFSUploadId:    []byte("u1"),
		s3_constants.ExtVersionIdKey:      []byte("3a1b"),
		s3_constants.ExtETagKey:           []byte("8a6d5f0e5c8f7b2f4e1d0c9b8a7f6e5d-1"),
		s3_constants.ExtChecksumAlgorithm: []byte(s3_constants.AmzChecksumCRC32C),
		s3_constants.ExtChecksumValue:     []byte("fx4FQw==-1"),
		s3_constants.ExtChecksumType:      []byte(s3_constants.ChecksumTypeComposite),
	}})

	input := &s3.CompleteMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("a.bin"), UploadId: aws.String("u1")}
	output, entry := s3a.committedCompletion(httptest.NewRequest("POST", "/b/a.bin?uploadId=u1", nil), input)
	if output == nil || entry == nil {
		t.Fatal("did not find the committed version")
	}
	if got := aws.StringValue(output.VersionId); got != "3a1b" {
		t.Errorf("VersionId = %q, want 3a1b", got)
	}
	if output.ChecksumCRC32C != "fx4FQw==-1" || output.ChecksumType != s3_constants.ChecksumTypeComposite {
		t.Errorf("checksum = %q %q, want the committed version's", output.ChecksumCRC32C, output.ChecksumType)
	}
}

// A versioned finalize whose transaction landed but whose call failed answers
// with the committed version's id and checksum.
func TestCompleteMultipartUploadVersionedCommittedDespiteFailure(t *testing.T) {
	f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}, createFailure: status.Error(codes.Internal, "response lost after commit")}
	s3a := newCompleteTestServer(t, f)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled})
	uploadsDir := s3a.genUploadsFolder("b")
	f.entries[uploadsDir]["u1"].Extended[s3_constants.ExtChecksumAlgorithm] = []byte(s3_constants.AmzChecksumCRC32C)
	part := f.entries[uploadsDir+"/u1"]["0001.part"]
	part.Extended[s3_constants.ExtChecksumAlgorithm] = []byte(s3_constants.AmzChecksumCRC32C)
	part.Extended[s3_constants.ExtChecksumValue] = []byte("yZRlqg==")

	input := &s3.CompleteMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("a.bin"), UploadId: aws.String("u1")}
	parts := &CompleteMultipartUpload{Parts: []CompletedPart{{PartNumber: 1, ETag: `"5eb63bbbe01eeed093cb22bb8f5acdc3"`, ChecksumResult: ChecksumResult{ChecksumCRC32C: "yZRlqg=="}}}}
	output, code := s3a.completeMultipartUpload(httptest.NewRequest("POST", "/b/a.bin?uploadId=u1", nil), input, parts)
	if code != s3err.ErrNone || output == nil {
		t.Fatalf("code = %v, want success for the committed version", s3err.GetAPIError(code).Code)
	}
	pointer := f.entries[s3a.bucketDir("b")]["a.bin"+s3_constants.VersionsFolder]
	version := f.entries[s3a.bucketDir("b")+"/a.bin"+s3_constants.VersionsFolder][string(pointer.Extended[s3_constants.ExtLatestVersionFileNameKey])]
	if version == nil {
		t.Fatal("the transaction did not store the version")
	}
	if got, want := aws.StringValue(output.VersionId), string(version.Extended[s3_constants.ExtVersionIdKey]); got == "" || got != want {
		t.Errorf("VersionId = %q, want the committed version's %q", got, want)
	}
	if got, want := output.ChecksumCRC32C, string(version.Extended[s3_constants.ExtChecksumValue]); got == "" || got != want {
		t.Errorf("ChecksumCRC32C = %q, want the committed version's %q", got, want)
	}
	if output.ChecksumType != s3_constants.ChecksumTypeComposite {
		t.Errorf("ChecksumType = %q, want %q", output.ChecksumType, s3_constants.ChecksumTypeComposite)
	}
}

// Suspended versioning whose null write left the delete marker current reads
// as deleted, so the upload's object behind it is not a completed answer.
func TestCommittedCompletionBehindADeleteMarker(t *testing.T) {
	s3a, f := newVersionedCommitTestServer(t, s3_constants.VersioningSuspended)
	f.put(s3a.bucketDir("b"), &filer_pb.Entry{Name: "a.bin", Attributes: &filer_pb.FuseAttributes{FileSize: 11}, Extended: map[string][]byte{
		s3_constants.SeaweedFSUploadId: []byte("u1"),
		s3_constants.ExtVersionIdKey:   []byte("null"),
	}})
	pointLatestVersion(f, s3a, "7c2d", &filer_pb.Entry{Name: "v_7c2d", Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
		s3_constants.ExtVersionIdKey:    []byte("7c2d"),
		s3_constants.ExtDeleteMarkerKey: []byte("true"),
	}})

	input := &s3.CompleteMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("a.bin"), UploadId: aws.String("u1")}
	if output, _ := s3a.committedCompletion(httptest.NewRequest("POST", "/b/a.bin?uploadId=u1", nil), input); output != nil {
		t.Fatalf("answered %+v for a key that reads as deleted", output)
	}
}

// The object found may be another attempt's commit of the same upload, whose
// parts this attempt can count as unused: their data must stay.
func TestCompleteMultipartUploadKeepsPartDataUnderAnotherAttemptsCommit(t *testing.T) {
	other := &filer_pb.Entry{
		Name:       "a.bin",
		Attributes: &filer_pb.FuseAttributes{FileSize: 11},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 11}},
		Extended: map[string][]byte{
			s3_constants.SeaweedFSUploadId: []byte("u1"),
			s3_constants.ExtETagKey:        []byte("8a6d5f0e5c8f7b2f4e1d0c9b8a7f6e5d-1"),
		},
	}
	f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}, createFailure: status.Error(codes.Internal, "lost the race"),
		storedOnFailure: func(*filer_pb.Entry) *filer_pb.Entry { return other }}
	s3a := newCompleteTestServer(t, f)

	output, code := completeU1(s3a)
	if code != s3err.ErrNone || output == nil {
		t.Fatalf("code = %v, want success for the upload's committed object", s3err.GetAPIError(code).Code)
	}
	if got, want := aws.StringValue(output.ETag), getEtagFromEntry(other); got != want {
		t.Errorf("ETag = %s, want the committed object's %s", got, want)
	}
	if deleteData, ok := f.deletedData["0001_old.part"]; ok && deleteData {
		t.Error("freed the data of a part the committed object references")
	}
}

// A failure that left another object at the key still reports the failure.
func TestCompleteMultipartUploadFailureOverAnotherObject(t *testing.T) {
	f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}, createFailure: status.Error(codes.Internal, "store failed")}
	s3a := newCompleteTestServer(t, f)
	f.put(s3a.bucketDir("b"), &filer_pb.Entry{Name: "a.bin", Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{s3_constants.SeaweedFSUploadId: []byte("u0")}})

	if output, code := completeU1(s3a); code != s3err.ErrInternalError || output != nil {
		t.Fatalf("code = %v, output = %v, want InternalError", s3err.GetAPIError(code).Code, output)
	}
	if _, ok := f.entries[s3a.genUploadsFolder("b")]["u1"]; !ok {
		t.Error("the failed completion removed its upload directory")
	}
}

func TestCompleteMultipartUploadRejectsInvalidResends(t *testing.T) {
	const current = "5eb63bbbe01eeed093cb22bb8f5acdc3"
	const old = "0f343b0931126a20f133d67c2b018a3b"
	for _, etags := range [][]string{
		{current, current},
		{current, old, `"` + current + `"`},
		{current, "6f5902ac237024bdd0c176cb93063dc4"},
	} {
		f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
		s3a := newCompleteTestServer(t, f)
		input := &s3.CompleteMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("a.bin"), UploadId: aws.String("u1")}
		parts := &CompleteMultipartUpload{}
		for _, etag := range etags {
			parts.Parts = append(parts.Parts, CompletedPart{PartNumber: 1, ETag: etag})
		}
		_, code := s3a.completeMultipartUpload(httptest.NewRequest("POST", "/b/a.bin?uploadId=u1", nil), input, parts)
		if code != s3err.ErrInvalidPartOrder {
			t.Errorf("part 1 ETags %v: code = %v, want InvalidPartOrder", etags, code)
		}
		if len(f.deletedData) != 0 || f.entries[s3a.bucketDir("b")]["a.bin"] != nil {
			t.Errorf("part 1 ETags %v: rejected completion changed the upload or published the object (deletedData=%v)", etags, f.deletedData)
		}
	}
}

// A part listed once for each of its stored attempts completes, however the ETags are quoted.
func TestCompleteMultipartUploadAcceptsEveryStoredAttempt(t *testing.T) {
	f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
	s3a := newCompleteTestServer(t, f)
	input, _ := completionOfU1()
	parts := &CompleteMultipartUpload{Parts: []CompletedPart{
		{PartNumber: 1, ETag: `"0f343b0931126a20f133d67c2b018a3b"`},
		{PartNumber: 1, ETag: ` "5eb63bbbe01eeed093cb22bb8f5acdc3" `},
	}}
	if _, code := s3a.completeMultipartUpload(httptest.NewRequest("POST", "/b/a.bin?uploadId=u1", nil), input, parts); code != s3err.ErrNone {
		t.Fatalf("code = %v, want success", s3err.GetAPIError(code).Code)
	}
}

// Each stored attempt is checked once, and neither the number nor the length of the
// listed ETags changes what is logged.
func TestCompleteMultipartUploadChecksEachAttemptOnce(t *testing.T) {
	const stored = 50
	mismatches := stats.S3HandlerCounter.WithLabelValues(stats.ErrorCompletedEtagMismatch)
	logged := func(listed, etagLength int) int64 {
		f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
		s3a := newCompleteTestServer(t, f)
		for i := 2; i < stored; i++ {
			f.put(s3a.genUploadsFolder("b")+"/u1", &filer_pb.Entry{
				Name:       fmt.Sprintf("0001_%d.part", i),
				Attributes: &filer_pb.FuseAttributes{},
				Extended:   map[string][]byte{s3_constants.ExtETagKey: []byte("d41d8cd98f00b204e9800998ecf8427e")},
			})
		}
		input, _ := completionOfU1()
		parts := &CompleteMultipartUpload{}
		for i := range listed {
			parts.Parts = append(parts.Parts, CompletedPart{PartNumber: 1, ETag: fmt.Sprintf("%0*d", etagLength, i)})
		}

		output, err := os.Create(filepath.Join(t.TempDir(), "log"))
		if err != nil {
			t.Fatal(err)
		}
		defer output.Close()
		stderr := os.Stderr
		os.Stderr = output
		before := testutil.ToFloat64(mismatches)
		_, code := s3a.completeMultipartUpload(httptest.NewRequest("POST", "/b/a.bin?uploadId=u1", nil), input, parts)
		glog.Flush()
		os.Stderr = stderr

		if code != s3err.ErrInvalidPartOrder {
			t.Errorf("%d listed: code = %v, want InvalidPartOrder", listed, s3err.GetAPIError(code).Code)
		}
		if got := testutil.ToFloat64(mismatches) - before; got != stored {
			t.Errorf("%d listed: counted %v mismatches, want one for each of %d stored attempts", listed, got, stored)
		}
		info, err := output.Stat()
		if err != nil {
			t.Fatal(err)
		}
		return info.Size()
	}
	few, many := logged(2, 32), logged(300, 2000)
	if few == 0 || many > few+16 {
		t.Errorf("logged %d bytes for a long list and %d for a short one", many, few)
	}
}

func TestCompleteMultipartUploadChecksObjectSize(t *testing.T) {
	for _, tc := range []struct {
		name, size string
		code       s3err.ErrorCode
	}{
		{"matching", "11", s3err.ErrNone},
		{"matching, with a leading zero", "011", s3err.ErrNone},
		{"too large", "12", s3err.ErrInvalidRequest},
		{"not a number", "eleven", s3err.ErrInvalidRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
			s3a := newCompleteTestServer(t, f)
			r := httptest.NewRequest("POST", "/b/a.bin?uploadId=u1", nil)
			r.Header.Set(s3_constants.AmzMpObjectSize, tc.size)
			input := &s3.CompleteMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("a.bin"), UploadId: aws.String("u1")}
			parts := &CompleteMultipartUpload{Parts: []CompletedPart{{PartNumber: 1, ETag: `"5eb63bbbe01eeed093cb22bb8f5acdc3"`}}}

			if _, code := s3a.completeMultipartUpload(r, input, parts); code != tc.code {
				t.Fatalf("code = %v, want %v", s3err.GetAPIError(code).Code, s3err.GetAPIError(tc.code).Code)
			}
			if committed := f.entries[s3a.bucketDir("b")]["a.bin"] != nil; committed != (tc.code == s3err.ErrNone) {
				t.Errorf("object committed = %v", committed)
			}
			if _, kept := f.entries[s3a.genUploadsFolder("b")]["u1"]; kept == (tc.code == s3err.ErrNone) {
				t.Errorf("upload kept = %v", kept)
			}
		})
	}
}

// A completion is sent again when its answer is lost. The upload is gone by
// then, and the object it committed says what it was created with.
func TestUploadEncryptionIsReadFromTheCommittedObject(t *testing.T) {
	s3a, f := newVersionedCommitTestServer(t, s3_constants.VersioningEnabled)
	committed := func(uploadID string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "v_3a1b", Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
			s3_constants.SeaweedFSUploadId:        []byte(uploadID),
			s3_constants.ExtVersionIdKey:          []byte("3a1b"),
			s3_constants.SeaweedFSSSES3Encryption: []byte(s3_constants.SSEAlgorithmAES256),
		}}
	}
	pointLatestVersion(f, s3a, "3a1b", committed("u1"))
	f.put(s3a.bucketDir("b"), &filer_pb.Entry{Name: "plain.bin", Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
		s3_constants.SeaweedFSUploadId: []byte("u2"),
	}})

	for _, c := range []struct{ key, uploadID, want string }{
		{"a.bin", "u1", s3_constants.SSEAlgorithmAES256},
		{"a.bin", "another upload", ""},
		{"plain.bin", "u2", ""},
		{"missing.bin", "u1", ""},
	} {
		got := s3a.uploadConditions("b", c.key, c.uploadID)["s3:x-amz-server-side-encryption"]
		if (c.want == "" && got != nil) || (c.want != "" && !slices.Equal(got, []string{c.want})) {
			t.Errorf("upload %s of %s: %q, want %q", c.uploadID, c.key, got, c.want)
		}
	}
}
