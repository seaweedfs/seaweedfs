package s3api

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// partReplaceFiler fakes the filer the way it treats the chunks of an entry
// that is replaced or deleted: CreateEntry over an existing entry deletes the
// chunks the new entry no longer holds (Filer.DeleteChunksIfNotNew), and
// DeleteEntry deletes an entry's chunks only when asked to delete data.
type partReplaceFiler struct {
	*ambiguousPutFiler

	reclaimMu sync.Mutex
	reclaimed []string
}

func (f *partReplaceFiler) reclaim(chunks []*filer_pb.FileChunk, except []*filer_pb.FileChunk) {
	f.reclaimMu.Lock()
	defer f.reclaimMu.Unlock()
	kept := map[string]bool{}
	for _, c := range except {
		kept[c.GetFileIdString()] = true
	}
	for _, c := range chunks {
		if !kept[c.GetFileIdString()] {
			f.reclaimed = append(f.reclaimed, c.GetFileIdString())
		}
	}
}

func (f *partReplaceFiler) existingChunks(dir, name string) []*filer_pb.FileChunk {
	f.mu.Lock()
	defer f.mu.Unlock()
	if e := f.entries[dir+"/"+name]; e != nil {
		return append([]*filer_pb.FileChunk(nil), e.Chunks...)
	}
	return nil
}

func (f *partReplaceFiler) CreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	old := f.existingChunks(req.Directory, req.Entry.Name)
	resp, err := f.ambiguousPutFiler.CreateEntry(ctx, req)
	if err == nil && resp.GetError() == "" {
		f.reclaim(old, req.Entry.Chunks)
	}
	return resp, err
}

func (f *partReplaceFiler) DeleteEntry(ctx context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	if req.IsDeleteData {
		f.reclaim(f.existingChunks(req.Directory, req.Name), nil)
	}
	return f.ambiguousPutFiler.DeleteEntry(ctx, req)
}

func (f *partReplaceFiler) reclaimedFids() []string {
	f.reclaimMu.Lock()
	defer f.reclaimMu.Unlock()
	fids := append([]string(nil), f.reclaimed...)
	slices.Sort(fids)
	return fids
}

func (f *partReplaceFiler) partAttempts(uploadID string, partID int) map[string]*filer_pb.Entry {
	f.mu.Lock()
	defer f.mu.Unlock()
	prefix := fmt.Sprintf("%04d_", partID)
	attempts := map[string]*filer_pb.Entry{}
	for key, e := range f.entries {
		dir, name := path.Split(key)
		if strings.Contains(dir, uploadID) && strings.HasPrefix(name, prefix) && strings.HasSuffix(name, ".part") {
			attempts[name] = e
		}
	}
	return attempts
}

func newPartReplaceServer(t *testing.T) (*S3ApiServer, *partReplaceFiler, *fakeVolumeServer) {
	t.Helper()
	volume := startFakeVolumeServer(t)
	filer := &partReplaceFiler{ambiguousPutFiler: &ambiguousPutFiler{volume: volume, apply: true, entries: map[string]*filer_pb.Entry{}}}
	s3a := newPutTestServer(t, startFakeFiler(t, filer))
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	util_http.InitGlobalHttpClient()
	return s3a, filer, volume
}

// Copying into a part number that already holds a part stores a new attempt of
// it, as UploadPart does, and leaves the earlier one alone: nothing is deleted
// while the upload is open, where a completion may still be using it.
func TestCopyObjectPartAgainStoresANewAttempt(t *testing.T) {
	s3a, filer, volume := newPartReplaceServer(t)

	const srcFid = "3,0100000000000001aaaaaaaa"
	volume.stored[srcFid] = []byte("0123456789")
	uploadID := s3a.generateUploadID("dst")
	filer.entries["/buckets/b"] = &filer_pb.Entry{Name: "b", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
	filer.entries["/buckets/b/src"] = &filer_pb.Entry{
		Name:       "src",
		Attributes: &filer_pb.FuseAttributes{FileSize: 10},
		Chunks:     []*filer_pb.FileChunk{{FileId: srcFid, Offset: 0, Size: 10}},
	}
	filer.entries["/buckets/b/.uploads/"+uploadID] = &filer_pb.Entry{
		Name:        uploadID,
		IsDirectory: true,
		Extended:    map[string][]byte{s3_constants.ExtMultipartObjectKey: []byte("dst")},
	}

	copyPart := func() {
		r := httptest.NewRequest(http.MethodPut, "/b/dst?partNumber=1&uploadId="+uploadID, nil)
		r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "dst"})
		r.Header.Set("X-Amz-Copy-Source", "/b/src")
		r.Header.Set("x-amz-copy-source-range", "bytes=2-5")
		w := httptest.NewRecorder()
		s3a.CopyObjectPartHandler(w, r)
		if w.Code != http.StatusOK {
			t.Fatalf("UploadPartCopy = %d %s, want 200", w.Code, w.Body.String())
		}
	}

	copyPart()
	copyPart()
	if got := filer.reclaimedFids(); len(got) != 0 {
		t.Fatalf("chunks deleted by the copies into part 1 = %v, want none while the upload is open", got)
	}
	attempts := filer.partAttempts(uploadID, 1)
	if len(attempts) != 2 {
		t.Fatalf("attempts of part 1 = %v, want one per copy", attempts)
	}
	fids := map[string]bool{}
	for name, e := range attempts {
		if len(e.Chunks) != 1 {
			t.Fatalf("attempt %s holds %d chunks, want one", name, len(e.Chunks))
		}
		fids[e.Chunks[0].GetFileIdString()] = true
	}
	if len(fids) != 2 {
		t.Fatalf("the two attempts hold the chunks %v, want one each", fids)
	}
}

// An empty-range copy stores a new attempt the same way.
func TestWriteEmptyCopyPartStoresANewAttempt(t *testing.T) {
	s3a, filer, _ := newPartReplaceServer(t)
	uploadID := s3a.generateUploadID("dst")
	uploadDir, earlier := s3a.copyPartLocation("b", uploadID, 1)
	filer.entries[uploadDir+"/"+earlier] = &filer_pb.Entry{
		Name:       earlier,
		Attributes: &filer_pb.FuseAttributes{FileSize: 4},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,0200000000000002aaaaaaaa", Size: 4}},
	}

	if _, code := s3a.writeEmptyCopyPart(context.Background(), "b", "dst", uploadID, 1); code != s3err.ErrNone {
		t.Fatalf("writeEmptyCopyPart = %v", code)
	}
	if got := filer.reclaimedFids(); len(got) != 0 {
		t.Fatalf("chunks deleted by the empty copy = %v, want none while the upload is open", got)
	}
	attempts := filer.partAttempts(uploadID, 1)
	if len(attempts) != 2 || attempts[earlier] == nil || len(attempts[earlier].Chunks) != 1 {
		t.Fatalf("attempts of part 1 = %v, want the earlier one untouched and a new empty one", attempts)
	}
}

// Two copies of the same range into part 1 are two attempts with one ETag:
// completion uses the later one and frees the data of the other, as for a
// retried UploadPart, so the earlier copy is not left on the volume servers.
func TestCompleteMultipartUploadFreesAnEarlierCopyOfAPart(t *testing.T) {
	f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
	s3a := newFailoverTestServer(t, startFakeFiler(t, f))
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b"})
	uploadsDir := s3a.genUploadsFolder("b")
	f.put(uploadsDir, &filer_pb.Entry{
		Name:        "u1",
		IsDirectory: true,
		Extended:    map[string][]byte{s3_constants.ExtMultipartObjectKey: []byte("a.bin")},
	})
	attempt := func(fid string, tsNs int64) string {
		_, name := s3a.copyPartLocation("b", "u1", 1)
		f.put(uploadsDir+"/u1", &filer_pb.Entry{
			Name:       name,
			Attributes: &filer_pb.FuseAttributes{FileSize: 11},
			Chunks:     []*filer_pb.FileChunk{{FileId: fid, Size: 11, ModifiedTsNs: tsNs}},
			Extended:   map[string][]byte{s3_constants.ExtETagKey: []byte("5eb63bbbe01eeed093cb22bb8f5acdc3")},
		})
		return name
	}
	earlier := attempt("3,02637037d6", 1)
	attempt("3,01637037d6", 2)

	if _, code := completeU1(s3a); code != s3err.ErrNone {
		t.Fatalf("complete = %v", s3err.GetAPIError(code).Code)
	}
	entry := f.entries[s3a.bucketDir("b")]["a.bin"]
	if entry == nil || len(entry.Chunks) != 1 || entry.Chunks[0].GetFileIdString() != "3,01637037d6" {
		t.Fatalf("object = %v, want the later copy's chunk", entry)
	}
	if deleteData, ok := f.deletedData[earlier]; !ok || !deleteData {
		t.Errorf("earlier copy deleted = %v, with data = %v; want its data freed", ok, deleteData)
	}
}
