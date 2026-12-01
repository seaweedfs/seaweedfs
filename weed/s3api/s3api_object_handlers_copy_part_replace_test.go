package s3api

import (
	"context"
	"net/http"
	"net/http/httptest"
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
// chunks the new entry no longer holds (Filer.deleteChunksIfNotNew), and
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

func (f *partReplaceFiler) partEntry(uploadID string) *filer_pb.Entry {
	f.mu.Lock()
	defer f.mu.Unlock()
	for key, e := range f.entries {
		if strings.Contains(key, uploadID) && strings.HasSuffix(key, ".part") {
			return e
		}
	}
	return nil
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

// Copying into a part number that already holds a part replaces it, as
// UploadPart does, and the filer deletes the chunks of the part that was
// replaced: nothing else references them.
func TestCopyObjectPartReplacingPartDeletesOldChunks(t *testing.T) {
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

	copyPart := func() *filer_pb.Entry {
		r := httptest.NewRequest(http.MethodPut, "/b/dst?partNumber=1&uploadId="+uploadID, nil)
		r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "dst"})
		r.Header.Set("X-Amz-Copy-Source", "/b/src")
		r.Header.Set("x-amz-copy-source-range", "bytes=2-5")
		w := httptest.NewRecorder()
		s3a.CopyObjectPartHandler(w, r)
		if w.Code != http.StatusOK {
			t.Fatalf("UploadPartCopy = %d %s, want 200", w.Code, w.Body.String())
		}
		part := filer.partEntry(uploadID)
		if part == nil || len(part.Chunks) != 1 {
			t.Fatalf("part entry after UploadPartCopy = %v, want one chunk", part)
		}
		return part
	}

	first := copyPart()
	firstFid := first.Chunks[0].GetFileIdString()
	if got := filer.reclaimedFids(); len(got) != 0 {
		t.Fatalf("chunks deleted by the first copy = %v, want none", got)
	}
	second := copyPart()
	secondFid := second.Chunks[0].GetFileIdString()
	if firstFid == secondFid {
		t.Fatalf("both copies wrote chunk %s", firstFid)
	}
	if got := filer.reclaimedFids(); !slices.Equal(got, []string{firstFid}) {
		t.Fatalf("chunks deleted when the part was replaced = %v, want the first copy's chunk %s", got, firstFid)
	}
}

// An empty-range copy over an existing part replaces it the same way.
func TestWriteEmptyCopyPartReplacingPartDeletesOldChunks(t *testing.T) {
	s3a, filer, _ := newPartReplaceServer(t)
	uploadID := s3a.generateUploadID("dst")
	uploadDir, partName := s3a.copyPartLocation("b", uploadID, 1)
	filer.entries[uploadDir+"/"+partName] = &filer_pb.Entry{
		Name:       partName,
		Attributes: &filer_pb.FuseAttributes{FileSize: 4},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,0200000000000002aaaaaaaa", Size: 4}},
	}

	if _, code := s3a.writeEmptyCopyPart("b", "dst", uploadID, 1); code != s3err.ErrNone {
		t.Fatalf("writeEmptyCopyPart = %v", code)
	}
	if got := filer.reclaimedFids(); !slices.Equal(got, []string{"3,0200000000000002aaaaaaaa"}) {
		t.Fatalf("chunks deleted when the part was replaced = %v, want the old part's chunk", got)
	}
}
