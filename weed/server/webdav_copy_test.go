package weed_server

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util/chunk_cache"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

type copyTestFiler struct {
	*webDavLockFiler
	volume         string
	volumeGrpcPort uint32
	beforeCreate   func(*copyTestFiler, string)
	uploads        int
}

func (f *copyTestFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.creates = append(f.creates, req)
	p := path.Join(req.Directory, req.Entry.Name)
	if f.beforeCreate != nil {
		f.beforeCreate(f, p)
	}
	if existing := f.entries[p]; existing != nil {
		if req.OExcl {
			return &filer_pb.CreateEntryResponse{Error: filer_pb.ErrEntryAlreadyExists.Error(), ErrorCode: filer_pb.FilerError_ENTRY_ALREADY_EXISTS}, nil
		}
		if existing.IsDirectory && !req.Entry.IsDirectory {
			return &filer_pb.CreateEntryResponse{Error: filer_pb.ErrExistingIsDirectory.Error(), ErrorCode: filer_pb.FilerError_EXISTING_IS_DIRECTORY}, nil
		}
	}
	f.entries[p] = proto.Clone(req.Entry).(*filer_pb.Entry)
	return &filer_pb.CreateEntryResponse{}, nil
}

func (f *copyTestFiler) DeleteEntry(_ context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deletes = append(f.deletes, req)
	p := path.Join(req.Directory, req.Name)
	delete(f.entries, p)
	if req.IsRecursive {
		for k := range f.entries {
			if strings.HasPrefix(k, p+"/") {
				delete(f.entries, k)
			}
		}
	}
	return &filer_pb.DeleteEntryResponse{}, nil
}

func (f *copyTestFiler) AtomicRenameEntry(_ context.Context, req *filer_pb.AtomicRenameEntryRequest) (*filer_pb.AtomicRenameEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.renames = append(f.renames, req)
	oldP := path.Join(req.OldDirectory, req.OldName)
	newP := path.Join(req.NewDirectory, req.NewName)
	src := f.entries[oldP]
	if src == nil {
		return nil, status.Error(codes.NotFound, "no entry is found")
	}
	moved := proto.Clone(src).(*filer_pb.Entry)
	moved.Name = req.NewName
	f.entries[newP] = moved
	delete(f.entries, oldP)
	for k, v := range f.entries {
		if strings.HasPrefix(k, oldP+"/") {
			f.entries[newP+strings.TrimPrefix(k, oldP)] = v
			delete(f.entries, k)
		}
	}
	return &filer_pb.AtomicRenameEntryResponse{}, nil
}

func (f *copyTestFiler) AssignVolume(context.Context, *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.uploads++
	return &filer_pb.AssignVolumeResponse{
		FileId:   uploadFid(f.uploads),
		Location: &filer_pb.Location{Url: f.volume},
	}, nil
}

func (f *copyTestFiler) LookupVolume(_ context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	resp := &filer_pb.LookupVolumeResponse{LocationsMap: map[string]*filer_pb.Locations{}}
	for _, vid := range req.VolumeIds {
		if vid == "1" {
			resp.LocationsMap[vid] = &filer_pb.Locations{Locations: []*filer_pb.Location{{Url: f.volume, GrpcPort: f.volumeGrpcPort}}}
		} else {
			// Returning empty locations makes ChunkReadAt fail immediately instead of retrying.
			resp.LocationsMap[vid] = &filer_pb.Locations{}
		}
	}
	return resp, nil
}

func (f *copyTestFiler) hasTempEntries() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for k := range f.entries {
		if strings.Contains(k, ".webdav-copy-") || strings.Contains(k, ".webdav-moved-") {
			return true
		}
	}
	return false
}

func newCopyTestFS(t *testing.T, entries map[string]*filer_pb.Entry) (*WebDavFileSystem, *copyTestFiler, *deleteRecordingVolume) {
	t.Helper()
	var mu sync.Mutex
	chunks := map[string][]byte{"/1,0000000100001234": []byte(strings.Repeat("a", 64<<10))}
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			mu.Lock()
			data, ok := chunks[r.URL.Path]
			mu.Unlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			_, _ = w.Write(data)
			return
		}
		var data []byte
		if f, _, err := r.FormFile("file"); err == nil {
			data, _ = io.ReadAll(f)
			_ = f.Close()
		} else {
			data, _ = io.ReadAll(r.Body)
		}
		mu.Lock()
		chunks[r.URL.Path] = data
		mu.Unlock()
		fmt.Fprintf(w, `{"size":%d}`, len(data))
	}))
	t.Cleanup(volume.Close)

	deletes, port := serveDeleteRecordingVolume(t)
	_, lockFiler := newWebDavLockFS(t, entries)
	fake := &copyTestFiler{
		webDavLockFiler: lockFiler,
		volume:          strings.TrimPrefix(volume.URL, "http://"),
		volumeGrpcPort:  port,
	}
	fs := newTestDavFS(t, fake)
	fs.chunkCache = chunk_cache.NewTieredChunkCache(8, t.TempDir(), 4, 1024*1024, nil)
	fs.filerClient = wdclient.NewFilerClient([]pb.ServerAddress{fs.option.Filer}, fs.option.GrpcDialOption, "")
	fs.readerCache = filer.NewReaderCache(32, fs.chunkCache, fs.filerClient.GetLookupFileIdFunction(), fs.filerClient)
	t.Cleanup(fs.filerClient.Close)
	return fs, fake, deletes
}

func partialChunkSourceEntry(name string) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name:       name,
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 64<<10 + 4},
		Chunks: []*filer_pb.FileChunk{
			{FileId: "1,0000000100001234", Offset: 0, Size: 64 << 10},
			{FileId: "2,0000000200001234", Offset: 64 << 10, Size: 4},
		},
	}
}

func TestWebDavCopyFileReadFailure(t *testing.T) {
	for _, tc := range []struct {
		name string
		dst  string
	}{
		{"absent destination", "/buckets/b/new.txt"},
		{"existing file", "/buckets/b/keep.txt"},
		{"existing non-empty directory", "/buckets/b/dir"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entries := map[string]*filer_pb.Entry{
				"/buckets/b/src.bin":       partialChunkSourceEntry("src.bin"),
				"/buckets/b/keep.txt":      {Name: "keep.txt", Content: []byte("keep")},
				"/buckets/b/dir":           {Name: "dir", IsDirectory: true},
				"/buckets/b/dir/child.txt": {Name: "child.txt", Content: []byte("child")},
			}
			fs, fake, deletes := newCopyTestFS(t, entries)
			rec := serveDav(davHandler(fs), "COPY", "/buckets/b/src.bin", map[string]string{"Destination": "http://x" + tc.dst})
			assert.Equal(t, http.StatusInternalServerError, rec.Code)
			assert.ElementsMatch(t, []string{uploadFid(1), uploadFid(2)}, deletes.fileIds())
			assert.False(t, fake.hasTempEntries())
			switch tc.dst {
			case "/buckets/b/new.txt":
				assert.Nil(t, fake.entries[tc.dst])
			case "/buckets/b/keep.txt":
				assert.Equal(t, "keep", string(fake.entries[tc.dst].GetContent()))
			case "/buckets/b/dir":
				if assert.NotNil(t, fake.entries[tc.dst]) {
					assert.True(t, fake.entries[tc.dst].IsDirectory)
				}
				assert.Equal(t, "child", string(fake.entries["/buckets/b/dir/child.txt"].GetContent()))
			}
		})
	}
}

func TestWebDavCopyFileSuccess(t *testing.T) {
	entries := map[string]*filer_pb.Entry{
		"/buckets/b/src.txt":       {Name: "src.txt", Content: []byte("hello"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5}},
		"/buckets/b/empty.txt":     {Name: "empty.txt", Attributes: &filer_pb.FuseAttributes{FileMode: 0644}},
		"/buckets/b/keep.txt":      {Name: "keep.txt", Content: []byte("old"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 3}},
		"/buckets/b/dir":           {Name: "dir", IsDirectory: true},
		"/buckets/b/dir/child.txt": {Name: "child.txt", Content: []byte("child")},
	}
	fs, fake, _ := newCopyTestFS(t, entries)
	h := davHandler(fs)
	assert.Equal(t, http.StatusCreated, serveDav(h, "COPY", "/buckets/b/src.txt", map[string]string{"Destination": "http://x/buckets/b/dst.txt"}).Code)
	assert.Equal(t, http.StatusNoContent, serveDav(h, "COPY", "/buckets/b/src.txt", map[string]string{"Destination": "http://x/buckets/b/keep.txt"}).Code)
	assert.Equal(t, http.StatusNoContent, serveDav(h, "COPY", "/buckets/b/src.txt", map[string]string{"Destination": "http://x/buckets/b/dir"}).Code)
	assert.False(t, fake.entries["/buckets/b/dir"].IsDirectory)
	assert.Nil(t, fake.entries["/buckets/b/dir/child.txt"])
	assert.False(t, fake.hasTempEntries())
	assert.Equal(t, http.StatusCreated, serveDav(h, "COPY", "/buckets/b/empty.txt", map[string]string{"Destination": "http://x/buckets/b/e1.txt"}).Code)
	assert.Equal(t, http.StatusNoContent, serveDav(h, "COPY", "/buckets/b/empty.txt", map[string]string{"Destination": "http://x/buckets/b/keep.txt"}).Code)
	assert.Equal(t, http.StatusCreated, serveDav(davHandler(NewWrappedFs(fs, "/buckets")), "COPY", "/b/src.txt", map[string]string{"Destination": "http://x/b/wrapped.txt"}).Code)
	assert.NotNil(t, fake.entries["/buckets/b/wrapped.txt"])
}

func TestWebDavCopyFileRemoteEvicted(t *testing.T) {
	for _, tc := range []struct {
		name     string
		err      error
		enc      bool
		wantCode int
		retry    string
	}{
		{"unavailable", status.Error(codes.Unavailable, "down"), false, http.StatusServiceUnavailable, "5"},
		{"gone", status.Error(codes.NotFound, "missing"), false, http.StatusNotFound, ""},
		{"turned encrypted", nil, true, http.StatusForbidden, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			fs, fake := newRemoteCacheFS(t, func(cached *filer_pb.Entry) (*filer_pb.Entry, error) {
				calls++
				if calls == 1 {
					// First call (up-front cacheRemoteSource) succeeds; Read then sees it evicted.
					return cached, nil
				}
				if tc.enc {
					cached.Extended = map[string][]byte{
						s3_constants.AmzServerSideEncryption: []byte(s3_constants.SSEAlgorithmAES256),
						s3_constants.SeaweedFSSSES3Key:       []byte("k"),
					}
					return cached, nil
				}
				return nil, tc.err
			})
			rec := serveDav(davHandler(fs), "COPY", "/buckets/b/remote.bin", map[string]string{"Destination": "http://x/buckets/b/plain.txt"})
			assert.Equal(t, tc.wantCode, rec.Code)
			assert.Equal(t, tc.retry, rec.Header().Get("Retry-After"))
			assert.Equal(t, "PLAIN", string(fake.entries["/buckets/b/plain.txt"].GetContent()))
		})
	}
}

func TestWebDavCopyFileOverwriteFalseRace(t *testing.T) {
	entries := map[string]*filer_pb.Entry{
		"/buckets/b/src.txt": {Name: "src.txt", Content: []byte("loser"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5}},
	}
	fs, fake, deletes := newCopyTestFS(t, entries)
	fs.option.MaxMB = 1
	fake.beforeCreate = func(f *copyTestFiler, p string) {
		if p == "/buckets/b/dst.txt" {
			f.entries[p] = &filer_pb.Entry{Name: "dst.txt", Content: []byte("winner"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 6}}
		}
	}
	rec := serveDav(davHandler(fs), "COPY", "/buckets/b/src.txt", map[string]string{"Destination": "http://x/buckets/b/dst.txt", "Overwrite": "F"})
	assert.Equal(t, http.StatusPreconditionFailed, rec.Code)
	assert.Equal(t, "winner", string(fake.entries["/buckets/b/dst.txt"].GetContent()))
	assert.Equal(t, []string{uploadFid(1)}, deletes.fileIds())
}

func TestWebDavCopyFileProtectedDestination(t *testing.T) {
	entries := map[string]*filer_pb.Entry{
		"/buckets/b/src.txt":       {Name: "src.txt", Content: []byte("data"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 4}},
		"/buckets/b/locked.txt":    webDavLockedEntry("locked.txt", map[string]string{s3_constants.ExtLegalHoldKey: s3_constants.LegalHoldOn}),
		"/buckets/b/dir":           {Name: "dir", IsDirectory: true},
		"/buckets/b/dir/inner.txt": webDavLockedEntry("inner.txt", map[string]string{s3_constants.ExtLegalHoldKey: s3_constants.LegalHoldOn}),
	}
	fs, fake, _ := newCopyTestFS(t, entries)
	h := davHandler(fs)
	assert.Equal(t, http.StatusForbidden, serveDav(h, "COPY", "/buckets/b/src.txt", map[string]string{"Destination": "http://x/buckets/b/locked.txt"}).Code)
	assert.Equal(t, http.StatusForbidden, serveDav(h, "COPY", "/buckets/b/src.txt", map[string]string{"Destination": "http://x/buckets/b/dir"}).Code)
	_, _, creates := fake.counts()
	assert.Equal(t, 0, creates)
}
