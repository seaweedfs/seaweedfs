package weed_server

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// copyFiler finds no volume, so reading a chunked file fails
type copyFiler struct{ *webDavLockFiler }

func (f copyFiler) LookupVolume(context.Context, *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	return &filer_pb.LookupVolumeResponse{LocationsMap: map[string]*filer_pb.Locations{}}, nil
}

func newCopyFS(t *testing.T) (*WebDavFileSystem, *webDavLockFiler) {
	_, fake := newWebDavLockFS(t, map[string]*filer_pb.Entry{
		"/buckets/b/src.bin": {Name: "src.bin", Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 1 << 20}, Chunks: []*filer_pb.FileChunk{
			{FileId: "1,1679011dc64abd40", IsChunkManifest: true, Size: 1 << 20},
		}},
		"/buckets/b/empty.txt": {Name: "empty.txt"},
		"/buckets/b/keep.txt":  {Name: "keep.txt", Content: []byte("keep"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 4}},
	})
	fs := newTestDavFS(t, copyFiler{fake})
	fs.option.MaxMB = 1
	fs.filerClient = wdclient.NewFilerClient([]pb.ServerAddress{fs.option.Filer}, fs.option.GrpcDialOption, "")
	t.Cleanup(fs.filerClient.Close)
	return fs, fake
}

// webDavLockFiler records writes without applying them: a COPY whose source
// cannot be read must neither remove nor create its destination.
func TestWebDavCopyFileReadFailureKeepsDestination(t *testing.T) {
	for _, dst := range []string{"/buckets/b/new.txt", "/buckets/b/keep.txt"} {
		t.Run(dst, func(t *testing.T) {
			fs, fake := newCopyFS(t)
			rec := serveDav(davHandler(fs), "COPY", "/buckets/b/src.bin", map[string]string{"Destination": "http://x" + dst})
			assert.Equal(t, http.StatusInternalServerError, rec.Code)
			deletes, _, creates := fake.counts()
			assert.Zero(t, deletes, "destination removed")
			assert.Zero(t, creates, "destination created")
		})
	}
}

// A copy that reads fine is stored at Close, over a file it replaces.
func TestWebDavCopyFileCommitsAtClose(t *testing.T) {
	for _, tc := range []struct {
		dst  string
		want int
	}{
		{"/buckets/b/new.txt", http.StatusCreated},
		{"/buckets/b/keep.txt", http.StatusNoContent},
	} {
		t.Run(tc.dst, func(t *testing.T) {
			fs, fake := newCopyFS(t)
			rec := serveDav(davHandler(fs), "COPY", "/buckets/b/empty.txt", map[string]string{"Destination": "http://x" + tc.dst})
			assert.Equal(t, tc.want, rec.Code)
			deletes, _, creates := fake.counts()
			assert.Zero(t, deletes, "destination removed before the copy")
			if assert.Equal(t, 1, creates) {
				assert.Equal(t, "/buckets/b", fake.creates[0].Directory)
				assert.Equal(t, tc.dst[len("/buckets/b/"):], fake.creates[0].Entry.Name)
			}
		})
	}
}
