package weed_server

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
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

// failingDstLookupFiler fails the failAt-th lookup of keep.txt
type failingDstLookupFiler struct {
	copyFiler
	failAt  int32
	lookups atomic.Int32
}

func (f *failingDstLookupFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if req.Name == "keep.txt" && f.lookups.Add(1) == f.failAt {
		return nil, status.Error(codes.Internal, "store is down")
	}
	return f.copyFiler.LookupDirectoryEntry(ctx, req)
}

// No lookup of the destination that fails may bring back the delete before
// the copy or the rename.
func TestWebDavDestinationLookupFailureKeepsDestination(t *testing.T) {
	for _, method := range []string{"COPY", "MOVE"} {
		for failAt := int32(1); failAt <= 4; failAt++ {
			t.Run(fmt.Sprintf("%s/%d", method, failAt), func(t *testing.T) {
				fs, fake := newCopyFS(t)
				fs.option.Filer = startFakeWebDavFiler(t, &failingDstLookupFiler{copyFiler: copyFiler{fake}, failAt: failAt})
				serveDav(davHandler(fs), method, "/buckets/b/src.bin", map[string]string{"Destination": "http://x/buckets/b/keep.txt"})
				deletes, _, creates := fake.counts()
				assert.Zero(t, deletes, "destination removed")
				assert.Zero(t, creates, "destination created")
			})
		}
	}
}

// A collection cannot be replaced at Close, so a file copied over it still
// removes it first.
func TestWebDavCopyFileOverCollectionRemovesIt(t *testing.T) {
	fs, fake := newCopyFS(t)
	fake.entries["/buckets/b/dir"] = &filer_pb.Entry{Name: "dir", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)}}
	serveDav(davHandler(fs), "COPY", "/buckets/b/empty.txt", map[string]string{"Destination": "http://x/buckets/b/dir"})
	deletes, _, _ := fake.counts()
	assert.Equal(t, 1, deletes)
}

// storingCopyFiler also finds no volume
type storingCopyFiler struct{ storingFiler }

func (f storingCopyFiler) LookupVolume(ctx context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	return copyFiler{}.LookupVolume(ctx, req)
}

// A file of a copied collection that cannot be read is not stored in part.
func TestWebDavCopyCollectionReadFailureStoresNoPartialFile(t *testing.T) {
	fs, fake := newCopyFS(t)
	fake.entries["/buckets/b/dir"] = &filer_pb.Entry{Name: "dir", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)}}
	fake.entries["/buckets/b/dir/src.bin"] = fake.entries["/buckets/b/src.bin"]
	fs.option.Filer = startFakeWebDavFiler(t, storingCopyFiler{storingFiler{fake}})
	rec := serveDav(davHandler(fs), "COPY", "/buckets/b/dir", map[string]string{"Destination": "http://x/buckets/b/new"})
	assert.Equal(t, http.StatusInternalServerError, rec.Code)
	assert.Contains(t, fake.entries, "/buckets/b/new")
	assert.NotContains(t, fake.entries, "/buckets/b/new/src.bin")
}

// competingWriterFiler has another client store a file in the collection new
// as soon as it exists
type competingWriterFiler struct{ storingCopyFiler }

func (f competingWriterFiler) CreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	resp, err := f.storingCopyFiler.CreateEntry(ctx, req)
	if req.Entry.Name == "new" {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.entries["/buckets/b/new/src.bin"] = &filer_pb.Entry{Name: "src.bin", Content: []byte("other"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5}}
	}
	return resp, err
}

// A file that turns up in the destination during a collection COPY is also
// kept until the one replacing it has been read.
func TestWebDavCopyCollectionReadFailureKeepsCompetingFile(t *testing.T) {
	fs, fake := newCopyFS(t)
	fake.entries["/buckets/b/dir"] = &filer_pb.Entry{Name: "dir", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)}}
	fake.entries["/buckets/b/dir/src.bin"] = fake.entries["/buckets/b/src.bin"]
	fs.option.Filer = startFakeWebDavFiler(t, competingWriterFiler{storingCopyFiler{storingFiler{fake}}})
	rec := serveDav(davHandler(fs), "COPY", "/buckets/b/dir", map[string]string{"Destination": "http://x/buckets/b/new"})
	assert.Equal(t, http.StatusInternalServerError, rec.Code)
	deletes, _, creates := fake.counts()
	assert.Zero(t, deletes, "competing file removed")
	assert.Equal(t, 1, creates, "only the collection is created")
}

// The create at Close decides against what is at the path by then: it keeps a
// COPY's "Overwrite: F", and refuses a file that came under Object Lock.
func TestWebDavCopyCreateConditions(t *testing.T) {
	for overwrite, dst := range map[string]string{"F": "/buckets/b/new.txt", "T": "/buckets/b/keep.txt"} {
		t.Run(overwrite, func(t *testing.T) {
			fs, fake := newCopyFS(t)
			serveDav(davHandler(fs), "COPY", "/buckets/b/empty.txt", map[string]string{"Destination": "http://x" + dst, "Overwrite": overwrite})
			if !assert.Len(t, fake.creates, 1) {
				return
			}
			assert.Equal(t, overwrite == "F", fake.creates[0].OExcl)
			now := time.Now().Unix()
			for _, tc := range []struct {
				extended map[string][]byte
				want     bool
			}{
				{nil, true},
				{map[string][]byte{s3_constants.ExtLegalHoldKey: []byte(s3_constants.LegalHoldOn)}, false},
				{map[string][]byte{s3_constants.ExtRetentionUntilDateKey: []byte(strconv.FormatInt(now+3600, 10))}, false},
				{map[string][]byte{s3_constants.ExtRetentionUntilDateKey: []byte(strconv.FormatInt(now-3600, 10))}, true},
			} {
				assert.Equal(t, tc.want, writeConditionSatisfied(fake.creates[0].Condition, &filer.Entry{Extended: tc.extended}), "%s", tc.extended)
			}
		})
	}
}

// swappedSourceFiler has a file take the place of the collection src from its
// swapAt-th lookup on
type swappedSourceFiler struct {
	copyFiler
	swapAt  int32
	lookups atomic.Int32
}

func (f *swappedSourceFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if (req.Name == "src" || req.Name == "" && req.Directory == "/buckets/b/src") && f.lookups.Add(1) >= f.swapAt {
		req = &filer_pb.LookupDirectoryEntryRequest{Directory: "/buckets/b", Name: "src.bin"}
	}
	return f.copyFiler.LookupDirectoryEntry(ctx, req)
}

func (f *swappedSourceFiler) DeleteEntry(ctx context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	resp, err := f.copyFiler.DeleteEntry(ctx, req)
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.entries, req.Directory+"/"+req.Name)
	return resp, err
}

// A source that stops being a collection during the request is copied as a
// file: the destination file is only removed to make way for a collection.
func TestWebDavCopySourceSwappedKeepsDestination(t *testing.T) {
	outcomes := map[int]bool{}
	for swapAt := int32(1); swapAt <= 12; swapAt++ {
		t.Run(strconv.Itoa(int(swapAt)), func(t *testing.T) {
			fs, fake := newCopyFS(t)
			fake.entries["/buckets/b/src"] = &filer_pb.Entry{Name: "src", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)}}
			fs.option.Filer = startFakeWebDavFiler(t, &swappedSourceFiler{copyFiler: copyFiler{fake}, swapAt: swapAt})
			serveDav(davHandler(fs), "COPY", "/buckets/b/src", map[string]string{"Destination": "http://x/buckets/b/keep.txt"})
			deletes, _, creates := fake.counts()
			assert.Equal(t, creates, deletes)
			for _, create := range fake.creates {
				assert.True(t, create.Entry.IsDirectory)
			}
			outcomes[deletes] = true
		})
	}
	assert.Len(t, outcomes, 2, "the swaps must land on both sides of the copy's own look at the source")
}

// fileTurnedCollectionFiler has the file f become a collection from its
// swapAt-th lookup on
type fileTurnedCollectionFiler struct {
	copyFiler
	swapAt  int32
	lookups atomic.Int32
}

func (f *fileTurnedCollectionFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if (req.Directory == "/buckets/b" && req.Name == "f" || req.Directory == "/buckets/b/f" && req.Name == "") && f.lookups.Add(1) >= f.swapAt {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: "f", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)}}}, nil
	}
	return f.copyFiler.LookupDirectoryEntry(ctx, req)
}

// The X-OC-Mtime of a COPY is for a file: a source that turns into a
// collection during the request neither applies nor accepts it.
func TestCopyOCMtimeOnlyForFile(t *testing.T) {
	outcomes := map[bool]bool{}
	for swapAt := int32(1); swapAt <= 8; swapAt++ {
		t.Run(strconv.Itoa(int(swapAt)), func(t *testing.T) {
			fs, fake := newCopyFS(t)
			fake.entries["/buckets/b/f"] = &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{FileMode: 0644}}
			fs.option.Filer = startFakeWebDavFiler(t, &fileTurnedCollectionFiler{copyFiler: copyFiler{fake}, swapAt: swapAt})
			rec := serveDav(davHandler(fs), "COPY", "/buckets/b/f", map[string]string{
				"Destination": "http://x/buckets/b/new", "X-OC-Mtime": "1577836800",
			})
			collection := false
			for _, create := range fake.creates {
				collection = collection || create.Entry.IsDirectory
			}
			if collection {
				assert.NotEqual(t, "accepted", rec.Header().Get("X-OC-Mtime"))
				for _, create := range fake.creates {
					assert.NotEqual(t, int64(1577836800), create.Entry.GetAttributes().GetMtime(), create.Entry.Name)
				}
			}
			outcomes[collection] = true
		})
	}
	assert.Len(t, outcomes, 2, "the swaps must land on both sides of the copy's own look at the source")
}
