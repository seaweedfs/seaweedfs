package s3api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// overMarkerFiler holds the marker "o/", so it refuses the object "o" as a file and on the
// directory of the marker.
type overMarkerFiler struct {
	*ambiguousPutFiler
	txnErr error
}

func newOverMarkerFiler(volume *fakeVolumeServer) *overMarkerFiler {
	return &overMarkerFiler{ambiguousPutFiler: &ambiguousPutFiler{volume: volume, entries: map[string]*filer_pb.Entry{
		"/buckets/b": {Name: "b", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
		"/buckets/b/o": {Name: "o", IsDirectory: true,
			Attributes: &filer_pb.FuseAttributes{Mime: s3_constants.FolderMimeType}},
		"/buckets/b/src": {Name: "src", Attributes: &filer_pb.FuseAttributes{FileSize: 5, Mtime: 1},
			Chunks: []*filer_pb.FileChunk{{FileId: "3,6500000001", Size: 5}}},
	}}}
}

func (f *overMarkerFiler) CreateEntry(context.Context, *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	return &filer_pb.CreateEntryResponse{Error: filer_pb.ErrExistingIsDirectory.Error(), ErrorCode: filer_pb.FilerError_EXISTING_IS_DIRECTORY}, nil
}

func (f *overMarkerFiler) ObjectTransaction(context.Context, *filer_pb.ObjectTransactionRequest) (*filer_pb.ObjectTransactionResponse, error) {
	if f.txnErr != nil {
		return nil, f.txnErr
	}
	return &filer_pb.ObjectTransactionResponse{Error: filer_pb.ErrExistingIsDirectory.Error(), ErrorCode: filer_pb.FilerError_EXISTING_IS_DIRECTORY, FailedMutation: new(int32)}, nil
}

// An object refused over a marker is stored nowhere, so its chunks are deleted. They stay
// when an earlier answer was lost.
func TestObjectOverMarkerReclaimsChunks(t *testing.T) {
	for _, tc := range []struct {
		name    string
		op      string
		routed  bool
		txnErr  error
		deleted int
	}{
		{name: "put", op: "put", deleted: 1},
		{name: "routed put", op: "put", routed: true, deleted: 1},
		{name: "routed put with its answer lost", op: "put", routed: true, txnErr: status.Error(codes.Unavailable, "EOF")},
		{name: "copy", op: "copy", deleted: 1},
		{name: "routed copy", op: "copy", routed: true, deleted: 1},
		{name: "rename", op: "rename", deleted: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			volume := startFakeVolumeServer(t)
			volume.stored["3,6500000001"] = []byte("hello")
			filer := newOverMarkerFiler(volume)
			filer.txnErr = tc.txnErr
			address := startFakeFiler(t, filer)
			s3a := newPutTestServer(t, address)
			s3a.iam = &IdentityAccessManagement{}
			s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Ownership: s3_constants.OwnershipObjectWriter})
			if tc.routed {
				s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, address)
				s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{address}, 1)
			}
			r := mux.SetURLVars(httptest.NewRequest(http.MethodPut, "/b/o", nil), map[string]string{"bucket": "b", "object": "o"})

			switch tc.op {
			case "rename":
				src := filer.entries["/buckets/b/src"]
				require.Equal(t, s3err.ErrExistingObjectIsDirectory, s3a.renameKeyHoldingNestedKeys(t.Context(), "b", "src", "o", cloneProtoEntry(src), cloneProtoEntry(src)))
			case "copy":
				r.Header.Set("X-Amz-Copy-Source", "/b/src")
				w := httptest.NewRecorder()
				s3a.CopyObjectHandler(w, r)
				require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
				require.Contains(t, w.Body.String(), "<Code>ExistingObjectIsDirectory</Code>")
			default:
				_, code, _ := s3a.putToFiler(r, "/buckets/b/o", strings.NewReader("hello"), "b", "o", 1, 0, nil, false, "")
				if tc.txnErr == nil {
					require.Equal(t, s3err.ErrExistingObjectIsDirectory, code)
				} else {
					require.NotEqual(t, s3err.ErrNone, code)
				}
			}
			s3a.orphanCleanups.Wait(time.Minute)
			require.Len(t, volume.deleted(), tc.deleted)
			require.NotContains(t, volume.deleted(), "3,6500000001")
		})
	}
}

type overMarkerCompleteFiler struct{ *memCompleteFiler }

func (overMarkerCompleteFiler) CreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	return (&overMarkerFiler{}).CreateEntry(ctx, req)
}

// A completion refused over a marker keeps the upload, so that it can be sent again once
// the marker is deleted.
func TestCompleteMultipartUploadOverMarkerKeepsUpload(t *testing.T) {
	for _, versioning := range []string{"", s3_constants.VersioningSuspended} {
		t.Run("versioning "+versioning, func(t *testing.T) {
			f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
			s3a := newCompleteTestServer(t, f)
			s3a.option.Filers = []pb.ServerAddress{startFakeFiler(t, overMarkerCompleteFiler{f})}
			s3a.filerClient = wdclient.NewFilerClient(s3a.option.Filers, s3a.option.GrpcDialOption, "")
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: versioning})

			_, code := completeU1(s3a)
			require.Equal(t, s3err.ErrExistingObjectIsDirectory, code)
			require.Contains(t, f.entries[s3a.genUploadsFolder("b")], "u1")
			require.Contains(t, f.entries[s3a.genUploadsFolder("b")+"/u1"], "0001.part")
		})
	}
}
