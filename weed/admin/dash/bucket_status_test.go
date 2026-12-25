package dash

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// statusTestFiler holds the buckets "there" and "unreadable" in the folder it
// is configured with, and writes nowhere else.
type statusTestFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
}

func (statusTestFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	switch req.Directory + "/" + req.Name {
	case "/objects/there":
		return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: req.Name, IsDirectory: true}}, nil
	case "/objects/unreadable":
		return nil, errors.New("store unavailable")
	}
	return nil, filer_pb.ErrNotFound
}

func (statusTestFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	if req.Directory+"/"+req.Entry.Name != "//objects" && req.Directory != "/objects" {
		return nil, errors.New("not in " + req.Directory)
	}
	if req.Entry.Name == "unreadable" && req.OExcl {
		return &filer_pb.CreateEntryResponse{ErrorCode: filer_pb.FilerError_ENTRY_ALREADY_EXISTS, Error: "entry already exists"}, nil
	}
	return &filer_pb.CreateEntryResponse{}, nil
}

func (statusTestFiler) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	if req.Directory != "/objects" {
		return nil, errors.New("not in " + req.Directory)
	}
	return &filer_pb.UpdateEntryResponse{}, nil
}

func (statusTestFiler) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{DirBuckets: "/objects"}, nil
}

func TestBucketAPIStatusCodes(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, statusTestFiler{})
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	admin := newVolumeServersTestAdmin(t, volumeAccessTestTopology())
	admin.cachedFilers = []string{string(dashAuthAddress(listener.Addr().String()))}
	admin.lastFilerUpdate = time.Now()
	admin.filerCacheExpiration = time.Hour

	const quota = `{"quota_size":1,"quota_unit":"GB","quota_enabled":true}`
	for _, tc := range []struct {
		name    string
		handler http.HandlerFunc
		bucket  string
		body    string
		want    int
	}{
		{"details", admin.ShowBucketDetails, "missing", "", http.StatusNotFound},
		{"lifecycle", admin.ShowBucketLifecycle, "missing", "", http.StatusNotFound},
		{"delete", admin.DeleteBucket, "missing", "", http.StatusNotFound},
		{"quota", admin.UpdateBucketQuota, "missing", quota, http.StatusNotFound},
		{"quota", admin.UpdateBucketQuota, "there", quota, http.StatusOK},
		{"owner", admin.UpdateBucketOwner, "missing", `{"owner":""}`, http.StatusNotFound},
		{"owner", admin.UpdateBucketOwner, "there", `{"owner":""}`, http.StatusOK},
		{"create", admin.CreateBucket, "", `{"name":"there"}`, http.StatusConflict},
		{"create", admin.CreateBucket, "", `{"name":"unreadable"}`, http.StatusConflict},
		{"create", admin.CreateBucket, "", `{"name":"fresh"}`, http.StatusCreated},
	} {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tc.body))
		tc.handler(w, mux.SetURLVars(r, map[string]string{"bucket": tc.bucket}))
		assert.Equal(t, tc.want, w.Code, "%s %s%s: %s", tc.name, tc.bucket, tc.body, w.Body.String())
	}
}

type unconfiguredTestFiler struct{ statusTestFiler }

func (unconfiguredTestFiler) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return nil, errors.New("configuration unavailable")
}

// Without the filer's bucket folder, a miss in the default one proves nothing.
func TestBucketAPINoNotFoundWithoutBucketFolder(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, unconfiguredTestFiler{})
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	admin := newVolumeServersTestAdmin(t, volumeAccessTestTopology())
	admin.cachedFilers = []string{string(dashAuthAddress(listener.Addr().String()))}
	admin.lastFilerUpdate = time.Now()
	admin.filerCacheExpiration = time.Hour

	for name, handler := range map[string]http.HandlerFunc{"details": admin.ShowBucketDetails, "lifecycle": admin.ShowBucketLifecycle} {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		handler(w, mux.SetURLVars(r, map[string]string{"bucket": "missing"}))
		assert.Equal(t, http.StatusInternalServerError, w.Code, "%s: %s", name, w.Body.String())
	}
}
