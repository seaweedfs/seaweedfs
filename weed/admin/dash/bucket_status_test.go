package dash

import (
	"context"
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

// statusTestFiler holds one bucket, "there".
type statusTestFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
}

func (statusTestFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if req.Directory == "/buckets" && req.Name == "there" {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: "there", IsDirectory: true}}, nil
	}
	return nil, filer_pb.ErrNotFound
}

func (statusTestFiler) CreateEntry(context.Context, *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	return &filer_pb.CreateEntryResponse{}, nil
}

func (statusTestFiler) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{DirBuckets: "/buckets"}, nil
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

	for _, tc := range []struct {
		name    string
		handler http.HandlerFunc
		body    string
		want    int
	}{
		{"details", admin.ShowBucketDetails, "", http.StatusNotFound},
		{"lifecycle", admin.ShowBucketLifecycle, "", http.StatusNotFound},
		{"delete", admin.DeleteBucket, "", http.StatusNotFound},
		{"quota", admin.UpdateBucketQuota, `{"quota_enabled":false}`, http.StatusNotFound},
		{"owner", admin.UpdateBucketOwner, `{"owner":""}`, http.StatusNotFound},
	} {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tc.body))
		tc.handler(w, mux.SetURLVars(r, map[string]string{"bucket": "missing"}))
		assert.Equal(t, tc.want, w.Code, "%s: %s", tc.name, w.Body.String())
	}

	w := httptest.NewRecorder()
	admin.CreateBucket(w, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"name":"there"}`)))
	assert.Equal(t, http.StatusConflict, w.Code, "create: %s", w.Body.String())
}
