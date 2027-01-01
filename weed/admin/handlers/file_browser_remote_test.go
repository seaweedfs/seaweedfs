package handlers

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/admin/dash"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

// remoteFiler has the file notes.txt of a mounted remote, which it has not cached
// yet, replaced.txt, which a directory replaces before it is cached, the directory
// prefix, which is an object in the remote too, and grown.txt, which was extended
// past its inline content.
type remoteFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	cacheErr error
}

func (f *remoteFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	entry := &filer_pb.Entry{Name: req.Name, Attributes: &filer_pb.FuseAttributes{FileSize: 5}}
	if req.Name == "grown.txt" {
		entry.Content = []byte("abc")
	} else {
		entry.RemoteEntry = &filer_pb.RemoteEntry{RemoteSize: 5}
		entry.IsDirectory = req.Name == "prefix"
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: entry}, nil
}

func (f *remoteFiler) CacheRemoteObjectToLocalCluster(_ context.Context, req *filer_pb.CacheRemoteObjectToLocalClusterRequest) (*filer_pb.CacheRemoteObjectToLocalClusterResponse, error) {
	if f.cacheErr != nil {
		return nil, f.cacheErr
	}
	if req.Name == "replaced.txt" {
		return &filer_pb.CacheRemoteObjectToLocalClusterResponse{Entry: &filer_pb.Entry{Name: req.Name, IsDirectory: true}}, nil
	}
	return &filer_pb.CacheRemoteObjectToLocalClusterResponse{Entry: &filer_pb.Entry{
		Name: req.Name, Attributes: &filer_pb.FuseAttributes{FileSize: 5}, Content: []byte("hello"),
	}}, nil
}

func TestDownloadOfFilesWithoutLocalChunks(t *testing.T) {
	for _, tc := range []struct {
		name, file string
		cacheErr   error
		wantCode   int
		wantBody   string
	}{
		{"uncached remote file", "notes.txt", nil, http.StatusOK, "hello"},
		{"remote not reachable", "notes.txt", errors.New("unreachable"), http.StatusBadGateway, ""},
		{"replaced by a directory", "replaced.txt", nil, http.StatusBadGateway, ""},
		{"directory with an object of its own", "prefix", nil, http.StatusBadGateway, ""},
		{"grown inline file", "grown.txt", nil, http.StatusOK, "abc\x00\x00"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filerAddress := serveCreateFolderTest(t, func(s *grpc.Server) {
				filer_pb.RegisterSeaweedFilerServer(s, &remoteFiler{cacheErr: tc.cacheErr})
			})
			masterAddress := serveCreateFolderTest(t, func(s *grpc.Server) {
				master_pb.RegisterSeaweedServer(s, &createFolderMaster{filer: filerAddress})
			})
			adminServer := dash.NewAdminServer(masterAddress, "", nil, "", 0, 0, "")
			t.Cleanup(adminServer.Shutdown)
			h := &FileBrowserHandlers{adminServer: adminServer}

			w := httptest.NewRecorder()
			h.DownloadFile(w, httptest.NewRequest(http.MethodGet, "/api/files/download?path=/mnt/"+tc.file, nil))
			if w.Code != tc.wantCode || tc.wantCode == http.StatusOK && w.Body.String() != tc.wantBody {
				t.Errorf("download: %d %q, want %d %q", w.Code, w.Body, tc.wantCode, tc.wantBody)
			}

			content, _, err := h.fetchFileContentGrpc(context.Background(), "/mnt/"+tc.file, maxViewFileSize)
			if tc.file == "notes.txt" && (string(content) != tc.wantBody || (err != nil) != (tc.cacheErr != nil)) {
				t.Errorf("view: %q, %v, want %q", content, err, tc.wantBody)
			}
		})
	}
}
