package operation

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type chunkAssignRecorder struct {
	master_pb.UnimplementedSeaweedServer
	request atomic.Pointer[master_pb.AssignRequest]
}

func (s *chunkAssignRecorder) Assign(_ context.Context, req *master_pb.AssignRequest) (*master_pb.AssignResponse, error) {
	s.request.Store(req)
	// Stop before the upload needs a volume server.
	return nil, status.Error(codes.InvalidArgument, "recorded assignment")
}

func TestFilePartUploadKeepsChunkDataCenter(t *testing.T) {
	master := &chunkAssignRecorder{}
	addr := startFakeServer(t, master)
	part := FilePart{FileSize: (1 << 20) + 1, Pref: StoragePreference{DataCenter: "dc1"}}
	_, err := part.Upload(1, func(context.Context) pb.ServerAddress { return addr }, false, "", grpc.WithTransportCredentials(insecure.NewCredentials()))
	req := master.request.Load()
	if req == nil || req.Count != 2 {
		t.Fatalf("expected one batch assignment for two chunks, got %v (upload error: %v)", req, err)
	}
	if req.DataCenter != part.Pref.DataCenter {
		t.Fatalf("chunk assignment data center = %q, want %q", req.DataCenter, part.Pref.DataCenter)
	}
}

func TestFilePartUploadSplitsIntoFullChunks(t *testing.T) {
	for _, tc := range []struct {
		size int64
		want uint64
	}{
		{1<<20 + 1, 2},
		{2 << 20, 2},
		{2<<20 + 1, 3},
	} {
		master := &chunkAssignRecorder{}
		addr := startFakeServer(t, master)
		part := FilePart{FileSize: tc.size, Pref: StoragePreference{DataCenter: "dc1"}}
		_, err := part.Upload(1, func(context.Context) pb.ServerAddress { return addr }, false, "", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if req := master.request.Load(); req == nil || req.Count != tc.want {
			t.Errorf("%d bytes in 1 MB chunks: got assignment %v, want %d chunks (upload error: %v)", tc.size, req, tc.want, err)
		}
	}
}

func TestFilePartUploadQueryParams(t *testing.T) {
	for _, tc := range []struct {
		name      string
		modTime   int64
		fsync     bool
		wantTs    string
		wantFsync string
	}{
		{name: "neither", wantTs: "", wantFsync: ""},
		{name: "modTime only", modTime: 1700000000, wantTs: "1700000000", wantFsync: ""},
		{name: "fsync only", fsync: true, wantTs: "", wantFsync: "true"},
		{name: "modTime and fsync", modTime: 1700000000, fsync: true, wantTs: "1700000000", wantFsync: "true"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var gotQuery url.Values
			var gotRawQuery string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotQuery = r.URL.Query()
				gotRawQuery = r.URL.RawQuery
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"size":5}`))
			}))
			defer srv.Close()

			part := FilePart{
				Reader:   strings.NewReader("hello"),
				FileName: "test.txt",
				FileSize: 5,
				ModTime:  tc.modTime,
				Fsync:    tc.fsync,
				Server:   strings.TrimPrefix(srv.URL, "http://"),
				Fid:      "1,abc123",
			}
			_, err := part.Upload(0, nil, false, "", grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatalf("Upload() error = %v", err)
			}
			if got := gotQuery.Get("ts"); got != tc.wantTs {
				t.Errorf("query ts = %q, want %q (rawQuery=%q)", got, tc.wantTs, gotRawQuery)
			}
			if got := gotQuery.Get("fsync"); got != tc.wantFsync {
				t.Errorf("query fsync = %q, want %q (rawQuery=%q)", got, tc.wantFsync, gotRawQuery)
			}
		})
	}
}

func TestNewFilePartsClosesOpenedFilesOnError(t *testing.T) {
	dir := t.TempDir()
	first := filepath.Join(dir, "first.txt")
	second := filepath.Join(dir, "second.txt")
	missing := filepath.Join(dir, "missing.txt")
	for _, p := range []string{first, second} {
		if err := os.WriteFile(p, []byte("ok"), 0o600); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
	}

	parts, err := NewFileParts([]string{first, second, missing})
	if err == nil {
		for _, p := range parts {
			if closer, ok := p.Reader.(interface{ Close() error }); ok {
				_ = closer.Close()
			}
		}
		t.Fatal("NewFileParts() error = nil, want error for missing file")
	}
	if parts != nil {
		t.Fatalf("NewFileParts() returned %d parts on error, want nil", len(parts))
	}

	if runtime.GOOS == "linux" {
		entries, err := os.ReadDir("/proc/self/fd")
		if err != nil {
			t.Fatalf("read /proc/self/fd: %v", err)
		}
		for _, e := range entries {
			target, err := os.Readlink(filepath.Join("/proc/self/fd", e.Name()))
			if err != nil {
				continue
			}
			if target == first || target == second {
				t.Errorf("file descriptor %s still open for %s after NewFileParts error", e.Name(), target)
			}
		}
	}
}
