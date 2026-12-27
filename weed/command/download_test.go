package command

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type lookupMaster struct {
	master_pb.UnimplementedSeaweedServer
	volumeServer string
}

func (m *lookupMaster) LookupVolume(ctx context.Context, req *master_pb.LookupVolumeRequest) (*master_pb.LookupVolumeResponse, error) {
	resp := &master_pb.LookupVolumeResponse{}
	for _, vid := range req.VolumeOrFileIds {
		resp.VolumeIdLocations = append(resp.VolumeIdLocations, &master_pb.LookupVolumeResponse_VolumeIdLocation{
			VolumeOrFileId: vid,
			Locations:      []*master_pb.Location{{Url: m.volumeServer}},
		})
	}
	return resp, nil
}

func TestRunDownload(t *testing.T) {
	for _, tc := range []struct {
		name       string
		fid        string
		status     int
		body       string
		want       string
		errIs      error
		errText    string
		exitStatus int
	}{
		{name: "found", fid: "31,01deadbeef", status: http.StatusOK, body: "new content", want: "new content"},
		{name: "not found", fid: "32,01deadbeef", status: http.StatusNotFound, want: "earlier download", errIs: util_http.ErrNotFound, errText: "404 Not Found", exitStatus: 1},
		{name: "server error", fid: "33,01deadbeef", status: http.StatusInternalServerError, body: "read error", want: "earlier download", errText: "500 Internal Server Error", exitStatus: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// a volume of its own: volume locations are cached across cases and runs
			vid, _, _ := strings.Cut(tc.fid, ",")
			operation.InvalidateVolumeIdLocationCache(vid)
			t.Cleanup(func() { operation.InvalidateVolumeIdLocationCache(vid) })
			var requests atomic.Int32
			volumeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				require.Equal(t, tc.fid, path.Base(r.URL.Path))
				w.WriteHeader(tc.status)
				w.Write([]byte(tc.body))
			}))
			defer volumeServer.Close()

			dir := t.TempDir()
			file := filepath.Join(dir, tc.fid)
			require.NoError(t, os.WriteFile(file, []byte("earlier download"), 0644))

			setupDownload(t, volumeServer, dir)

			err := downloadToFile(func(context.Context) pb.ServerAddress { return pb.ServerAddress(*d.master) },
				grpc.WithTransportCredentials(insecure.NewCredentials()), tc.fid, dir)
			if tc.errText == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.errText)
			}
			if tc.errIs != nil {
				require.ErrorIs(t, err, tc.errIs)
			}

			runDownload(cmdDownload, []string{tc.fid})
			require.Equal(t, int32(2), requests.Load(), "volume server requests")

			got, err := os.ReadFile(file)
			require.NoError(t, err)
			require.Equal(t, tc.want, string(got))
			require.Equal(t, tc.exitStatus, CommandExitStatus())
		})
	}
}

func setupDownload(t *testing.T, volumeServer *httptest.Server, dir string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcServer := grpc.NewServer()
	master_pb.RegisterSeaweedServer(grpcServer, &lookupMaster{volumeServer: strings.TrimPrefix(volumeServer.URL, "http://")})
	go grpcServer.Serve(listener)
	t.Cleanup(grpcServer.Stop)

	oldMaster, oldDir, oldExitStatus := *d.master, *d.dir, commandExitStatus
	t.Cleanup(func() { *d.master, *d.dir, commandExitStatus = oldMaster, oldDir, oldExitStatus })
	// host:httpPort.grpcPort
	*d.master = "127.0.0.1:1." + strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
	*d.dir = dir
	commandExitStatus = 0
}

func TestRunDownloadAfterHeaders(t *testing.T) {
	const (
		incomplete = "34,01deadbeef"
		complete   = "34,02deadbeef"
		first      = "34,03deadbeef"
		second     = "34,04deadbeef"
		missing    = "34,05deadbeef"
		short      = "34,06deadbeef"
	)
	operation.InvalidateVolumeIdLocationCache("34")
	t.Cleanup(func() { operation.InvalidateVolumeIdLocationCache("34") })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch fid := path.Base(r.URL.Path); fid {
		case incomplete, complete:
			w.Header().Set("Content-Disposition", "attachment; filename=twopart-list")
			last := second
			if fid == incomplete {
				last = missing
			}
			w.Write([]byte(first + "\n" + last))
		case missing:
			http.NotFound(w, r)
		case short:
			w.Header().Set("Content-Disposition", "attachment; filename=twopart")
			w.Header().Set("Content-Length", "14")
			w.Write([]byte("partial"))
		case first, second:
			w.Write([]byte("partial"))
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	dir := t.TempDir()
	setupDownload(t, server, dir)
	for _, fid := range []string{incomplete, short} {
		commandExitStatus = 0
		runDownload(cmdDownload, []string{fid})
		require.Equal(t, 1, CommandExitStatus())
		requireDownloads(t, dir, nil)
	}

	require.NoError(t, os.WriteFile(filepath.Join(dir, "twopart"), []byte("original"), 0644))
	commandExitStatus = 0
	runDownload(cmdDownload, []string{short})
	require.Equal(t, 1, CommandExitStatus())
	requireDownloads(t, dir, map[string]string{"twopart": "original"})

	commandExitStatus = 0
	runDownload(cmdDownload, []string{incomplete, first})
	require.Equal(t, 1, CommandExitStatus())
	requireDownloads(t, dir, map[string]string{"twopart": "original", first: "partial"})

	commandExitStatus = 0
	runDownload(cmdDownload, []string{complete})
	require.Equal(t, 0, CommandExitStatus())
	requireDownloads(t, dir, map[string]string{"twopart": "partialpartial", first: "partial"})
}

func TestDownloadToFileLocalFailure(t *testing.T) {
	for _, stage := range []string{"write", "close"} {
		t.Run(stage, func(t *testing.T) {
			dir := t.TempDir()
			target := filepath.Join(dir, "twopart")
			fail := func(f *os.File) error {
				_, err := f.WriteString("partial")
				require.NoError(t, err)
				if stage == "write" {
					return io.ErrShortWrite
				}
				// Force the final Close to fail.
				return f.Close()
			}
			require.Error(t, saveDownload(target, fail))
			requireDownloads(t, dir, nil)
			require.NoError(t, os.WriteFile(target, []byte("original"), 0644))
			require.Error(t, saveDownload(target, fail))
			requireDownloads(t, dir, map[string]string{"twopart": "original"})
		})
	}
}

func requireDownloads(t *testing.T, dir string, want map[string]string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, len(want))
	for name, content := range want {
		got, err := os.ReadFile(filepath.Join(dir, name))
		require.NoError(t, err)
		require.Equal(t, content, string(got), name)
	}
}
