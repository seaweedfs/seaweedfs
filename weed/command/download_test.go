package command

import (
	"context"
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
	"github.com/seaweedfs/seaweedfs/weed/security"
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
	// with jwt.signing.read set, the volume server wants a token for the file id
	security.SetVolumeReadTokenProvider(func(_ context.Context, fid string) string { return "read " + fid })
	t.Cleanup(func() { security.SetVolumeReadTokenProvider(nil) })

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
		{name: "count suffix", fid: "34,01deadbeef_1", status: http.StatusOK, body: "second", want: "second"},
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
				baseId, _, _ := strings.Cut(tc.fid, "_")
				if r.Header.Get("Authorization") != security.BearerPrefix+"read "+baseId {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				w.WriteHeader(tc.status)
				w.Write([]byte(tc.body))
			}))
			defer volumeServer.Close()

			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			grpcServer := grpc.NewServer()
			master_pb.RegisterSeaweedServer(grpcServer, &lookupMaster{volumeServer: strings.TrimPrefix(volumeServer.URL, "http://")})
			go grpcServer.Serve(listener)
			defer grpcServer.Stop()

			dir := t.TempDir()
			file := filepath.Join(dir, tc.fid)
			require.NoError(t, os.WriteFile(file, []byte("earlier download"), 0644))

			oldMaster, oldDir, oldExitStatus := *d.master, *d.dir, commandExitStatus
			defer func() { *d.master, *d.dir, commandExitStatus = oldMaster, oldDir, oldExitStatus }()
			// host:httpPort.grpcPort
			*d.master = "127.0.0.1:1." + strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
			*d.dir = dir
			commandExitStatus = 0

			err = downloadToFile(func(context.Context) pb.ServerAddress { return pb.ServerAddress(*d.master) },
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

func TestReadJwtSignsBaseFileId(t *testing.T) {
	security.SetVolumeReadTokenProvider(func(_ context.Context, fid string) string { return fid })
	t.Cleanup(func() { security.SetVolumeReadTokenProvider(nil) })
	for fid, want := range map[string]string{
		"3,01637037d6":       "3,01637037d6",
		"3,01637037d6_1":     "3,01637037d6",
		"3,01637037d6.jpg":   "3,01637037d6",
		"3,01637037d6_1.jpg": "3,01637037d6",
	} {
		require.Equal(t, want, readJwt(fid), fid)
	}
}

func TestDownloadFileList(t *testing.T) {
	security.SetVolumeReadTokenProvider(func(_ context.Context, fid string) string { return "read " + fid })
	t.Cleanup(func() { security.SetVolumeReadTokenProvider(nil) })

	for _, tc := range []struct {
		name       string
		listFid    string
		parts      []string
		lastStatus int
		want       string
		errText    string
	}{
		{name: "all parts", listFid: "41,01deadbeef", parts: []string{"42,01deadbeef", "43,01deadbeef"}, lastStatus: http.StatusOK, want: "part 42,01deadbeef" + "part 43,01deadbeef"},
		{name: "failed part", listFid: "44,01deadbeef", parts: []string{"45,01deadbeef", "46,01deadbeef"}, lastStatus: http.StatusInternalServerError, want: "earlier download", errText: "500 Internal Server Error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, fid := range append([]string{tc.listFid}, tc.parts...) {
				vid, _, _ := strings.Cut(fid, ",")
				operation.InvalidateVolumeIdLocationCache(vid)
				t.Cleanup(func() { operation.InvalidateVolumeIdLocationCache(vid) })
			}
			volumeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				fid := path.Base(r.URL.Path)
				if r.Header.Get("Authorization") != security.BearerPrefix+"read "+fid {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				switch fid {
				case tc.listFid:
					w.Header().Set("Content-Disposition", `attachment; filename="big.bin-list"`)
					w.Write([]byte(strings.Join(tc.parts, "\n")))
				case tc.parts[len(tc.parts)-1]:
					w.WriteHeader(tc.lastStatus)
					w.Write([]byte("part " + fid))
				default:
					w.Write([]byte("part " + fid))
				}
			}))
			defer volumeServer.Close()

			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			grpcServer := grpc.NewServer()
			master_pb.RegisterSeaweedServer(grpcServer, &lookupMaster{volumeServer: strings.TrimPrefix(volumeServer.URL, "http://")})
			go grpcServer.Serve(listener)
			defer grpcServer.Stop()
			master := pb.ServerAddress("127.0.0.1:1." + strconv.Itoa(listener.Addr().(*net.TCPAddr).Port))

			dir := t.TempDir()
			file := filepath.Join(dir, "big.bin")
			require.NoError(t, os.WriteFile(file, []byte("earlier download"), 0644))

			err = downloadToFile(func(context.Context) pb.ServerAddress { return master },
				grpc.WithTransportCredentials(insecure.NewCredentials()), tc.listFid, dir)
			if tc.errText == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.errText)
			}

			got, err := os.ReadFile(file)
			require.NoError(t, err)
			require.Equal(t, tc.want, string(got))
			entries, err := os.ReadDir(dir)
			require.NoError(t, err)
			require.Len(t, entries, 1, "files left in the download dir")
		})
	}
}
