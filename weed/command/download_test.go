package command

import (
	"context"
	"io"
	"mime"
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

	check := func(fids []string, status int, want map[string]string) {
		t.Helper()
		commandExitStatus = 0
		runDownload(cmdDownload, fids)
		require.Equal(t, status, CommandExitStatus(), "FIDs %v", fids)
		requireDownloads(t, dir, want)
	}
	check([]string{incomplete}, 1, nil)
	check([]string{short}, 1, nil)

	require.NoError(t, os.WriteFile(filepath.Join(dir, "twopart"), []byte("original"), 0644))
	check([]string{short}, 1, map[string]string{"twopart": "original"})
	check([]string{incomplete, first}, 1, map[string]string{"twopart": "original", first: "partial"})
	check([]string{complete}, 0, map[string]string{"twopart": "partialpartial", first: "partial"})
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
			require.Error(t, saveDownload(dir, "twopart", "twopart", fail))
			requireDownloads(t, dir, nil)
			require.NoError(t, os.WriteFile(target, []byte("original"), 0644))
			require.Error(t, saveDownload(dir, "twopart", "twopart", fail))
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

func TestDownloadFileInSaveDir(t *testing.T) {
	for _, tc := range []struct {
		name    string
		fid     string
		served  string
		saveAs  string
		list    bool
		prepare func(t *testing.T, dir string)
	}{
		{name: "parent dir", fid: "51,01deadbeef", served: "../escaped.txt", saveAs: "51,01deadbeef"},
		{name: "absolute path", fid: "52,01deadbeef", served: "/escaped.txt", saveAs: "52,01deadbeef"},
		{name: "dot dot", fid: "53,01deadbeef", served: "..", saveAs: "53,01deadbeef"},
		{name: "plain name", fid: "54,01deadbeef", served: "photo.jpg", saveAs: "photo.jpg"},
		{name: "UTF-8", fid: "55,01deadbeef", served: "日报.txt", saveAs: "日报.txt"},
		{name: "UTF-8 with list suffix", fid: "56,01deadbeef", served: "日报-list", saveAs: "日报-list"},
		{name: "legacy list with path", fid: "57,01deadbeef", served: "dir/report-list/", saveAs: "57,01deadbeef", list: true},
		{name: "name taken by a directory", fid: "58,01deadbeef", served: "taken.txt", saveAs: "58,01deadbeef",
			prepare: func(t *testing.T, dir string) {
				require.NoError(t, os.Mkdir(filepath.Join(dir, "taken.txt"), 0755))
			}},
		{name: "name links outside", fid: "59,01deadbeef", served: "linked.txt", saveAs: "59,01deadbeef",
			prepare: func(t *testing.T, dir string) {
				outside := filepath.Join(t.TempDir(), "outside")
				require.NoError(t, os.WriteFile(outside, []byte("keep"), 0644))
				if err := os.Symlink(outside, filepath.Join(dir, "linked.txt")); err != nil {
					t.Skip(err)
				}
				t.Cleanup(func() {
					got, err := os.ReadFile(outside)
					require.NoError(t, err)
					require.Equal(t, "keep", string(got))
				})
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vid, _, _ := strings.Cut(tc.fid, ",")
			operation.InvalidateVolumeIdLocationCache(vid)
			t.Cleanup(func() { operation.InvalidateVolumeIdLocationCache(vid) })
			volumeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": tc.served}))
				if tc.list && path.Base(r.URL.Path) == tc.fid {
					w.Write([]byte(vid + ",02deadbeef"))
					return
				}
				w.Write([]byte("content"))
			}))
			defer volumeServer.Close()

			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			grpcServer := grpc.NewServer()
			master_pb.RegisterSeaweedServer(grpcServer, &lookupMaster{volumeServer: strings.TrimPrefix(volumeServer.URL, "http://")})
			go grpcServer.Serve(listener)
			defer grpcServer.Stop()
			master := pb.ServerAddress("127.0.0.1:1." + strconv.Itoa(listener.Addr().(*net.TCPAddr).Port))

			parent := t.TempDir()
			dir := filepath.Join(parent, "save")
			require.NoError(t, os.Mkdir(dir, 0755))
			if tc.prepare != nil {
				tc.prepare(t, dir)
			}

			require.NoError(t, downloadToFile(func(context.Context) pb.ServerAddress { return master },
				grpc.WithTransportCredentials(insecure.NewCredentials()), tc.fid, dir))

			got, err := os.ReadFile(filepath.Join(dir, tc.saveAs))
			require.NoError(t, err)
			require.Equal(t, "content", string(got))
			entries, err := os.ReadDir(parent)
			require.NoError(t, err)
			require.Len(t, entries, 1, "files written outside the save dir")
		})
	}
}

func TestSaveDownloadTarget(t *testing.T) {
	write := func(f *os.File) error {
		_, err := f.WriteString("download")
		return err
	}
	for _, tc := range []struct {
		name  string
		links map[string]string
		save  string
		saved string
	}{
		{name: "link in the save dir", links: map[string]string{"link": "sub/file"}, save: "link", saved: "sub/file"},
		{name: "link to a link", links: map[string]string{"link": "sub/next", "sub/next": "file"}, save: "link", saved: "sub/file"},
		{name: "parent of a linked dir", links: map[string]string{"linkdir": "sub/deep", "sub/deep/up": "../file"}, save: "linkdir/up", saved: "sub/file"},
		{name: "dangling link", links: map[string]string{"link": "missing"}, save: "link", saved: "fid"},
		{name: "link loop", links: map[string]string{"link": "link"}, save: "link", saved: "fid"},
		{name: "link to the parent", links: map[string]string{"link": "../outside"}, save: "link", saved: "fid"},
		{name: "linked dir outside", links: map[string]string{"linkdir": ".."}, save: "linkdir/outside", saved: "fid"},
		{name: "missing dir", save: "missing/file", saved: "fid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent := t.TempDir()
			dir := filepath.Join(parent, "save")
			require.NoError(t, os.MkdirAll(filepath.Join(dir, "sub", "deep"), 0755))
			require.NoError(t, os.WriteFile(filepath.Join(parent, "outside"), []byte("keep"), 0644))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "sub", "file"), []byte("original"), 0644))
			for link, to := range tc.links {
				if err := os.Symlink(filepath.FromSlash(to), filepath.Join(dir, filepath.FromSlash(link))); err != nil {
					t.Skip(err)
				}
			}
			require.NoError(t, saveDownload(dir, filepath.FromSlash(tc.save), "fid", write))

			got, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(tc.saved)))
			require.NoError(t, err)
			require.Equal(t, "download", string(got))
			for link, to := range tc.links {
				got, err := os.Readlink(filepath.Join(dir, filepath.FromSlash(link)))
				require.NoError(t, err)
				require.Equal(t, filepath.FromSlash(to), got)
			}
			got, err = os.ReadFile(filepath.Join(parent, "outside"))
			require.NoError(t, err)
			require.Equal(t, "keep", string(got))
		})
	}
	t.Run("failed transfer", func(t *testing.T) {
		dir := t.TempDir()
		require.ErrorIs(t, saveDownload(dir, "file", "fid", func(*os.File) error { return io.ErrUnexpectedEOF }), io.ErrUnexpectedEOF)
		requireDownloads(t, dir, nil)
	})
}
