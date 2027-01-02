package command

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

type catFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	entry        *filer_pb.Entry
	cached       *filer_pb.Entry
	volumeServer string
}

func (f *catFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	return &filer_pb.LookupDirectoryEntryResponse{Entry: f.entry}, nil
}

func (f *catFiler) CacheRemoteObjectToLocalCluster(ctx context.Context, req *filer_pb.CacheRemoteObjectToLocalClusterRequest) (*filer_pb.CacheRemoteObjectToLocalClusterResponse, error) {
	if f.cached == nil || req.Directory != "/d" || req.Name != "f" {
		return nil, errors.New("remote storage unreachable")
	}
	return &filer_pb.CacheRemoteObjectToLocalClusterResponse{Entry: f.cached}, nil
}

func (f *catFiler) LookupVolume(ctx context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	locations := map[string]*filer_pb.Locations{}
	for _, vid := range req.VolumeIds {
		locations[vid] = &filer_pb.Locations{Locations: []*filer_pb.Location{{Url: f.volumeServer}}}
	}
	return &filer_pb.LookupVolumeResponse{LocationsMap: locations}, nil
}

func TestRunFilerCat(t *testing.T) {
	volumeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "", time.Time{}, bytes.NewReader([]byte("chunk!")))
	}))
	defer volumeServer.Close()

	chunked := &filer_pb.Entry{
		Name:       "f",
		Attributes: &filer_pb.FuseAttributes{FileSize: 6},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,01deadbeef", Size: 6, ModifiedTsNs: 1}},
	}
	remoteOnly := &filer_pb.Entry{
		Name:        "f",
		Attributes:  &filer_pb.FuseAttributes{FileSize: 6},
		RemoteEntry: &filer_pb.RemoteEntry{StorageName: "s", RemoteSize: 6},
	}
	// replaced while the filer was asked to cache it
	longer := &filer_pb.Entry{
		Name:       "f",
		Attributes: &filer_pb.FuseAttributes{FileSize: 12},
		Chunks: []*filer_pb.FileChunk{
			{FileId: "3,01deadbeef", Size: 6, ModifiedTsNs: 1},
			{FileId: "3,02deadbeef", Offset: 6, Size: 6, ModifiedTsNs: 1},
		},
	}
	sameSize := &filer_pb.Entry{Name: "f", Content: []byte("abcdef"), Attributes: &filer_pb.FuseAttributes{FileSize: 6}}
	inline := func(size uint64) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "f", Content: []byte("abc"), Attributes: &filer_pb.FuseAttributes{FileSize: size}}
	}

	for _, tc := range []struct {
		name          string
		entry, cached *filer_pb.Entry
		want          string
		wantFailure   bool
		grpcPortInUrl bool
		scheme        string
		userinfo      string
	}{
		{name: "chunks", entry: chunked, want: "chunk!"},
		{name: "inline content", entry: inline(3), want: "abc"},
		{name: "inline content without a size", entry: inline(0), want: "abc"},
		{name: "inline content grown later", entry: inline(6), want: "abc\x00\x00\x00"},
		{name: "empty file", entry: &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{}}},
		{name: "no such file", want: "kept", wantFailure: true},
		{name: "remote file not cached", entry: remoteOnly, cached: chunked, want: "chunk!"},
		{name: "remote file that cannot be cached", entry: remoteOnly, want: "kept", wantFailure: true},
		{name: "remote file answered uncached", entry: remoteOnly, cached: remoteOnly, want: "kept", wantFailure: true},
		{name: "remote file replaced by a longer one", entry: remoteOnly, cached: longer, want: "chunk!chunk!"},
		{name: "remote file replaced by inline content", entry: remoteOnly, cached: sameSize, want: "abcdef"},
		{name: "address with its gRPC port", entry: inline(3), want: "abc", grpcPortInUrl: true},
		{name: "https url", entry: inline(3), want: "abc", scheme: "HTTPS"},
		{name: "user info before an address with its gRPC port", entry: inline(3), want: "abc", grpcPortInUrl: true, userinfo: "user:pw@"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var listener net.Listener
			// the address carries the HTTP port, which is the gRPC port - 10000
			for port := 0; port <= 10000; port = listener.Addr().(*net.TCPAddr).Port {
				var err error
				listener, err = net.Listen("tcp", "127.0.0.1:0")
				require.NoError(t, err)
			}
			grpcServer := grpc.NewServer()
			filer_pb.RegisterSeaweedFilerServer(grpcServer, &catFiler{entry: tc.entry, cached: tc.cached, volumeServer: strings.TrimPrefix(volumeServer.URL, "http://")})
			go grpcServer.Serve(listener)
			defer grpcServer.Stop()

			output := filepath.Join(t.TempDir(), "out")
			require.NoError(t, os.WriteFile(output, []byte("kept"), 0644))
			oldOutput := *filerCat.output
			defer func() { *filerCat.output = oldOutput }()
			*filerCat.output = output

			grpcPort := listener.Addr().(*net.TCPAddr).Port
			address := "127.0.0.1:" + strconv.Itoa(grpcPort-10000)
			if tc.grpcPortInUrl {
				address = "127.0.0.1:8888." + strconv.Itoa(grpcPort)
			}
			url := cmp.Or(tc.scheme, "http") + "://" + tc.userinfo + address + "/d/f"
			require.Equal(t, !tc.wantFailure, runFilerCat(cmdFilerCat, []string{url}))
			got, err := os.ReadFile(output)
			require.NoError(t, err)
			require.Equal(t, tc.want, string(got))
		})
	}
}

func TestRunFilerCatRefusesMalformedAddress(t *testing.T) {
	for _, address := range []string{"127.0.0.1:abc", "127.0.0.1:8888.abc", "127.0.0.1:abc.18888", "127.0.0.1:.18888", "127.0.0.1:8888.0", "127.0.0.1:99999.18888"} {
		t.Run(address, func(t *testing.T) {
			output := filepath.Join(t.TempDir(), "out")
			require.NoError(t, os.WriteFile(output, []byte("kept"), 0644))
			oldOutput := *filerCat.output
			defer func() { *filerCat.output = oldOutput }()
			*filerCat.output = output

			require.False(t, runFilerCat(cmdFilerCat, []string{"http://" + address + "/d/f"}))
			got, err := os.ReadFile(output)
			require.NoError(t, err)
			require.Equal(t, "kept", string(got))
		})
	}
}

func TestCutGrpcPort(t *testing.T) {
	for _, tc := range []struct {
		url, want string
		grpcPort  int
	}{
		{"http://filer:8888.18888/d/f", "http://filer:8888/d/f", 18888},
		{"http://user:pw@filer:8888.18888/d/f?x=1", "http://user:pw@filer:8888/d/f?x=1", 18888},
		{"http://[::1]:8888.18888/d/f", "http://[::1]:8888/d/f", 18888},
		{"http://user:pw@filer.00123/d/f", "http://user:pw@filer.00123/d/f", 0},
		{"http://10.0.0.5/d/f", "http://10.0.0.5/d/f", 0},
		{"http://10.0.0.5:8888/d.18888/f", "http://10.0.0.5:8888/d.18888/f", 0},
	} {
		got, grpcPort := cutGrpcPort(tc.url)
		require.Equal(t, tc.want, got, tc.url)
		require.Equal(t, tc.grpcPort, grpcPort, tc.url)
	}
}
