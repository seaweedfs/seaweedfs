package shell

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
)

// catFiler answers a request to cache the remote file /d/f with cached.
type catFiler struct {
	mountFiler
	cached *filer_pb.Entry
}

func (f *catFiler) CacheRemoteObjectToLocalCluster(_ context.Context, req *filer_pb.CacheRemoteObjectToLocalClusterRequest) (*filer_pb.CacheRemoteObjectToLocalClusterResponse, error) {
	if f.cached == nil || req.Directory != "/d" || req.Name != "f" {
		return nil, errors.New("remote storage unreachable")
	}
	return &filer_pb.CacheRemoteObjectToLocalClusterResponse{Entry: f.cached}, nil
}

func TestFsCat(t *testing.T) {
	// the volume server answers "data" for any chunk
	chunked := func(count int) *filer_pb.Entry {
		entry := &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{FileSize: uint64(4 * count)}}
		for i := range count {
			entry.Chunks = append(entry.Chunks, &filer_pb.FileChunk{
				Fid:          &filer_pb.FileId{VolumeId: 3, FileKey: uint64(i + 1), Cookie: 1},
				Offset:       int64(4 * i),
				Size:         4,
				ModifiedTsNs: 1,
			})
		}
		return entry
	}
	inline := func(size uint64) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "f", Content: []byte("abc"), Attributes: &filer_pb.FuseAttributes{FileSize: size}}
	}
	remoteOnly := &filer_pb.Entry{
		Name:        "f",
		Attributes:  &filer_pb.FuseAttributes{FileSize: 4},
		RemoteEntry: &filer_pb.RemoteEntry{StorageName: "s", RemoteSize: 4},
	}
	masterClient := placementEnv(t, &placementMaster{volumeServer: placementVolumeServer(t)}).MasterClient

	for _, tc := range []struct {
		name          string
		entry, cached *filer_pb.Entry
		want          string
		wantErr       string
	}{
		{name: "chunks", entry: chunked(1), want: "data"},
		{name: "inline content", entry: inline(3), want: "abc"},
		{name: "inline content without a size", entry: inline(0), want: "abc"},
		{name: "inline content grown later", entry: inline(6), want: "abc\x00\x00\x00"},
		{name: "remote file not cached", entry: remoteOnly, cached: chunked(1), want: "data"},
		{name: "remote file that cannot be cached", entry: remoteOnly, wantErr: "remote storage unreachable"},
		{name: "remote file answered uncached", entry: remoteOnly, cached: remoteOnly, wantErr: "is not cached"},
		{name: "remote file replaced by a longer one", entry: remoteOnly, cached: chunked(2), want: "datadata"},
		{name: "remote file replaced by inline content", entry: remoteOnly, cached: inline(3), want: "abc"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			commandEnv := newFsDuTestCommandEnv(t, &catFiler{
				mountFiler: mountFiler{entries: map[util.FullPath]*filer_pb.Entry{"/d/f": tc.entry}},
				cached:     tc.cached,
			})
			commandEnv.MasterClient = masterClient

			var output bytes.Buffer
			err := (&commandFsCat{}).Do([]string{"/d/f"}, commandEnv, &output)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.want, output.String())
		})
	}
}
