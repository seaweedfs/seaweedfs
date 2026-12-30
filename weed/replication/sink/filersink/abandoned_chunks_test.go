package filersink

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// deletingVolume is a volume server that records the chunks deleted from it.
type deletingVolume struct {
	volume_server_pb.UnimplementedVolumeServerServer
	mu      sync.Mutex
	deleted []string
}

type deletingTarget struct {
	cipherTargetFiler
	grpcPort  uint32
	createErr error
}

func (d *deletingTarget) LookupDirectoryEntry(context.Context, *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	return nil, filer_pb.ErrNotFound
}

func (d *deletingTarget) CreateEntry(context.Context, *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	return &filer_pb.CreateEntryResponse{}, d.createErr
}

func (d *deletingTarget) LookupVolume(_ context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	resp := &filer_pb.LookupVolumeResponse{LocationsMap: map[string]*filer_pb.Locations{}}
	for _, vid := range req.VolumeIds {
		resp.LocationsMap[vid] = &filer_pb.Locations{Locations: []*filer_pb.Location{{Url: d.volume, GrpcPort: d.grpcPort}}}
	}
	return resp, nil
}

func (d *deletingVolume) BatchDelete(_ context.Context, req *volume_server_pb.BatchDeleteRequest) (*volume_server_pb.BatchDeleteResponse, error) {
	resp := &volume_server_pb.BatchDeleteResponse{}
	for _, fileId := range req.FileIds {
		d.record(fileId)
		resp.Results = append(resp.Results, &volume_server_pb.DeleteResult{FileId: fileId, Status: http.StatusAccepted})
	}
	return resp, nil
}

func (d *deletingVolume) record(fileId string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.deleted = append(d.deleted, fileId)
}

func TestCreateEntryDeletesTheChunksOfAFailedCopy(t *testing.T) {
	packed := []*filer_pb.FileChunk{{FileId: "5,01637037d6", Size: 10}}
	filer_pb.BeforeEntrySerialization(packed)
	manifest, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: packed})
	require.NoError(t, err)

	for _, tc := range []struct {
		name      string
		byFiler   bool
		lastSize  uint64
		createErr error
		deleted   []string
	}{
		{"direct", false, 11, nil, []string{"9,01637037d6", "9,02637037d6", "9,03637037d6"}},
		{"through the filer", true, 11, nil, []string{"9,01637037d6", "9,02637037d6", "9,03637037d6"}},
		{"copied whole", false, 10, nil, nil},
		{"save without a known outcome", false, 10, errors.New("ensure parent"), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			volume := &memoryVolume{
				data:    map[string][]byte{"5,01637037d6": []byte("0123456789"), "5,02637037d6": []byte("0123456789"), "6,03637037d6": manifest},
				gzipped: map[string]bool{},
			}
			target, volumes := &deletingTarget{createErr: tc.createErr}, &deletingVolume{}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if fileId := r.URL.Query().Get("proxyChunkId"); fileId != "" {
					if r.Header.Get("Authorization") != "Bearer write" {
						w.WriteHeader(http.StatusUnauthorized)
						return
					}
					r.URL.Path = "/" + fileId
				}
				if r.Method == http.MethodDelete {
					volumes.record(strings.TrimPrefix(r.URL.Path, "/"))
					w.WriteHeader(http.StatusAccepted)
					return
				}
				volume.ServeHTTP(w, r)
			}))
			defer server.Close()
			target.volume = strings.TrimPrefix(server.URL, "http://")

			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			target.grpcPort = uint32(listener.Addr().(*net.TCPAddr).Port)
			grpcServer := grpc.NewServer()
			filer_pb.RegisterSeaweedFilerServer(grpcServer, target)
			volume_server_pb.RegisterVolumeServerServer(grpcServer, volumes)
			go grpcServer.Serve(listener)
			t.Cleanup(func() { grpcServer.Stop(); pb.InvalidateGrpcConnection(listener.Addr().String()) })

			entry := &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{Mtime: 5}, Chunks: []*filer_pb.FileChunk{
				{FileId: "6,03637037d6", Size: 10, IsChunkManifest: true},
				{FileId: "5,01637037d6", Offset: 10, Size: 10},
				{FileId: "5,02637037d6", Offset: 20, Size: tc.lastSize},
			}}
			fs := &FilerSink{}
			require.NoError(t, fs.DoInitialize(target.volume, listener.Addr().String(), "/dst", "", "", 0, "", grpc.WithTransportCredentials(insecure.NewCredentials()), tc.byFiler))
			fs.executor = util.NewLimitedConcurrentExecutor(1)
			fs.SetSourceFiler(startSourceFilerWithEntry(t, entry, target.volume, "5", "6"))
			fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))
			fs.SetFilerJwtProvider(func(isWrite bool) security.EncodedJwt {
				if isWrite {
					return "write"
				}
				return "read"
			})

			err = fs.CreateEntry("/dst/f", entry, nil)
			if tc.lastSize == 11 {
				require.ErrorIs(t, err, errChunkSizeMismatch)
			} else {
				require.Equal(t, tc.createErr != nil, err != nil, "%v", err)
			}
			volumes.mu.Lock()
			defer volumes.mu.Unlock()
			require.ElementsMatch(t, tc.deleted, volumes.deleted)
		})
	}
}
