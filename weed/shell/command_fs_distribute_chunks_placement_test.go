package shell

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// placementMaster locates volume 3 on one volume server and records the assigns.
type placementMaster struct {
	master_pb.UnimplementedSeaweedServer
	volumeServer string

	mu      sync.Mutex
	assigns []*master_pb.AssignRequest
}

func (s *placementMaster) KeepConnected(stream master_pb.Seaweed_KeepConnectedServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if err := stream.Send(&master_pb.KeepConnectedResponse{
		VolumeLocation: &master_pb.VolumeLocation{Url: s.volumeServer, PublicUrl: s.volumeServer, NewVids: []uint32{3}},
	}); err != nil {
		return err
	}
	<-stream.Context().Done()
	return nil
}

func (s *placementMaster) Assign(_ context.Context, req *master_pb.AssignRequest) (*master_pb.AssignResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.assigns = append(s.assigns, proto.Clone(req).(*master_pb.AssignRequest))
	return &master_pb.AssignResponse{Fid: "9,0100000001", Count: 1, Location: &master_pb.Location{Url: s.volumeServer}}, nil
}

// fullNodeMaster has no room on the node "full".
type fullNodeMaster struct {
	placementMaster
	nodes []*master_pb.DataNodeInfo
}

func (s *fullNodeMaster) VolumeList(context.Context, *master_pb.VolumeListRequest) (*master_pb.VolumeListResponse, error) {
	return &master_pb.VolumeListResponse{TopologyInfo: &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		RackInfos: []*master_pb.RackInfo{{DataNodeInfos: s.nodes}},
	}}}}, nil
}

func (s *fullNodeMaster) Assign(ctx context.Context, req *master_pb.AssignRequest) (*master_pb.AssignResponse, error) {
	if req.DataNode == "full" {
		return &master_pb.AssignResponse{Error: "no writable volumes"}, nil
	}
	return s.placementMaster.Assign(ctx, req)
}

// placementVolumeServer serves any chunk and takes any upload.
func placementVolumeServer(t *testing.T) (address string) {
	volumeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			w.Write([]byte("data"))
			return
		}
		w.WriteHeader(http.StatusCreated)
		w.Write([]byte(`{"size":4}`))
	}))
	t.Cleanup(volumeServer.Close)
	util_http.InitGlobalHttpClient()
	return strings.TrimPrefix(volumeServer.URL, "http://")
}

func placementEnv(t *testing.T, master master_pb.SeaweedServer) *CommandEnv {
	commandEnv, cancel := discoveryEnv(startFakeDiscoveryMaster(t, master), 10*time.Second)
	t.Cleanup(cancel)
	require.Eventually(t, func() bool {
		_, err := commandEnv.MasterClient.LookupVolumeServerUrl("3")
		return err == nil
	}, 10*time.Second, 10*time.Millisecond)
	return commandEnv
}

// What was moved is saved, but the command does not succeed.
func TestFsDistributeChunksReportsFailedMoves(t *testing.T) {
	node := func(id string, volumes ...*master_pb.VolumeInformationMessage) *master_pb.DataNodeInfo {
		return &master_pb.DataNodeInfo{Id: id, DiskInfos: map[string]*master_pb.DiskInfo{"": {VolumeInfos: volumes}}}
	}
	source := node("a", &master_pb.VolumeInformationMessage{Id: 3})
	for _, tt := range []struct {
		name    string
		nodes   []*master_pb.DataNodeInfo
		wantErr string
		want    []string
	}{
		{"none", []*master_pb.DataNodeInfo{source, node("b"), node("c")}, "", []string{"3", "9", "9"}},
		{"some", []*master_pb.DataNodeInfo{source, node("b"), node("full")}, "1 of 2 moves failed", []string{"3", "3", "9"}},
		{"all", []*master_pb.DataNodeInfo{source, node("full")}, "1 of 1 moves failed", []string{"3", "3", "3"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			file := &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{}, Chunks: []*filer_pb.FileChunk{makeChunk(3, 1, 0), makeChunk(3, 2, 4), makeChunk(3, 3, 8)}}
			files := &mountFiler{entries: map[util.FullPath]*filer_pb.Entry{"/f": file}}
			commandEnv := placementEnv(t, &fullNodeMaster{placementMaster: placementMaster{volumeServer: placementVolumeServer(t)}, nodes: tt.nodes})
			commandEnv.option.FilerAddress = newFsDuTestCommandEnv(t, files).FilerAddress()

			var out bytes.Buffer
			err := (&commandFsDistributeChunks{}).Do([]string{"-path=/f", "-apply"}, commandEnv, &out)
			if tt.wantErr == "" {
				require.NoError(t, err, out.String())
			} else {
				require.ErrorContains(t, err, tt.wantErr, out.String())
				assert.NotContains(t, out.String(), "Redistribution complete")
			}
			var volumes []string
			for _, chunk := range files.entries["/f"].Chunks {
				volume, _, _ := strings.Cut(chunk.GetFileIdString(), ",")
				volumes = append(volumes, volume)
			}
			sort.Strings(volumes)
			assert.Equal(t, tt.want, volumes, out.String())
		})
	}
}

func TestFsDistributeChunksKeepsVolumePlacement(t *testing.T) {
	master := &placementMaster{volumeServer: placementVolumeServer(t)}
	commandEnv := placementEnv(t, master)

	for _, tt := range []struct {
		name string
		info *master_pb.VolumeInformationMessage
		want *master_pb.AssignRequest
	}{
		{
			name: "plain volume",
			info: &master_pb.VolumeInformationMessage{Id: 3},
			want: &master_pb.AssignRequest{Count: 1, Replication: "000"},
		},
		{
			name: "collection, replicated, ssd, ttl",
			info: &master_pb.VolumeInformationMessage{Id: 3, Collection: "c", ReplicaPlacement: 1, DiskType: "ssd", Ttl: 0x0303},
			want: &master_pb.AssignRequest{Count: 1, Replication: "001", Collection: "c", DiskType: "ssd", Ttl: "3d"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			master.assigns = nil
			volumes := map[uint32]*master_pb.VolumeInformationMessage{3: tt.info}
			chunk := &filer_pb.FileChunk{FileId: "3,0100000001", Size: 4}
			manifest := &filer_pb.FileChunk{FileId: "3,0200000001", Size: 4, IsChunkManifest: true}

			manifestRequest := manifestAssignRequest(volumes, []*filer_pb.FileChunk{chunk, manifest})
			moved, err := executeChunkMoves(commandEnv, io.Discard, []chunkMove{{chunk: chunk, fromNode: "a", toNode: "b"}}, volumes)
			require.NoError(t, err)
			require.Equal(t, 1, moved)
			_, err = newShellSaveAsChunk(commandEnv, manifestRequest, false)(strings.NewReader("manifest"), "", 0, 0, 0)
			require.NoError(t, err)

			require.Len(t, master.assigns, 2)
			data := proto.Clone(tt.want).(*master_pb.AssignRequest)
			data.DataNode = "b"
			assert.Truef(t, proto.Equal(data, master.assigns[0]), "data chunk assigned with %v, want %v", master.assigns[0], data)
			assert.Truef(t, proto.Equal(tt.want, master.assigns[1]), "manifest assigned with %v, want %v", master.assigns[1], tt.want)
		})
	}
}

func TestManifestAssignRequestTtl(t *testing.T) {
	volumes := map[uint32]*master_pb.VolumeInformationMessage{
		3: {Id: 3, Collection: "c", Ttl: 0x0103},
		4: {Id: 4, Collection: "c", Ttl: 0x0103},
		5: {Id: 5, Collection: "c", Ttl: 0x0303},
		6: {Id: 6, Collection: "c"},
	}
	for _, tt := range []struct {
		name      string
		data      []string
		manifests []string
		want      string
	}{
		{"one manifest", []string{"4,02"}, []string{"3,01"}, "1d"},
		{"the same ttl", []string{"4,02", "3,02"}, []string{"3,01", "4,01"}, "1d"},
		{"another ttl", []string{"3,02"}, []string{"3,01", "5,01", "4,01"}, ""},
		{"no ttl first", []string{"3,02"}, []string{"6,01", "3,01"}, ""},
		{"a data chunk without ttl", []string{"3,02", "6,02"}, []string{"3,01"}, ""},
		{"a data chunk on an unknown volume", []string{"3,02", "7,02"}, []string{"3,01"}, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var chunks []*filer_pb.FileChunk
			for _, fid := range tt.data {
				chunks = append(chunks, &filer_pb.FileChunk{FileId: fid + "00000001"})
			}
			for _, fid := range tt.manifests {
				chunks = append(chunks, &filer_pb.FileChunk{FileId: fid + "00000001", IsChunkManifest: true})
			}
			request := manifestAssignRequest(volumes, chunks)
			assert.Equal(t, tt.want, request.Ttl)
			assert.Equal(t, "c", request.Collection)
		})
	}
}
