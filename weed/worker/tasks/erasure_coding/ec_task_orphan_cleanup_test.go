package erasure_coding

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/test/volume_server/framework"
	"github.com/seaweedfs/seaweedfs/test/volume_server/matrix"
	"github.com/seaweedfs/seaweedfs/weed/admin/topology"
	"github.com/seaweedfs/seaweedfs/weed/ec"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	storagetypes "github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/worker/types"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// cleanupOrphanSourceReplicas must not delete a source replica that has come
// back writable: it may hold writes the EC shards do not contain. A still
// readonly replica is the genuine orphan and is deleted.
func TestCleanupOrphanSkipsWritableSourceReplica(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	clusterHarness := framework.StartVolumeCluster(t, matrix.P1())
	conn, grpcClient := framework.DialVolumeServer(t, clusterHarness.VolumeGRPCAddress())
	defer conn.Close()

	const volumeID = uint32(955)
	framework.AllocateVolume(t, grpcClient, volumeID, "")

	clusterInfo := &types.ClusterInfo{
		ActiveTopology: buildSingleNodeTopology(t, clusterHarness.VolumeServerAddress(), volumeID),
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}
	metric := &types.VolumeHealthMetrics{VolumeID: volumeID, Collection: ""}
	backdateOrphanSource(t, volumeID, "", clusterHarness.VolumeServerAddress())

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Writable source replica: must be left intact.
	deleted, err := cleanupOrphanSourceReplicas(ctx, clusterInfo, metric, 0)
	require.NoError(t, err)
	require.Equal(t, 0, deleted, "a writable source replica must not be deleted")
	require.True(t, volumeExists(t, grpcClient, volumeID), "writable source volume must still exist")

	// Mark readonly: now it is a genuine orphan and must be deleted.
	_, err = grpcClient.VolumeMarkReadonly(ctx, &volume_server_pb.VolumeMarkReadonlyRequest{VolumeId: volumeID})
	require.NoError(t, err)

	deleted, err = cleanupOrphanSourceReplicas(ctx, clusterInfo, metric, 0)
	require.NoError(t, err)
	require.Equal(t, 1, deleted, "a readonly orphan source replica must be deleted")
	require.False(t, volumeExists(t, grpcClient, volumeID), "readonly orphan source volume must be deleted")
}

func volumeExists(t *testing.T, client volume_server_pb.VolumeServerClient, volumeID uint32) bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := client.VolumeStatus(ctx, &volume_server_pb.VolumeStatusRequest{VolumeId: volumeID})
	return err == nil
}

// buildSingleNodeTopology builds an ActiveTopology with one node (at serverAddr)
// holding the regular volume, so cleanupOrphanSourceReplicas resolves the
// replica to the live test server and its gRPC calls reach it.
func buildSingleNodeTopology(t *testing.T, serverAddr string, volumeID uint32) *topology.ActiveTopology {
	t.Helper()
	at := topology.NewActiveTopology(10)
	topologyInfo := &master_pb.TopologyInfo{
		DataCenterInfos: []*master_pb.DataCenterInfo{{
			Id: "dc1",
			RackInfos: []*master_pb.RackInfo{{
				Id: "rack1",
				DataNodeInfos: []*master_pb.DataNodeInfo{{
					Id: serverAddr,
					DiskInfos: map[string]*master_pb.DiskInfo{
						"hdd": {
							DiskId: 0,
							VolumeInfos: []*master_pb.VolumeInformationMessage{
								{Id: volumeID, Collection: "", DiskId: 0},
							},
						},
					},
				}},
			}},
		}},
	}
	require.NoError(t, at.UpdateTopology(topologyInfo))
	return at
}

// fakeOrphanServer is a stub VolumeServer serving a read-only source replica's
// .idx or an EC shard holder's .ecx, and recording a VolumeDelete.
type fakeOrphanServer struct {
	volume_server_pb.UnimplementedVolumeServerServer

	mu      sync.Mutex
	files   map[string][]byte
	copyErr error
	stall   bool
	deleted bool
}

func (f *fakeOrphanServer) VolumeStatus(context.Context, *volume_server_pb.VolumeStatusRequest) (*volume_server_pb.VolumeStatusResponse, error) {
	return &volume_server_pb.VolumeStatusResponse{IsReadOnly: true}, nil
}

func (f *fakeOrphanServer) VolumeDelete(context.Context, *volume_server_pb.VolumeDeleteRequest) (*volume_server_pb.VolumeDeleteResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleted = true
	return &volume_server_pb.VolumeDeleteResponse{}, nil
}

func (f *fakeOrphanServer) CopyFile(req *volume_server_pb.CopyFileRequest, stream grpc.ServerStreamingServer[volume_server_pb.CopyFileResponse]) error {
	if f.copyErr != nil {
		return f.copyErr
	}
	if f.stall {
		<-stream.Context().Done()
		return stream.Context().Err()
	}
	f.mu.Lock()
	content, found := f.files[req.GetExt()]
	f.mu.Unlock()
	if !found || req.GetIsEcVolume() != (req.GetExt() == ".ecx") {
		return fmt.Errorf("volume %d%s not found", req.GetVolumeId(), req.GetExt())
	}
	return stream.Send(&volume_server_pb.CopyFileResponse{FileContent: content})
}

func (f *fakeOrphanServer) setFile(ext string, content []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.files[ext] = content
}

func (f *fakeOrphanServer) wasDeleted() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.deleted
}

func startFakeOrphanServer(t *testing.T, server *fakeOrphanServer) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcServer := grpc.NewServer()
	volume_server_pb.RegisterVolumeServerServer(grpcServer, server)
	go grpcServer.Serve(lis)
	t.Cleanup(grpcServer.Stop)
	_, port, err := net.SplitHostPort(lis.Addr().String())
	require.NoError(t, err)
	return "127.0.0.1:0." + port
}

// indexEntry is one index record; an unset offset is derived from the key.
type indexEntry struct {
	key    uint64
	size   storagetypes.Size
	offset int64
}

func indexBytes(entries ...indexEntry) []byte {
	var buf bytes.Buffer
	for _, e := range entries {
		offset := e.offset
		if offset == 0 {
			offset = int64(e.key) * 8
		}
		buf.Write(needle_map.ToBytes(storagetypes.NeedleId(e.key), storagetypes.ToOffset(offset), e.size))
	}
	return buf.Bytes()
}

// buildOrphanTopology places the regular replica on replicaAddr and the full
// EC shard set on holderAddr. The holder reports its gRPC port in GrpcPort
// rather than in its id, so it is reachable only through that port.
func buildOrphanTopology(t *testing.T, replicaAddr, holderAddr string, volumeID uint32) *topology.ActiveTopology {
	t.Helper()
	grpcPort, err := strconv.Atoi(holderAddr[strings.LastIndex(holderAddr, ".")+1:])
	require.NoError(t, err)
	at := topology.NewActiveTopology(10)
	require.NoError(t, at.UpdateTopology(&master_pb.TopologyInfo{
		DataCenterInfos: []*master_pb.DataCenterInfo{{
			Id: "dc1",
			RackInfos: []*master_pb.RackInfo{{
				Id: "rack1",
				DataNodeInfos: []*master_pb.DataNodeInfo{
					{Id: replicaAddr, DiskInfos: map[string]*master_pb.DiskInfo{"hdd": {
						VolumeInfos: []*master_pb.VolumeInformationMessage{{Id: volumeID}},
					}}},
					{Id: "ec-holder", Address: "127.0.0.1:1", GrpcPort: uint32(grpcPort), DiskInfos: map[string]*master_pb.DiskInfo{"hdd": {
						EcShardInfos: []*master_pb.VolumeEcShardInformationMessage{{
							Id:          volumeID,
							EcIndexBits: uint32(1)<<erasure_coding.TotalShardsCount - 1,
							EncodeTsNs:  1,
						}},
					}}},
				},
			}},
		}},
	}))
	return at
}

// A read-only source replica is deleted only when the EC volume's .ecx accounts
// for every live needle in its .idx: held at the same size, or deleted at the
// same offset.
func TestCleanupOrphanChecksSourceNeedlesAgainstEcx(t *testing.T) {
	const volumeID = uint32(956)
	ecx := indexBytes(
		indexEntry{key: 1, size: 100},
		indexEntry{key: 2, size: storagetypes.TombstoneFileSize},
		indexEntry{key: 3, size: 100},
	)

	tests := []struct {
		name        string
		idx         []byte
		ecxCopyErr  error
		wantDeleted bool
		wantErr     bool
	}{
		{
			name:        "live needles held in ecx or deleted there in place",
			idx:         indexBytes(indexEntry{key: 1, size: 100}, indexEntry{key: 2, size: 100}, indexEntry{key: 3, size: 100}),
			wantDeleted: true,
		},
		{
			name:        "live needles in ecx at other offsets",
			idx:         indexBytes(indexEntry{key: 1, size: 100, offset: 800}, indexEntry{key: 3, size: 100, offset: 808}),
			wantDeleted: true,
		},
		{
			name: "needle rewritten at another size",
			idx:  indexBytes(indexEntry{key: 1, size: 100}, indexEntry{key: 3, size: 100}, indexEntry{key: 3, size: 150, offset: 800}),
		},
		{
			name: "needle deleted in ecx but rewritten in the replica",
			idx:  indexBytes(indexEntry{key: 1, size: 100}, indexEntry{key: 2, size: 100, offset: 800}),
		},
		{
			name: "live needle absent from ecx",
			idx:  indexBytes(indexEntry{key: 1, size: 100}, indexEntry{key: 4, size: 100}, indexEntry{key: 5, size: 100}),
		},
		{
			name:        "needle absent from ecx is deleted in the replica",
			idx:         indexBytes(indexEntry{key: 1, size: 100}, indexEntry{key: 4, size: 100}, indexEntry{key: 4, size: storagetypes.TombstoneFileSize}),
			wantDeleted: true,
		},
		{
			name:       "ecx copy fails",
			idx:        indexBytes(indexEntry{key: 1, size: 100}),
			ecxCopyErr: fmt.Errorf("holder unreachable"),
			wantErr:    true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			replica := &fakeOrphanServer{files: map[string][]byte{".idx": tt.idx}}
			holder := &fakeOrphanServer{files: map[string][]byte{".ecx": ecx}, copyErr: tt.ecxCopyErr}
			replicaAddr := startFakeOrphanServer(t, replica)
			clusterInfo := &types.ClusterInfo{
				ActiveTopology: buildOrphanTopology(t, replicaAddr, startFakeOrphanServer(t, holder), volumeID),
				GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
			}
			backdateOrphanSource(t, volumeID, "", replicaAddr)
			metric := &types.VolumeHealthMetrics{VolumeID: volumeID}

			deleted, err := cleanupOrphanSourceReplicas(context.Background(), clusterInfo, metric, erasure_coding.TotalShardsCount)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tt.wantDeleted, replica.wasDeleted())
			if tt.wantDeleted {
				require.Equal(t, 1, deleted)
			} else {
				require.Equal(t, 0, deleted)
			}
			require.False(t, holder.wasDeleted())
		})
	}
}

// backdateOrphanSource records a sighting old enough for cleanup to act on.
func backdateOrphanSource(t *testing.T, volumeID uint32, collection, server string) {
	t.Helper()
	key := orphanSourceKey{volumeID: volumeID, collection: collection, server: server}
	orphanSourceSightings.Lock()
	orphanSourceSightings.firstSeen[key] = orphanSourceSighting{
		at:             time.Now().Add(-minOrphanSourceCoexistence - time.Minute),
		expectedShards: erasure_coding.TotalShardsCount,
	}
	orphanSourceSightings.Unlock()
	t.Cleanup(func() { forgetOrphanSource(key) })
}

// A replica first seen beside the shards is left alone; once it has sat there
// for minOrphanSourceCoexistence it is deleted, still subject to the needle check.
func TestCleanupOrphanWaitsForSustainedCoexistence(t *testing.T) {
	const volumeID = uint32(957)
	ecx := indexBytes(indexEntry{key: 1, size: 100}, indexEntry{key: 2, size: 100})
	replica := &fakeOrphanServer{files: map[string][]byte{".idx": indexBytes(indexEntry{key: 1, size: 100}, indexEntry{key: 3, size: 100})}}
	holder := &fakeOrphanServer{files: map[string][]byte{".ecx": ecx}}
	replicaAddr := startFakeOrphanServer(t, replica)
	clusterInfo := &types.ClusterInfo{
		ActiveTopology: buildOrphanTopology(t, replicaAddr, startFakeOrphanServer(t, holder), volumeID),
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}
	metric := &types.VolumeHealthMetrics{VolumeID: volumeID}
	t.Cleanup(func() { forgetOrphanSource(orphanSourceKey{volumeID: volumeID, server: replicaAddr}) })

	deleted, err := cleanupOrphanSourceReplicas(context.Background(), clusterInfo, metric, erasure_coding.TotalShardsCount)
	require.NoError(t, err)
	require.Equal(t, 0, deleted)
	require.False(t, replica.wasDeleted(), "a replica first seen beside the shards must not be deleted")

	backdateOrphanSource(t, volumeID, "", replicaAddr)
	deleted, err = cleanupOrphanSourceReplicas(context.Background(), clusterInfo, metric, erasure_coding.TotalShardsCount)
	require.NoError(t, err)
	require.Equal(t, 0, deleted)
	require.False(t, replica.wasDeleted(), "an aged replica holding needles the EC volume lacks must be kept")

	replica.setFile(".idx", indexBytes(indexEntry{key: 1, size: 100}, indexEntry{key: 2, size: 100}))
	deleted, err = cleanupOrphanSourceReplicas(context.Background(), clusterInfo, metric, erasure_coding.TotalShardsCount)
	require.NoError(t, err)
	require.Equal(t, 1, deleted)
	require.True(t, replica.wasDeleted())
}

// A sighting is forgotten once the replica no longer sits beside a complete
// shard set, so a later coexistence (such as a decode) waits from scratch.
func TestOrphanSourceSightingResetsWhenCoexistenceEnds(t *testing.T) {
	const volumeID = uint32(958)
	ecx := indexBytes(indexEntry{key: 1, size: 100})
	replica := &fakeOrphanServer{files: map[string][]byte{".idx": indexBytes(indexEntry{key: 1, size: 100})}}
	holder := &fakeOrphanServer{files: map[string][]byte{".ecx": ecx}}
	replicaAddr := startFakeOrphanServer(t, replica)
	fullTopology := buildOrphanTopology(t, replicaAddr, startFakeOrphanServer(t, holder), volumeID)
	clusterInfo := &types.ClusterInfo{
		ActiveTopology: fullTopology,
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}
	metric := &types.VolumeHealthMetrics{VolumeID: volumeID}
	key := orphanSourceKey{volumeID: volumeID, server: replicaAddr}
	backdateOrphanSource(t, volumeID, "", replicaAddr)
	goneKey := orphanSourceKey{volumeID: volumeID, server: "127.0.0.1:0.1"}
	backdateOrphanSource(t, volumeID, "", goneKey.server)

	pruneOrphanSourceSightings(fullTopology)
	orphanSourceSightings.Lock()
	_, kept := orphanSourceSightings.firstSeen[key]
	_, goneKept := orphanSourceSightings.firstSeen[goneKey]
	orphanSourceSightings.Unlock()
	require.True(t, kept, "a sighting must survive while the coexistence lasts")
	require.False(t, goneKept, "a sighting of a server no longer holding the replica must be forgotten")

	pruneOrphanSourceSightings(buildSingleNodeTopology(t, replicaAddr, volumeID))
	orphanSourceSightings.Lock()
	_, kept = orphanSourceSightings.firstSeen[key]
	orphanSourceSightings.Unlock()
	require.False(t, kept, "a sighting must be forgotten once the shards are gone")

	deleted, err := cleanupOrphanSourceReplicas(context.Background(), clusterInfo, metric, erasure_coding.TotalShardsCount)
	require.NoError(t, err)
	require.Equal(t, 0, deleted)
	require.False(t, replica.wasDeleted(), "a renewed coexistence must wait again")
}

// A collection encoded with fewer shards than the default ratio is complete at
// its own count, so its sighting must age instead of being pruned every cycle.
func TestOrphanSourceSightingKeepsCustomRatioShardSet(t *testing.T) {
	const volumeID = uint32(960)
	const customShards = 9
	replica := &fakeOrphanServer{files: map[string][]byte{".idx": indexBytes(indexEntry{key: 1, size: 100})}}
	holder := &fakeOrphanServer{files: map[string][]byte{".ecx": indexBytes(indexEntry{key: 1, size: 100})}}
	replicaAddr := startFakeOrphanServer(t, replica)
	at := buildOrphanTopology(t, replicaAddr, startFakeOrphanServer(t, holder), volumeID)
	topologyInfo := at.GetTopologyInfo()
	topologyInfo.DataCenterInfos[0].RackInfos[0].DataNodeInfos[1].DiskInfos["hdd"].EcShardInfos[0].EcIndexBits = uint32(1)<<customShards - 1
	require.NoError(t, at.UpdateTopology(topologyInfo))
	clusterInfo := &types.ClusterInfo{
		ActiveTopology: at,
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}
	key := orphanSourceKey{volumeID: volumeID, server: replicaAddr}
	t.Cleanup(func() { forgetOrphanSource(key) })
	sightOrphanSource(key, customShards, time.Now().Add(-minOrphanSourceCoexistence-time.Minute))

	pruneOrphanSourceSightings(at)
	deleted, err := cleanupOrphanSourceReplicas(context.Background(), clusterInfo, &types.VolumeHealthMetrics{VolumeID: volumeID}, customShards)
	require.NoError(t, err)
	require.Equal(t, 1, deleted)
	require.True(t, replica.wasDeleted(), "a sighting of a complete custom-ratio shard set must survive the prune")
}

// A holder that stalls mid-read is given up on after ec.IndexReadTimeout
// and the .ecx is read from the next holder instead.
func TestCleanupOrphanReadsEcxPastStalledHolder(t *testing.T) {
	const volumeID = uint32(959)
	saved := ec.IndexReadTimeout
	ec.IndexReadTimeout = 200 * time.Millisecond
	t.Cleanup(func() { ec.IndexReadTimeout = saved })

	ecx := indexBytes(indexEntry{key: 1, size: 100})
	replica := &fakeOrphanServer{files: map[string][]byte{".idx": ecx}}
	stalled := &fakeOrphanServer{stall: true}
	holder := &fakeOrphanServer{files: map[string][]byte{".ecx": ecx}}
	replicaAddr := startFakeOrphanServer(t, replica)
	half := func(addr string, bits uint32) *master_pb.DataNodeInfo {
		return &master_pb.DataNodeInfo{Id: addr, DiskInfos: map[string]*master_pb.DiskInfo{"hdd": {
			EcShardInfos: []*master_pb.VolumeEcShardInformationMessage{{Id: volumeID, EcIndexBits: bits, EncodeTsNs: 1}},
		}}}
	}
	at := topology.NewActiveTopology(10)
	require.NoError(t, at.UpdateTopology(&master_pb.TopologyInfo{
		DataCenterInfos: []*master_pb.DataCenterInfo{{
			Id: "dc1",
			RackInfos: []*master_pb.RackInfo{{
				Id: "rack1",
				DataNodeInfos: []*master_pb.DataNodeInfo{
					{Id: replicaAddr, DiskInfos: map[string]*master_pb.DiskInfo{"hdd": {
						VolumeInfos: []*master_pb.VolumeInformationMessage{{Id: volumeID}},
					}}},
					half(startFakeOrphanServer(t, stalled), uint32(1)<<erasure_coding.DataShardsCount-1),
					half(startFakeOrphanServer(t, holder), (uint32(1)<<erasure_coding.TotalShardsCount-1)&^(uint32(1)<<erasure_coding.DataShardsCount-1)),
				},
			}},
		}},
	}))
	clusterInfo := &types.ClusterInfo{
		ActiveTopology: at,
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}
	backdateOrphanSource(t, volumeID, "", replicaAddr)

	deleted, err := cleanupOrphanSourceReplicas(context.Background(), clusterInfo, &types.VolumeHealthMetrics{VolumeID: volumeID}, erasure_coding.TotalShardsCount)
	require.NoError(t, err)
	require.Equal(t, 1, deleted)
	require.True(t, replica.wasDeleted())
}
