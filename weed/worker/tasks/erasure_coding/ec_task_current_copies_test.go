package erasure_coding

import (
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
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/worker_pb"
	pluginworker "github.com/seaweedfs/seaweedfs/weed/plugin/worker"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// fakeCopyServer is a volume server holding a regular copy (or, with ecx set,
// EC shards) of one volume.
type fakeCopyServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	address pb.ServerAddress
	idx     []byte
	ecx     []byte

	mu        sync.Mutex
	readonly  bool
	persisted bool
	deletes   int
	// restartsAfterIdxRead drops an unpersisted readonly mark once the .idx
	// is read, as a restart would.
	restartsAfterIdxRead bool
}

func (f *fakeCopyServer) VolumeStatus(context.Context, *volume_server_pb.VolumeStatusRequest) (*volume_server_pb.VolumeStatusResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return &volume_server_pb.VolumeStatusResponse{IsReadOnly: f.readonly}, nil
}

func (f *fakeCopyServer) VolumeMarkReadonly(_ context.Context, req *volume_server_pb.VolumeMarkReadonlyRequest) (*volume_server_pb.VolumeMarkReadonlyResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.readonly = true
	f.persisted = f.persisted || req.Persist
	return &volume_server_pb.VolumeMarkReadonlyResponse{}, nil
}

func (f *fakeCopyServer) VolumeDelete(context.Context, *volume_server_pb.VolumeDeleteRequest) (*volume_server_pb.VolumeDeleteResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deletes++
	return &volume_server_pb.VolumeDeleteResponse{}, nil
}

func (f *fakeCopyServer) CopyFile(req *volume_server_pb.CopyFileRequest, stream volume_server_pb.VolumeServer_CopyFileServer) error {
	content := f.idx
	if req.IsEcVolume {
		content = f.ecx
	} else {
		f.mu.Lock()
		f.readonly = f.readonly && (f.persisted || !f.restartsAfterIdxRead)
		f.mu.Unlock()
	}
	if len(content) > 0 {
		if err := stream.Send(&volume_server_pb.CopyFileResponse{FileContent: content}); err != nil {
			return err
		}
	}
	return nil
}

func (f *fakeCopyServer) state() (readonly bool, deletes int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.readonly, f.deletes
}

func startFakeCopyServer(t *testing.T) *fakeCopyServer {
	t.Helper()
	server := &fakeCopyServer{}
	lis, port := listenLoopback(t)
	grpcServer := grpc.NewServer()
	volume_server_pb.RegisterVolumeServerServer(grpcServer, server)
	go grpcServer.Serve(lis)
	t.Cleanup(grpcServer.Stop)
	server.address = pb.NewServerAddressFromLocation(&master_pb.Location{Url: fmt.Sprintf("127.0.0.1:%d", port), GrpcPort: uint32(port)})
	return server
}

// fakeVolumeListMaster lists a regular copy of the volume on each server in
// regular until it is deleted, and EC shards of it on each server in ecOnly.
type fakeVolumeListMaster struct {
	master_pb.UnimplementedSeaweedServer

	mu      sync.Mutex
	regular []*fakeCopyServer
	ecOnly  []*fakeCopyServer
	// appearsAt and goneAt bound the list calls (1-based) a regular copy is
	// listed in, besides its delete.
	appearsAt map[*fakeCopyServer]int
	goneAt    map[*fakeCopyServer]int
	// lingers is how many lists a deleted copy is still listed in.
	lingers   int
	deletedAt map[*fakeCopyServer]int
	err       error
	failFrom  int
	lists     int
}

func (f *fakeVolumeListMaster) VolumeList(_ context.Context, req *master_pb.VolumeListRequest) (*master_pb.VolumeListResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lists++
	if f.err != nil && f.lists >= f.failFrom {
		return nil, f.err
	}
	rack := &master_pb.RackInfo{Id: "rack1"}
	node := func(address pb.ServerAddress, disk *master_pb.DiskInfo) *master_pb.DataNodeInfo {
		host := address.ToHttpAddress()
		grpcPort, _ := strconv.Atoi(strings.TrimPrefix(string(address), host+"."))
		return &master_pb.DataNodeInfo{Id: host, Address: host, GrpcPort: uint32(grpcPort), DiskInfos: map[string]*master_pb.DiskInfo{"": disk}}
	}
	for _, vid := range req.VolumeIds {
		for _, server := range f.regular {
			if f.lists < f.appearsAt[server] || f.goneAt[server] > 0 && f.lists >= f.goneAt[server] {
				continue
			}
			if _, deletes := server.state(); deletes > 0 {
				if f.deletedAt == nil {
					f.deletedAt = make(map[*fakeCopyServer]int)
				}
				if _, seen := f.deletedAt[server]; !seen {
					f.deletedAt[server] = f.lists
				}
				if f.lists-f.deletedAt[server] >= f.lingers {
					continue
				}
			}
			rack.DataNodeInfos = append(rack.DataNodeInfos, node(server.address, &master_pb.DiskInfo{VolumeInfos: []*master_pb.VolumeInformationMessage{{Id: vid}}}))
		}
		for _, server := range f.ecOnly {
			rack.DataNodeInfos = append(rack.DataNodeInfos, node(server.address, &master_pb.DiskInfo{EcShardInfos: []*master_pb.VolumeEcShardInformationMessage{{Id: vid, EcIndexBits: 1}}}))
		}
	}
	return &master_pb.VolumeListResponse{TopologyInfo: &master_pb.TopologyInfo{
		DataCenterInfos: []*master_pb.DataCenterInfo{{Id: "dc1", RackInfos: []*master_pb.RackInfo{rack}}},
	}}, nil
}

func (f *fakeVolumeListMaster) listCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lists
}

func startFakeVolumeListMaster(t *testing.T, master *fakeVolumeListMaster) string {
	t.Helper()
	lis, port := listenLoopback(t)
	grpcServer := grpc.NewServer()
	master_pb.RegisterSeaweedServer(grpcServer, master)
	go grpcServer.Serve(lis)
	t.Cleanup(grpcServer.Stop)
	return fmt.Sprintf("127.0.0.1:%d", port)
}

// newCurrentCopiesTask plans planned as the volume's replicas and target as
// the EC shard holder.
func newCurrentCopiesTask(masterAddress string, target *fakeCopyServer, planned ...*fakeCopyServer) *ErasureCodingTask {
	task := newMasterHolderCleanupTask([]string{masterAddress}, string(planned[0].address), 147, "ec", string(target.address))
	for _, p := range planned {
		task.sources = append(task.sources, &worker_pb.TaskSource{Node: string(p.address), VolumeId: 147})
	}
	return task
}

func TestUnplannedReplicasDedupesAgainstPlannedServers(t *testing.T) {
	planned := []string{"10.0.0.1:8080", "10.0.0.2:8080"}
	current := []pb.ServerAddress{
		"10.0.0.1:8080.18080", // planned, listed with its gRPC port
		"10.0.0.3:8080.18080",
		"10.0.0.3:8080",
		"10.0.0.4:8080",
	}
	require.Equal(t, []string{"10.0.0.3:8080.18080", "10.0.0.4:8080"}, unplannedReplicas(planned, current))
	require.Empty(t, unplannedReplicas(planned, nil))
}

func TestLookupRegularVolumeLocationsSkipsEcOnlyHolders(t *testing.T) {
	regular, ecOnly := startFakeCopyServer(t), startFakeCopyServer(t)
	master := &fakeVolumeListMaster{regular: []*fakeCopyServer{regular}, ecOnly: []*fakeCopyServer{ecOnly}}

	holders, err := pluginworker.LookupRegularVolumeLocations(context.Background(), []string{startFakeVolumeListMaster(t, master)},
		grpc.WithTransportCredentials(insecure.NewCredentials()), 147)
	require.NoError(t, err)
	require.Equal(t, []pb.ServerAddress{regular.address}, holders)
}

// A copy on a server absent from the plan (down at detection, or repaired in
// since) is deleted too; a server holding only EC shards is left alone.
func TestDeleteOriginalVolumeDeletesCopyOutsidePlan(t *testing.T) {
	planned, late, target := startFakeCopyServer(t), startFakeCopyServer(t), startFakeCopyServer(t)
	late.idx = indexBytes(indexEntry{key: 7, size: 100})
	target.ecx = indexBytes(indexEntry{key: 7, size: 100})
	master := &fakeVolumeListMaster{
		regular: []*fakeCopyServer{planned, late},
		ecOnly:  []*fakeCopyServer{target},
	}
	task := newCurrentCopiesTask(startFakeVolumeListMaster(t, master), target, planned)

	require.NoError(t, task.deleteOriginalVolume(context.Background()))

	_, plannedDeletes := planned.state()
	require.Equal(t, 1, plannedDeletes)
	lateReadonly, lateDeletes := late.state()
	require.True(t, lateReadonly, "the late copy is fenced before it is checked")
	require.True(t, late.persisted)
	require.Equal(t, 1, lateDeletes)
	_, targetDeletes := target.state()
	require.Zero(t, targetDeletes, "an EC-only holder gets no regular VolumeDelete")
}

// A persisted readonly mark rewrites <base>.vif, which a disk holding shards
// shares with the EC volume, dropping its EC config.
func TestDeleteOriginalVolumeDoesNotPersistReadonlyOnShardHolder(t *testing.T) {
	planned, lateTarget := startFakeCopyServer(t), startFakeCopyServer(t)
	lateTarget.idx = indexBytes(indexEntry{key: 7, size: 100})
	lateTarget.ecx = indexBytes(indexEntry{key: 7, size: 100})
	master := &fakeVolumeListMaster{regular: []*fakeCopyServer{planned, lateTarget}}
	task := newCurrentCopiesTask(startFakeVolumeListMaster(t, master), lateTarget, planned)

	require.NoError(t, task.deleteOriginalVolume(context.Background()))

	readonly, deletes := lateTarget.state()
	require.True(t, readonly)
	require.False(t, lateTarget.persisted)
	require.Equal(t, 1, deletes)
}

// An unpersisted mark is lost to a restart; the copy may have taken writes
// after its needles were checked, so it is kept.
func TestDeleteOriginalVolumeKeepsShardHolderCopyWritableAfterCheck(t *testing.T) {
	planned, lateTarget := startFakeCopyServer(t), startFakeCopyServer(t)
	lateTarget.idx = indexBytes(indexEntry{key: 7, size: 100})
	lateTarget.ecx = indexBytes(indexEntry{key: 7, size: 100})
	lateTarget.restartsAfterIdxRead = true
	master := &fakeVolumeListMaster{regular: []*fakeCopyServer{planned, lateTarget}}
	task := newCurrentCopiesTask(startFakeVolumeListMaster(t, master), lateTarget, planned)

	require.ErrorContains(t, task.deleteOriginalVolume(context.Background()), "became writable")

	_, deletes := lateTarget.state()
	require.Zero(t, deletes)
}

// The late copy was never readonly during the encode; one holding a needle
// the EC volume lacks is kept readonly and the task fails.
func TestDeleteOriginalVolumeKeepsCopyOutsidePlanWithNeedlesEcLacks(t *testing.T) {
	planned, late, target := startFakeCopyServer(t), startFakeCopyServer(t), startFakeCopyServer(t)
	late.idx = indexBytes(indexEntry{key: 7, size: 100}, indexEntry{key: 8, size: 50})
	target.ecx = indexBytes(indexEntry{key: 7, size: 100})
	master := &fakeVolumeListMaster{regular: []*fakeCopyServer{planned, late}}
	task := newCurrentCopiesTask(startFakeVolumeListMaster(t, master), target, planned)

	err := task.deleteOriginalVolume(context.Background())
	require.ErrorContains(t, err, "1 needles the EC volume lacks")
	require.ErrorContains(t, err, string(late.address))

	lateReadonly, lateDeletes := late.state()
	require.True(t, lateReadonly)
	require.Zero(t, lateDeletes)
}

// An empty stub already removed before distribute may still be listed; it
// must not be deleted again, as its server now shares the EC volume's .vif.
func TestDeleteOriginalVolumeSkipsSweptStubStillListed(t *testing.T) {
	stub, data, target := startFakeCopyServer(t), startFakeCopyServer(t), startFakeCopyServer(t)
	master := &fakeVolumeListMaster{
		regular: []*fakeCopyServer{stub, data},
		goneAt:  map[*fakeCopyServer]int{stub: 2},
	}
	task := newCurrentCopiesTask(startFakeVolumeListMaster(t, master), target, stub, data)
	task.emptyReplicasDeleted = map[string]bool{string(stub.address): true}

	require.NoError(t, task.deleteOriginalVolume(context.Background()))

	_, stubDeletes := stub.state()
	require.Zero(t, stubDeletes)
	_, dataDeletes := data.state()
	require.Equal(t, 1, dataDeletes)
}

// Falling back to the plan would leave any copy outside it in place while the
// task reports success.
func TestDeleteOriginalVolumeFailsWhenMasterLookupFails(t *testing.T) {
	planned, target := startFakeCopyServer(t), startFakeCopyServer(t)
	master := &fakeVolumeListMaster{err: fmt.Errorf("master unavailable")}
	task := newCurrentCopiesTask(startFakeVolumeListMaster(t, master), target, planned)

	require.ErrorContains(t, task.deleteOriginalVolume(context.Background()), "look up current copies")

	_, plannedDeletes := planned.state()
	require.Zero(t, plannedDeletes)
	require.Equal(t, 1, master.listCount())
}

func shortenUnregisterWait(t *testing.T) {
	attempts, interval := regularCopyUnregisterAttempts, regularCopyUnregisterInterval
	regularCopyUnregisterAttempts, regularCopyUnregisterInterval = 5, 10*time.Millisecond
	t.Cleanup(func() { regularCopyUnregisterAttempts, regularCopyUnregisterInterval = attempts, interval })
}

// A deleted copy unregisters with its server's next heartbeat.
func TestDeleteOriginalVolumeWaitsForDeletedCopyToUnregister(t *testing.T) {
	shortenUnregisterWait(t)
	planned, target := startFakeCopyServer(t), startFakeCopyServer(t)
	master := &fakeVolumeListMaster{regular: []*fakeCopyServer{planned}, lingers: 2}
	task := newCurrentCopiesTask(startFakeVolumeListMaster(t, master), target, planned)

	require.NoError(t, task.deleteOriginalVolume(context.Background()))
	require.Equal(t, 4, master.listCount(), "one lookup before the delete, three until the copy is gone")
}

func TestDeleteOriginalVolumeFailsWhenCopyStaysRegistered(t *testing.T) {
	shortenUnregisterWait(t)
	planned, target := startFakeCopyServer(t), startFakeCopyServer(t)
	master := &fakeVolumeListMaster{regular: []*fakeCopyServer{planned}, lingers: 1000}
	task := newCurrentCopiesTask(startFakeVolumeListMaster(t, master), target, planned)

	err := task.deleteOriginalVolume(context.Background())
	require.ErrorContains(t, err, "still has a regular copy")
	require.ErrorContains(t, err, planned.address.ToHttpAddress())
	_, deletes := planned.state()
	require.Equal(t, 1, deletes, "a copy already deleted is not deleted again")
}

// A copy that registers after the pre-delete lookup is deleted too.
func TestDeleteOriginalVolumeDeletesCopyAppearingDuringDelete(t *testing.T) {
	shortenUnregisterWait(t)
	planned, late, target := startFakeCopyServer(t), startFakeCopyServer(t), startFakeCopyServer(t)
	master := &fakeVolumeListMaster{
		regular:   []*fakeCopyServer{planned, late},
		appearsAt: map[*fakeCopyServer]int{late: 2},
	}
	task := newCurrentCopiesTask(startFakeVolumeListMaster(t, master), target, planned)

	require.NoError(t, task.deleteOriginalVolume(context.Background()))

	lateReadonly, lateDeletes := late.state()
	require.True(t, lateReadonly)
	require.Equal(t, 1, lateDeletes)
}

func TestDeleteOriginalVolumeFailsWhenRemainingCopiesCannotBeConfirmed(t *testing.T) {
	shortenUnregisterWait(t)
	planned, target := startFakeCopyServer(t), startFakeCopyServer(t)
	master := &fakeVolumeListMaster{regular: []*fakeCopyServer{planned}, err: fmt.Errorf("master unavailable"), failFrom: 2}
	task := newCurrentCopiesTask(startFakeVolumeListMaster(t, master), target, planned)

	require.ErrorContains(t, task.deleteOriginalVolume(context.Background()), "confirm no regular copy")
	_, deletes := planned.state()
	require.Equal(t, 1, deletes)
}

// Real master and volume servers: the copy on the server outside the plan is
// found through the master, deleted, and seen to unregister.
func TestDeleteOriginalVolumeDeletesCopyOutsidePlanViaMaster(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	cluster := framework.StartDualVolumeCluster(t, matrix.P1())
	serverAddress := func(index int) string {
		_, grpcPort, err := net.SplitHostPort(cluster.VolumeGRPCAddress(index))
		require.NoError(t, err)
		return cluster.VolumeAdminAddress(index) + "." + grpcPort
	}
	const (
		volumeID   = uint32(94786)
		collection = "ec-current-copies"
	)
	var clients []volume_server_pb.VolumeServerClient
	for i := 0; i < 2; i++ {
		conn, client := framework.DialVolumeServer(t, cluster.VolumeGRPCAddress(i))
		t.Cleanup(func() { conn.Close() })
		framework.AllocateVolume(t, client, volumeID, collection)
		clients = append(clients, client)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	require.Eventually(t, func() bool {
		holders, err := pluginworker.LookupRegularVolumeLocations(ctx, []string{cluster.MasterAddress()}, dialOption, volumeID)
		return err == nil && len(holders) == 2
	}, 30*time.Second, 200*time.Millisecond, "master never listed both copies")

	task := newMasterHolderCleanupTask([]string{cluster.MasterAddress()}, serverAddress(0), volumeID, collection, serverAddress(0))
	task.sources = []*worker_pb.TaskSource{{Node: serverAddress(0), VolumeId: volumeID}}

	require.NoError(t, task.deleteOriginalVolume(ctx))

	for i, client := range clients {
		_, err := client.VolumeStatus(ctx, &volume_server_pb.VolumeStatusRequest{VolumeId: volumeID})
		require.Error(t, err, "copy on server %d must be deleted", i)
	}
}
