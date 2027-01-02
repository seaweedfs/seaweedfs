package vacuum

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/admin/topology"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/worker_pb"
	"github.com/seaweedfs/seaweedfs/weed/worker/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// vacuumTestServer holds one volume with half its bytes deleted.
type vacuumTestServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	readOnly, diskSpaceLow, canDeleteMark bool
	belowThreshold, statusFails           bool
	onCompact, onCommit                   func()

	mu                                 sync.Mutex
	compacted, markedWritable, cleaned bool
	stopping                           int // cleanups refused before the compaction ends
}

func (s *vacuumTestServer) VacuumVolumeCheck(context.Context, *volume_server_pb.VacuumVolumeCheckRequest) (*volume_server_pb.VacuumVolumeCheckResponse, error) {
	ratio := 0.5
	if s.belowThreshold {
		ratio = 0.1
	}
	return &volume_server_pb.VacuumVolumeCheckResponse{GarbageRatio: ratio, DiskSpaceLow: s.diskSpaceLow, CanDeleteMark: s.canDeleteMark}, nil
}

func (s *vacuumTestServer) VolumeStatus(context.Context, *volume_server_pb.VolumeStatusRequest) (*volume_server_pb.VolumeStatusResponse, error) {
	if s.statusFails {
		return nil, errors.New("volume status failed")
	}
	return &volume_server_pb.VolumeStatusResponse{IsReadOnly: s.readOnly}, nil
}

// CopyFile sends an empty index.
func (s *vacuumTestServer) CopyFile(*volume_server_pb.CopyFileRequest, volume_server_pb.VolumeServer_CopyFileServer) error {
	return nil
}

func (s *vacuumTestServer) VacuumVolumeCompact(*volume_server_pb.VacuumVolumeCompactRequest, volume_server_pb.VolumeServer_VacuumVolumeCompactServer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.compacted = true
	if s.onCompact != nil {
		s.onCompact()
	}
	return nil
}

func (s *vacuumTestServer) VacuumVolumeCleanup(context.Context, *volume_server_pb.VacuumVolumeCleanupRequest) (*volume_server_pb.VacuumVolumeCleanupResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping > 0 {
		s.stopping--
		return nil, errors.New("cleanup volume 7: volume 7 is compacting")
	}
	s.cleaned = true
	return &volume_server_pb.VacuumVolumeCleanupResponse{}, nil
}

func (s *vacuumTestServer) VacuumVolumeCommit(context.Context, *volume_server_pb.VacuumVolumeCommitRequest) (*volume_server_pb.VacuumVolumeCommitResponse, error) {
	if s.onCommit != nil {
		s.onCommit()
	}
	return &volume_server_pb.VacuumVolumeCommitResponse{IsReadOnly: s.readOnly}, nil
}

func (s *vacuumTestServer) VolumeMarkWritable(context.Context, *volume_server_pb.VolumeMarkWritableRequest) (*volume_server_pb.VolumeMarkWritableResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.markedWritable = true
	return &volume_server_pb.VolumeMarkWritableResponse{}, nil
}

func startVacuumTestServer(t *testing.T, server *vacuumTestServer) string {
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

func TestVacuumTaskKeepsReadOnlyCopiesAsTheMasterDoes(t *testing.T) {
	for _, tt := range []struct {
		name   string
		server *vacuumTestServer
		want   bool
	}{
		{"writable", &vacuumTestServer{}, true},
		{"read-only", &vacuumTestServer{readOnly: true}, false},
		{"read-only for low disk space", &vacuumTestServer{readOnly: true, diskSpaceLow: true}, true},
		{"read-only but takes deletes", &vacuumTestServer{readOnly: true, canDeleteMark: true}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			address := startVacuumTestServer(t, tt.server)
			task := NewVacuumTask("vacuum", []string{address}, 7, "", grpc.WithTransportCredentials(insecure.NewCredentials()))
			err := task.Execute(context.Background(), &worker_pb.TaskParams{
				VolumeId:   7,
				TaskParams: &worker_pb.TaskParams_VacuumParams{VacuumParams: &worker_pb.VacuumTaskParams{GarbageThreshold: 0.3}},
			})
			require.NoError(t, err)
			tt.server.mu.Lock()
			defer tt.server.mu.Unlock()
			assert.Equal(t, tt.want, tt.server.compacted, "compacted")
		})
	}
}

func TestVacuumTaskMarksWritableOnlyWhenNoCopyIsReadOnly(t *testing.T) {
	for _, tt := range []struct {
		name         string
		peer         *vacuumTestServer
		wantWritable bool
	}{
		{"writable peer", &vacuumTestServer{}, true},
		{"read-only peer", &vacuumTestServer{readOnly: true}, false},
		{"writable peer below the threshold", &vacuumTestServer{belowThreshold: true}, true},
		{"read-only peer below the threshold", &vacuumTestServer{belowThreshold: true, readOnly: true}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			writable := &vacuumTestServer{}
			servers := []string{startVacuumTestServer(t, writable), startVacuumTestServer(t, tt.peer)}
			task := NewVacuumTask("vacuum", servers, 7, "", grpc.WithTransportCredentials(insecure.NewCredentials()))
			err := task.Execute(context.Background(), &worker_pb.TaskParams{
				VolumeId:   7,
				TaskParams: &worker_pb.TaskParams_VacuumParams{VacuumParams: &worker_pb.VacuumTaskParams{GarbageThreshold: 0.3}},
			})
			require.NoError(t, err)
			writable.mu.Lock()
			defer writable.mu.Unlock()
			assert.True(t, writable.compacted, "compacted")
			assert.Equal(t, tt.wantWritable, writable.markedWritable, "marked writable")
		})
	}
}

// A copy that does not answer may have missed deletes that only the other one
// still records.
func TestVacuumTaskWaitsForACopyThatDoesNotAnswer(t *testing.T) {
	writable := &vacuumTestServer{}
	servers := []string{startVacuumTestServer(t, writable), startVacuumTestServer(t, &vacuumTestServer{belowThreshold: true, statusFails: true})}
	task := NewVacuumTask("vacuum", servers, 7, "", grpc.WithTransportCredentials(insecure.NewCredentials()))
	err := task.Execute(context.Background(), &worker_pb.TaskParams{
		VolumeId:   7,
		TaskParams: &worker_pb.TaskParams_VacuumParams{VacuumParams: &worker_pb.VacuumTaskParams{GarbageThreshold: 0.3}},
	})
	require.ErrorContains(t, err, "deletes are not on every copy")
	writable.mu.Lock()
	defer writable.mu.Unlock()
	assert.False(t, writable.compacted, "compacted")
	assert.False(t, writable.markedWritable, "marked writable")
}

func TestVacuumTaskCleansUpWhenTheJobIsCancelled(t *testing.T) {
	for _, step := range []string{"compact", "commit"} {
		t.Run(step, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			stop := func() {
				cancel()
				time.Sleep(200 * time.Millisecond) // the client gives up before the answer
			}
			first, second := &vacuumTestServer{}, &vacuumTestServer{stopping: 1}
			if step == "compact" {
				second.onCompact = stop
			} else {
				second.onCommit = stop
			}
			servers := []string{startVacuumTestServer(t, first), startVacuumTestServer(t, second)}
			task := NewVacuumTask("vacuum", servers, 7, "", grpc.WithTransportCredentials(insecure.NewCredentials()))
			err := task.Execute(ctx, &worker_pb.TaskParams{
				VolumeId:   7,
				TaskParams: &worker_pb.TaskParams_VacuumParams{VacuumParams: &worker_pb.VacuumTaskParams{GarbageThreshold: 0.3}},
			})
			require.Error(t, err)
			for i, server := range []*vacuumTestServer{first, second} {
				server.mu.Lock()
				assert.True(t, server.compacted, "server %d compacted", i)
				committed := step == "commit" && server == first
				assert.Equal(t, !committed, server.cleaned, "the files on server %d are removed unless committed", i)
				server.mu.Unlock()
			}
		})
	}
}

func TestDetectionSkipsVolumesMissingACopy(t *testing.T) {
	node := func(id string, volumes ...*master_pb.VolumeInformationMessage) *master_pb.DataNodeInfo {
		return &master_pb.DataNodeInfo{Id: id, DiskInfos: map[string]*master_pb.DiskInfo{
			"": {MaxVolumeCount: 10, VolumeCount: int64(len(volumes)), VolumeInfos: volumes},
		}}
	}
	// volume 1 (001) has one of its two copies, volume 2 (001) has both
	volume := func(id uint32) *master_pb.VolumeInformationMessage {
		return &master_pb.VolumeInformationMessage{Id: id, ReplicaPlacement: 1}
	}
	activeTopology := topology.NewActiveTopology(10)
	require.NoError(t, activeTopology.UpdateTopology(&master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		Id: "dc1", RackInfos: []*master_pb.RackInfo{{Id: "r1", DataNodeInfos: []*master_pb.DataNodeInfo{
			node("a:8080", volume(1), volume(2)),
			node("b:8080", volume(2)),
		}}},
	}}}))
	metric := func(id uint32, server string) *types.VolumeHealthMetrics {
		return &types.VolumeHealthMetrics{VolumeID: id, Server: server, ExpectedReplicas: 1, GarbageRatio: 0.5, Age: time.Hour}
	}

	results, err := Detection([]*types.VolumeHealthMetrics{metric(1, "a:8080"), metric(2, "a:8080"), metric(2, "b:8080")},
		&types.ClusterInfo{ActiveTopology: activeTopology}, deriveVacuumConfig(nil))
	require.NoError(t, err)
	var proposed []uint32
	for _, result := range results {
		proposed = append(proposed, result.VolumeID)
	}
	assert.Equal(t, []uint32{2}, proposed)
}
