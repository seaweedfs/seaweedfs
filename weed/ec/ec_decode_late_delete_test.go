package ec

import (
	"context"
	"maps"
	"net"
	"slices"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// decodingVolumeServer takes a delete into its journal while the volume is
// being generated, and another one right before its shards are unmounted.
type decodingVolumeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	mu       sync.Mutex
	journal  []types.NeedleId
	index    []byte // the .ecx; without it, one of a live needle
	mounted  bool
	unsynced []string // deleted in the decoded volume
	deleted  []string // the same, and on disk
	syncs    int
	readonly bool // the decoded volume takes no writes
	exposed  bool // shards were unmounted while it took some
	purged   bool

	noShards      bool // none on its disks either
	failMounts    bool
	failJournal   bool
	failUnmounts  int // how many unmounts fail, after taking the shards down
	volumeDeleted bool
}

func (s *decodingVolumeServer) CopyFile(req *volume_server_pb.CopyFileRequest, stream volume_server_pb.VolumeServer_CopyFileServer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.noShards || s.purged {
		return nil
	}
	if req.Ext == ".ecx" {
		index := s.index
		if index == nil {
			index = ecxOf(4, 100)
		}
		for chunk := range slices.Chunk(index[:min(uint64(len(index)), req.StopOffset)], 7) {
			if err := stream.Send(&volume_server_pb.CopyFileResponse{FileContent: chunk}); err != nil {
				return err
			}
		}
		return nil
	}
	if s.failJournal {
		return status.Error(codes.Unavailable, "no journal")
	}
	content := make([]byte, len(s.journal)*types.NeedleIdSize)
	for i, id := range s.journal {
		types.NeedleIdToBytes(content[i*types.NeedleIdSize:], id)
	}
	return stream.Send(&volume_server_pb.CopyFileResponse{FileContent: content})
}

func (s *decodingVolumeServer) VolumeEcShardsToVolume(context.Context, *volume_server_pb.VolumeEcShardsToVolumeRequest) (*volume_server_pb.VolumeEcShardsToVolumeResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.journal = append(s.journal, 2)
	return &volume_server_pb.VolumeEcShardsToVolumeResponse{}, nil
}

func (s *decodingVolumeServer) VolumeMount(context.Context, *volume_server_pb.VolumeMountRequest) (*volume_server_pb.VolumeMountResponse, error) {
	return &volume_server_pb.VolumeMountResponse{}, nil
}

func (s *decodingVolumeServer) VolumeStatus(context.Context, *volume_server_pb.VolumeStatusRequest) (*volume_server_pb.VolumeStatusResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return &volume_server_pb.VolumeStatusResponse{IsReadOnly: s.readonly}, nil
}

func (s *decodingVolumeServer) VolumeMarkReadonly(_ context.Context, req *volume_server_pb.VolumeMarkReadonlyRequest) (*volume_server_pb.VolumeMarkReadonlyResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.readonly = req.CanDelete && !req.Persist
	return &volume_server_pb.VolumeMarkReadonlyResponse{}, nil
}

func (s *decodingVolumeServer) VolumeMarkWritable(context.Context, *volume_server_pb.VolumeMarkWritableRequest) (*volume_server_pb.VolumeMarkWritableResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.purged { // it rewrites the .vif of the shards
		s.readonly = false
	}
	return &volume_server_pb.VolumeMarkWritableResponse{}, nil
}

func (s *decodingVolumeServer) ReadVolumeFileStatus(context.Context, *volume_server_pb.ReadVolumeFileStatusRequest) (*volume_server_pb.ReadVolumeFileStatusResponse, error) {
	return &volume_server_pb.ReadVolumeFileStatusResponse{DatFileSize: 1024, IdxFileSize: 16}, nil
}

func (s *decodingVolumeServer) VolumeEcShardsUnmount(context.Context, *volume_server_pb.VolumeEcShardsUnmountRequest) (*volume_server_pb.VolumeEcShardsUnmountResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.mounted {
		s.exposed = s.exposed || !s.readonly
		s.journal = append(s.journal, 3)
		s.mounted = false
	}
	if s.failUnmounts > 0 {
		s.failUnmounts--
		return nil, status.Error(codes.Unavailable, "a passing error")
	}
	return &volume_server_pb.VolumeEcShardsUnmountResponse{}, nil
}

func (s *decodingVolumeServer) VolumeEcShardsMount(context.Context, *volume_server_pb.VolumeEcShardsMountRequest) (*volume_server_pb.VolumeEcShardsMountResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failMounts {
		return nil, status.Error(codes.Unavailable, "no mount")
	}
	s.mounted = true
	return &volume_server_pb.VolumeEcShardsMountResponse{}, nil
}

func (s *decodingVolumeServer) VolumeDelete(context.Context, *volume_server_pb.VolumeDeleteRequest) (*volume_server_pb.VolumeDeleteResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.volumeDeleted = true
	return &volume_server_pb.VolumeDeleteResponse{}, nil
}

func (s *decodingVolumeServer) BatchDelete(_ context.Context, req *volume_server_pb.BatchDeleteRequest) (*volume_server_pb.BatchDeleteResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.purged {
		return &volume_server_pb.BatchDeleteResponse{}, nil
	}
	for _, fileId := range req.FileIds {
		if !slices.Contains(s.unsynced, fileId) {
			s.unsynced = append(s.unsynced, fileId)
		}
	}
	if req.Fsync {
		s.syncs += len(req.FileIds)
		s.deleted = slices.Clone(s.unsynced)
	}
	return &volume_server_pb.BatchDeleteResponse{}, nil
}

func (s *decodingVolumeServer) VolumeEcShardsDelete(context.Context, *volume_server_pb.VolumeEcShardsDeleteRequest) (*volume_server_pb.VolumeEcShardsDeleteResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.purged = true
	return &volume_server_pb.VolumeEcShardsDeleteResponse{FullTeardownDone: true}, nil
}

// startDecodingVolumeServer serves the whole volume 5 from one server.
func startDecodingVolumeServer(t *testing.T, server volume_server_pb.VolumeServerServer) (*Env, *master_pb.TopologyInfo) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcServer := grpc.NewServer()
	volume_server_pb.RegisterVolumeServerServer(grpcServer, server)
	go grpcServer.Serve(lis)
	t.Cleanup(grpcServer.Stop)
	return &Env{GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials())},
		&master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{Id: "dc1", RackInfos: []*master_pb.RackInfo{{Id: "r1", DataNodeInfos: []*master_pb.DataNodeInfo{{
			Id:       "127.0.0.1:8080",
			GrpcPort: uint32(lis.Addr().(*net.TCPAddr).Port),
			DiskInfos: map[string]*master_pb.DiskInfo{"": {
				EcShardInfos: []*master_pb.VolumeEcShardInformationMessage{{Id: 5, EcIndexBits: 1<<14 - 1}},
			}},
		}}}}}}}
}

// The journals go with the shards, so a file deleted after they were collected
// would be back in the decoded volume.
func TestEcDecodeKeepsTheDeletesTakenWhileItRuns(t *testing.T) {
	server := &decodingVolumeServer{journal: []types.NeedleId{1}, mounted: true}
	env, topology := startDecodingVolumeServer(t, server)
	if err := DoEcDecode(env, topology, "", 5, types.HardDriveType, false, nil); err != nil {
		t.Fatal(err)
	}
	slices.Sort(server.deleted)
	var want []string
	for id := uint64(1); id <= 3; id++ {
		want = append(want, needle.NewFileId(5, id, 0).String())
	}
	if !slices.Equal(server.deleted, want) {
		t.Errorf("deleted in the decoded volume before the shards went: %v, want %v", server.deleted, want)
	}
	if !server.purged {
		t.Error("the ec shards were not deleted")
	}
	if server.syncs != 1 {
		t.Errorf("%d synced deletes, want 1 for all", server.syncs)
	}
	if server.exposed || server.readonly {
		t.Errorf("took writes that a failure would have lost: %v, read-only afterwards: %v, want neither", server.exposed, server.readonly)
	}
}

// A journal that could not be read for certain must not be deleted by the next
// step, and the shards have to be mounted for the decode to be repeated.
func TestEcDecodeKeepsTheShardsWhenOneIsNotUnmounted(t *testing.T) {
	server := &decodingVolumeServer{mounted: true, failUnmounts: 1}
	env, topology := startDecodingVolumeServer(t, server)
	if err := DoEcDecode(env, topology, "", 5, types.HardDriveType, false, nil); err == nil {
		t.Error("the decode succeeded")
	}
	if server.purged || !server.mounted || !server.volumeDeleted {
		t.Errorf("shards deleted %v, mounted %v, decoded volume deleted %v; want false, true, true", server.purged, server.mounted, server.volumeDeleted)
	}
	if err := DoEcDecode(env, topology, "", 5, types.HardDriveType, false, nil); err != nil {
		t.Errorf("repeated: %v", err)
	}
	if !server.purged || len(server.deleted) == 0 {
		t.Errorf("repeated: shards deleted %v, deletes carried over %v", server.purged, server.deleted)
	}
}

// A decode killed while it deleted the shards left its volume read-only.
func TestEcDecodeRepeatedMakesTheVolumeWritable(t *testing.T) {
	server := &decodingVolumeServer{readonly: true}
	env, topology := startDecodingVolumeServer(t, server)
	disk := topology.DataCenterInfos[0].RackInfos[0].DataNodeInfos[0].DiskInfos[""]
	disk.EcShardInfos[0].EcIndexBits = 1<<14 - 2
	disk.VolumeInfos = []*master_pb.VolumeInformationMessage{{Id: 5}}
	if err := DoEcDecode(env, topology, "", 5, types.HardDriveType, false, nil); err != nil {
		t.Fatal(err)
	}
	if !server.purged || server.readonly {
		t.Errorf("shards deleted %v, read-only %v, want true and false", server.purged, server.readonly)
	}
}

// One server that cannot mount its shards again does not keep the others from it.
func TestEcDecodeMountsTheShardsOfTheOtherServersAgain(t *testing.T) {
	servers := []*decodingVolumeServer{{mounted: true, failJournal: true}, {mounted: true, failMounts: true}, {mounted: true}}
	holders := make(map[pb.ServerAddress]*erasure_coding.ShardsInfo)
	var env *Env
	var target pb.ServerAddress
	for _, server := range servers {
		var topology *master_pb.TopologyInfo
		env, topology = startDecodingVolumeServer(t, server)
		shards, _ := collectEcNodeShardsInfo(topology, 5)
		maps.Copy(holders, shards)
		for target = range shards {
		}
	}
	for range 10 { // the servers are in a map
		servers[0].mounted, servers[2].mounted = true, true
		if err := finishDeletesOfDecodedVolume(env.GrpcDialOption, target, holders, "", 5); err == nil {
			t.Fatal("no error")
		}
		if !servers[0].mounted || !servers[2].mounted || servers[1].mounted {
			t.Fatalf("mounted again: %v, %v, want both", servers[0].mounted, servers[2].mounted)
		}
	}
}

// ecxOf returns an index of the needles from 1 on with these sizes.
func ecxOf(offsetSize int, sizes ...types.Size) (index []byte) {
	for i, size := range sizes {
		row := make([]byte, types.NeedleIdSize+offsetSize+types.SizeSize)
		types.NeedleIdToBytes(row, types.NeedleId(i+1))
		row[types.NeedleIdSize+3] = byte(i + 1)
		types.SizeToBytes(row[types.NeedleIdSize+offsetSize:], size)
		index = append(index, row...)
	}
	return index
}

// An ec.rebuild moves the deletes of a server from its .ecj into its .ecx.
func TestEcDecodeKeepsTheDeletesInTheIndexOfAnyServer(t *testing.T) {
	for _, offsetSize := range []int{4, 5} {
		sizes := slices.Repeat([]types.Size{100}, 16*17)
		sizes[4], sizes[6], sizes[7] = types.TombstoneFileSize, types.TombstoneFileSize, 0
		server := &decodingVolumeServer{index: ecxOf(offsetSize, sizes...), mounted: true}
		env, topology := startDecodingVolumeServer(t, server)
		if err := DoEcDecode(env, topology, "", 5, types.HardDriveType, false, nil); err != nil {
			t.Fatal(err)
		}
		slices.Sort(server.deleted)
		var want []string
		for _, id := range []uint64{2, 3, 5, 7} { // 2 and 3 while the decode ran
			want = append(want, needle.NewFileId(5, id, 0).String())
		}
		if !slices.Equal(server.deleted, want) {
			t.Errorf("offsets of %d bytes: deleted in the decoded volume: %v, want %v", offsetSize, server.deleted, want)
		}
	}
}

func TestEcDecodeDeletesNothingByAnIndexItCannotRead(t *testing.T) {
	index := ecxOf(4, 100, types.TombstoneFileSize, 100)
	for name, content := range map[string][]byte{
		"cut off":    index[:len(index)-3],
		"not sorted": append(ecxOf(4, 100, 100), index...),
	} {
		server := &decodingVolumeServer{index: content, mounted: true}
		env, topology := startDecodingVolumeServer(t, server)
		if err := DoEcDecode(env, topology, "", 5, types.HardDriveType, false, nil); err == nil {
			t.Errorf("%s: no error", name)
		}
		if len(server.unsynced) > 0 || server.purged || !server.mounted {
			t.Errorf("%s: deleted %v, shards deleted %v, mounted %v; want none, false, true", name, server.unsynced, server.purged, server.mounted)
		}
	}
}
