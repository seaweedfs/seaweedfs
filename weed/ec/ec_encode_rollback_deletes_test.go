package ec

import (
	"bytes"
	"cmp"
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// encodingVolumeServer has the original, readonly, beside its mounted shards.
type encodingVolumeServer struct {
	decodingVolumeServer
	writable     bool
	takesDeletes bool
	unknownRun   bool
	maintenance  bool
	marked       bool // after which the .vif has no encode run
	version      needle.Version
	appended     map[string]uint64 // when a file was uploaded, if after the encode
}

const testEncodeRun = 1000

func (s *encodingVolumeServer) VolumeEcShardsInfo(context.Context, *volume_server_pb.VolumeEcShardsInfoRequest) (*volume_server_pb.VolumeEcShardsInfoResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.mounted || s.unknownRun {
		return nil, status.Error(codes.Unknown, "not found")
	}
	return &volume_server_pb.VolumeEcShardsInfoResponse{
		EcShardInfos:  []*volume_server_pb.EcShardInfo{{VolumeId: 5}},
		EcShardConfig: &volume_server_pb.EcShardConfig{EncodeTsNs: testEncodeRun},
	}, nil
}

func (s *encodingVolumeServer) ReadVolumeFileStatus(context.Context, *volume_server_pb.ReadVolumeFileStatusRequest) (*volume_server_pb.ReadVolumeFileStatusResponse, error) {
	return &volume_server_pb.ReadVolumeFileStatusResponse{Version: uint32(cmp.Or(s.version, needle.Version3))}, nil
}

func (s *encodingVolumeServer) VolumeMarkWritable(context.Context, *volume_server_pb.VolumeMarkWritableRequest) (*volume_server_pb.VolumeMarkWritableResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writable, s.takesDeletes = true, true
	return &volume_server_pb.VolumeMarkWritableResponse{}, nil
}

// VolumeMarkReadonly relaxes the mark of the encode only when it is persisted.
func (s *encodingVolumeServer) VolumeMarkReadonly(_ context.Context, req *volume_server_pb.VolumeMarkReadonlyRequest) (*volume_server_pb.VolumeMarkReadonlyResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.marked = true
	if req.Persist || !req.CanDelete {
		s.writable, s.takesDeletes = false, req.CanDelete
	}
	return &volume_server_pb.VolumeMarkReadonlyResponse{}, nil
}

// BatchDelete reaches the original only when its shards are unmounted. A delete that
// is repeated while it takes writes could hit a file that was uploaded again.
func (s *encodingVolumeServer) BatchDelete(_ context.Context, req *volume_server_pb.BatchDeleteRequest) (*volume_server_pb.BatchDeleteResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.maintenance {
		return nil, status.Error(codes.Unknown, "in maintenance mode")
	}
	if len(req.FileIds) == 0 {
		return &volume_server_pb.BatchDeleteResponse{}, nil
	}
	if !s.takesDeletes || s.writable {
		return &volume_server_pb.BatchDeleteResponse{Results: []*volume_server_pb.DeleteResult{{FileId: req.FileIds[0], Error: "not a deletes-only volume"}}}, nil
	}
	if !s.mounted {
		for _, fileId := range req.FileIds {
			if s.version != 0 && s.version < needle.Version3 && req.AppendedByNs != 0 {
				continue // as isAppendedAfter does
			}
			if req.AppendedByNs == 0 || s.appended[fileId] <= req.AppendedByNs {
				s.unsynced = append(s.unsynced, fileId)
			}
		}
		if req.Fsync {
			s.deleted, s.unsynced = append(s.deleted, s.unsynced...), nil
		}
	}
	return &volume_server_pb.BatchDeleteResponse{}, nil
}

// While an encode runs, the shards take the deletes. They go when it fails, and
// the files would be back in the original.
func TestFailedEcEncodeKeepsTheDeletesTakenByItsShards(t *testing.T) {
	server := &encodingVolumeServer{decodingVolumeServer: decodingVolumeServer{journal: []types.NeedleId{2}, mounted: true}}
	env, topology := startDecodingVolumeServer(t, server)
	node := topology.DataCenterInfos[0].RackInfos[0].DataNodeInfos[0]
	node.DiskInfos[""].VolumeInfos = []*master_pb.VolumeInformationMessage{{Id: 5}}
	locations := []wdclient.Location{{Url: node.Id, GrpcPort: int(node.GrpcPort)}}
	env.FetchTopology = func(time.Duration) (*master_pb.TopologyInfo, uint64, error) { return topology, 1024, nil }
	env.GetVolumeLocations = func(uint32) ([]wdclient.Location, bool) { return locations, true }

	var out bytes.Buffer
	rollbackFailedEcEncode(env, &out, []needle.VolumeId{5}, map[needle.VolumeId]string{5: ""}, map[needle.VolumeId][]wdclient.Location{5: locations}, nil, 1)

	slices.Sort(server.deleted)
	server.deleted = slices.Compact(server.deleted) // one is deleted again, to sync the volume
	want := []string{needle.NewFileId(5, 2, 0).String(), needle.NewFileId(5, 3, 0).String()}
	if !slices.Equal(server.deleted, want) {
		t.Errorf("deleted in the original on %s: %v, want %v", pb.NewServerAddressFromDataNode(node), server.deleted, want)
	}
	if strings.Contains(out.String(), "may be back") {
		t.Errorf("all journals were read, but: %s", out.String())
	}

	// The server of shard 0 is down, and the master does not list it.
	node.DiskInfos[""].EcShardInfos[0].EcIndexBits = 1<<14 - 2
	out.Reset()
	rollbackFailedEcEncode(env, &out, []needle.VolumeId{5}, map[needle.VolumeId]string{5: ""}, map[needle.VolumeId][]wdclient.Location{5: locations}, nil, 1)
	if !strings.Contains(out.String(), "no server has ec shard 0 of volume 5") {
		t.Errorf("nothing said of the journal that is away: %s", out.String())
	}
}

// A shard that was just moved is mounted, but the master may not list its new
// server yet. The cleanup takes the journal there as well.
func TestFailedEcEncodeKeepsTheDeletesOfAnUnlistedShardServer(t *testing.T) {
	server := &encodingVolumeServer{decodingVolumeServer: decodingVolumeServer{journal: []types.NeedleId{2}, mounted: true}}
	env, topology := startDecodingVolumeServer(t, server)
	node := topology.DataCenterInfos[0].RackInfos[0].DataNodeInfos[0]
	node.DiskInfos[""] = &master_pb.DiskInfo{VolumeInfos: []*master_pb.VolumeInformationMessage{{Id: 5}}}
	locations := []wdclient.Location{{Url: node.Id, GrpcPort: int(node.GrpcPort)}}
	env.FetchTopology = func(time.Duration) (*master_pb.TopologyInfo, uint64, error) { return topology, 1024, nil }
	env.GetVolumeLocations = func(uint32) ([]wdclient.Location, bool) { return locations, true }

	var out bytes.Buffer
	rollbackFailedEcEncode(env, &out, []needle.VolumeId{5}, map[needle.VolumeId]string{5: ""}, map[needle.VolumeId][]wdclient.Location{5: locations}, nil, 1)

	slices.Sort(server.deleted)
	want := []string{needle.NewFileId(5, 2, 0).String(), needle.NewFileId(5, 3, 0).String()}
	if got := slices.Compact(server.deleted); !slices.Equal(got, want) {
		t.Errorf("deleted in the original: %v, want %v", got, want)
	}
}

// A server that was down during an earlier rollback still has the shards and the
// journal of that encode. Since then a file can be uploaded again.
func TestFailedEcEncodeKeepsAFileUploadedAgainAfterAnOlderEncode(t *testing.T) {
	again, gone := needle.NewFileId(5, 2, 0).String(), needle.NewFileId(5, 3, 0).String()
	for _, unknownRun := range []bool{false, true} {
		server := &encodingVolumeServer{
			decodingVolumeServer: decodingVolumeServer{journal: []types.NeedleId{2}, mounted: true},
			unknownRun:           unknownRun,
			appended:             map[string]uint64{again: testEncodeRun + 1, gone: testEncodeRun - 1},
		}
		env, topology := startDecodingVolumeServer(t, server)
		node := topology.DataCenterInfos[0].RackInfos[0].DataNodeInfos[0]
		node.DiskInfos[""].VolumeInfos = []*master_pb.VolumeInformationMessage{{Id: 5}}
		locations := []wdclient.Location{{Url: node.Id, GrpcPort: int(node.GrpcPort)}}
		env.FetchTopology = func(time.Duration) (*master_pb.TopologyInfo, uint64, error) { return topology, 1024, nil }
		env.GetVolumeLocations = func(uint32) ([]wdclient.Location, bool) { return locations, true }

		var out bytes.Buffer
		rollbackFailedEcEncode(env, &out, []needle.VolumeId{5}, map[needle.VolumeId]string{5: ""}, map[needle.VolumeId][]wdclient.Location{5: locations}, nil, 1)

		if slices.Contains(server.deleted, again) {
			t.Errorf("unknown run %v: the file that was uploaded again is deleted", unknownRun)
		}
		if slices.Contains(server.deleted, gone) == unknownRun {
			t.Errorf("unknown run %v: deleted in the original: %v", unknownRun, server.deleted)
		}
		if strings.Contains(out.String(), "may be back") != unknownRun {
			t.Errorf("unknown run %v: %s", unknownRun, out.String())
		}
	}
}

// A volume before version 3 does not record when a file was uploaded, so its
// server keeps them all.
func TestFailedEcEncodeReportsTheDeletesAnOldVolumeKeeps(t *testing.T) {
	for _, version := range []needle.Version{needle.Version1, needle.Version2, needle.Version3} {
		server := &encodingVolumeServer{
			decodingVolumeServer: decodingVolumeServer{journal: []types.NeedleId{2}, mounted: true},
			version:              version,
		}
		env, topology := startDecodingVolumeServer(t, server)
		node := topology.DataCenterInfos[0].RackInfos[0].DataNodeInfos[0]
		node.DiskInfos[""].VolumeInfos = []*master_pb.VolumeInformationMessage{{Id: 5}}
		locations := []wdclient.Location{{Url: node.Id, GrpcPort: int(node.GrpcPort)}}
		env.FetchTopology = func(time.Duration) (*master_pb.TopologyInfo, uint64, error) { return topology, 1024, nil }
		env.GetVolumeLocations = func(uint32) ([]wdclient.Location, bool) { return locations, true }

		var out bytes.Buffer
		rollbackFailedEcEncode(env, &out, []needle.VolumeId{5}, map[needle.VolumeId]string{5: ""}, map[needle.VolumeId][]wdclient.Location{5: locations}, nil, 1)

		old := version < needle.Version3
		if strings.Contains(out.String(), "up to 2 files deleted during the encode may be back there") != old {
			t.Errorf("version %d: %s", version, out.String())
		}
		if (len(server.deleted) == 0) != old || !server.writable {
			t.Errorf("version %d: deleted in the original: %v, writable %v", version, server.deleted, server.writable)
		}
	}
}

// The original can be on the server that is down. The shards on the other servers
// have the only record of the deletes, so they stay until the original is back.
func TestFailedEcEncodeKeepsTheDeletesItCannotRepeat(t *testing.T) {
	server := &encodingVolumeServer{decodingVolumeServer: decodingVolumeServer{journal: []types.NeedleId{2}, mounted: true}}
	env, topology := startDecodingVolumeServer(t, server)
	env.FetchTopology = func(time.Duration) (*master_pb.TopologyInfo, uint64, error) { return topology, 1024, nil }
	env.GetVolumeLocations = func(uint32) ([]wdclient.Location, bool) { return nil, false }
	down := []wdclient.Location{{Url: "127.0.0.1:1", GrpcPort: 1}}

	var out bytes.Buffer
	rollbackFailedEcEncode(env, &out, []needle.VolumeId{5}, map[needle.VolumeId]string{5: ""}, map[needle.VolumeId][]wdclient.Location{5: down}, nil, 1)
	if !strings.Contains(out.String(), "up to 2 files deleted during the encode may be back there") || !strings.Contains(out.String(), "volume 5 stays read-only") {
		t.Errorf("nothing said of the deletes that were not repeated: %s", out.String())
	}
	if server.purged || !server.mounted {
		t.Fatalf("the shards with the deletes: removed %v, mounted %v", server.purged, server.mounted)
	}

	// The next ec.encode repeats the deletes before it removes the shards. This
	// one fails later, as the server does not tell the size of the volume.
	node := topology.DataCenterInfos[0].RackInfos[0].DataNodeInfos[0]
	node.DiskInfos[""].VolumeInfos = []*master_pb.VolumeInformationMessage{{Id: 5}}
	locations := []wdclient.Location{{Url: node.Id, GrpcPort: int(node.GrpcPort)}}
	env.GetVolumeLocations = func(uint32) ([]wdclient.Location, bool) { return locations, true }
	env.IsLocked = func() bool { return true }
	if _, err := doEcEncode(env, &out, map[needle.VolumeId]string{5: ""}, []needle.VolumeId{5}, 1, topology, &originalSizes{}); err == nil || !strings.Contains(err.Error(), "read the size of volume 5") {
		t.Fatalf("the next encode: %v", err)
	}
	slices.Sort(server.deleted)
	want := []string{needle.NewFileId(5, 2, 0).String(), needle.NewFileId(5, 3, 0).String()}
	if got := slices.Compact(server.deleted); !slices.Equal(got, want) || !server.purged {
		t.Errorf("deleted in the original: %v, want %v; shards removed %v", got, want, server.purged)
	}
}

// The server of the original can also be there and not take the deletes.
func TestFailedEcEncodeKeepsTheDeletesThatTheOriginalRefuses(t *testing.T) {
	for _, maintenance := range []bool{false, true} {
		server := &encodingVolumeServer{
			decodingVolumeServer: decodingVolumeServer{journal: []types.NeedleId{2}, mounted: true},
			maintenance:          maintenance,
		}
		if !maintenance {
			server.failUnmounts = 1 // the shards would take the deletes
		}
		env, topology := startDecodingVolumeServer(t, server)
		node := topology.DataCenterInfos[0].RackInfos[0].DataNodeInfos[0]
		node.DiskInfos[""].VolumeInfos = []*master_pb.VolumeInformationMessage{{Id: 5}}
		locations := map[needle.VolumeId][]wdclient.Location{5: {{Url: node.Id, GrpcPort: int(node.GrpcPort)}}}
		env.FetchTopology = func(time.Duration) (*master_pb.TopologyInfo, uint64, error) { return topology, 1024, nil }
		env.GetVolumeLocations = func(uint32) ([]wdclient.Location, bool) { return locations[5], true }
		collections := map[needle.VolumeId]string{5: ""}

		var out bytes.Buffer
		rollbackFailedEcEncode(env, &out, []needle.VolumeId{5}, collections, locations, nil, 1)
		if server.purged || !server.mounted || server.writable || server.marked {
			t.Errorf("maintenance %v: shards removed %v, mounted %v, original writable %v, marked %v: %s",
				maintenance, server.purged, server.mounted, server.writable, server.marked, out.String())
		}

		server.failUnmounts = 1
		if err := repeatLeftoverEcDeletes(env, &out, topology, []needle.VolumeId{5}, collections, locations, 1); err == nil || !server.mounted {
			t.Errorf("maintenance %v: the next encode went on, err %v, mounted %v", maintenance, err, server.mounted)
		}

		server.maintenance, server.failUnmounts = false, 0
		rollbackFailedEcEncode(env, &out, []needle.VolumeId{5}, collections, locations, nil, 1)
		slices.Sort(server.deleted)
		if got := slices.Compact(server.deleted); len(got) != 2 || !server.purged || !server.writable {
			t.Errorf("maintenance %v: deleted in the original: %v, want 2 files; shards removed %v, writable %v", maintenance, got, server.purged, server.writable)
		}
	}
}

// The master lists another copy, and not the one whose server is down.
func TestFailedEcEncodeReportsAReplicaTheMasterDoesNotList(t *testing.T) {
	server := &encodingVolumeServer{decodingVolumeServer: decodingVolumeServer{journal: []types.NeedleId{2}, mounted: true}}
	env, topology := startDecodingVolumeServer(t, server)
	node := topology.DataCenterInfos[0].RackInfos[0].DataNodeInfos[0]
	node.DiskInfos[""].VolumeInfos = []*master_pb.VolumeInformationMessage{{Id: 5}}
	up := wdclient.Location{Url: node.Id, GrpcPort: int(node.GrpcPort)}
	down := wdclient.Location{Url: "127.0.0.1:1", GrpcPort: 1}
	env.FetchTopology = func(time.Duration) (*master_pb.TopologyInfo, uint64, error) { return topology, 1024, nil }
	env.GetVolumeLocations = func(uint32) ([]wdclient.Location, bool) { return []wdclient.Location{up}, true }

	var out bytes.Buffer
	rollbackFailedEcEncode(env, &out, []needle.VolumeId{5}, map[needle.VolumeId]string{5: ""}, map[needle.VolumeId][]wdclient.Location{5: {up, down}}, nil, 1)
	if !strings.Contains(out.String(), "no longer listed on 127.0.0.1:1") || !strings.Contains(out.String(), "up to 2 files") {
		t.Errorf("nothing said of the replica that is away: %s", out.String())
	}
	if !strings.Contains(out.String(), "volume.check.disk -volumeId=5 ") || !server.purged {
		t.Errorf("one copy took the deletes, shards removed %v: %s", server.purged, out.String())
	}
	if strings.Contains(out.String(), "no longer listed on "+up.Url) || !server.writable {
		t.Errorf("writable %v in the replica that is listed: %s", server.writable, out.String())
	}
}

// One copy takes the deletes of an earlier encode and the other does not. The mark
// of the first can take the encode run from its shards, and the rollback then finds
// no deletes to repeat.
func TestNextEcEncodeReportsTheCopyThatMissesDeletes(t *testing.T) {
	for _, runLost := range []bool{false, true} {
		server := &encodingVolumeServer{decodingVolumeServer: decodingVolumeServer{journal: []types.NeedleId{2}, mounted: true}}
		env, topology := startDecodingVolumeServer(t, server)
		node := topology.DataCenterInfos[0].RackInfos[0].DataNodeInfos[0]
		node.DiskInfos[""].VolumeInfos = []*master_pb.VolumeInformationMessage{{Id: 5}}
		locations := map[needle.VolumeId][]wdclient.Location{5: {{Url: node.Id, GrpcPort: int(node.GrpcPort)}, {Url: "127.0.0.1:1", GrpcPort: 1}}}
		env.FetchTopology = func(time.Duration) (*master_pb.TopologyInfo, uint64, error) { return topology, 1024, nil }
		env.GetVolumeLocations = func(uint32) ([]wdclient.Location, bool) { return locations[5], true }
		collections := map[needle.VolumeId]string{5: ""}

		var out bytes.Buffer
		if err := repeatLeftoverEcDeletes(env, &out, topology, []needle.VolumeId{5}, collections, locations, 1); err == nil || !strings.Contains(err.Error(), "volume 5 on 127.0.0.1:1") {
			t.Fatalf("run lost %v: the next encode: %v", runLost, err)
		}
		if !strings.Contains(out.String(), "volume.check.disk -volumeId=5 ") || server.purged || !server.mounted {
			t.Errorf("run lost %v: shards removed %v, mounted %v: %s", runLost, server.purged, server.mounted, out.String())
		}

		server.unknownRun = runLost
		rollbackFailedEcEncode(env, &out, []needle.VolumeId{5}, collections, locations, nil, 1)
		slices.Sort(server.deleted)
		if got := slices.Compact(server.deleted); len(got) != 2 || !server.purged || !server.writable {
			t.Errorf("run lost %v: deleted in the copy that is up: %v, want 2 files; shards removed %v, writable %v", runLost, got, server.purged, server.writable)
		}
	}
}

// The shards take deletes also when the original took none before the encode.
func TestFailedEcEncodeRepeatsDeletesInAVolumeThatTookNone(t *testing.T) {
	server := &encodingVolumeServer{decodingVolumeServer: decodingVolumeServer{journal: []types.NeedleId{2}, mounted: true}}
	env, topology := startDecodingVolumeServer(t, server)
	node := topology.DataCenterInfos[0].RackInfos[0].DataNodeInfos[0]
	node.DiskInfos[""].VolumeInfos = []*master_pb.VolumeInformationMessage{{Id: 5}}
	locations := []wdclient.Location{{Url: node.Id, GrpcPort: int(node.GrpcPort)}}
	env.FetchTopology = func(time.Duration) (*master_pb.TopologyInfo, uint64, error) { return topology, 1024, nil }
	env.GetVolumeLocations = func(uint32) ([]wdclient.Location, bool) { return locations, true }

	var out bytes.Buffer
	marks := savedMarks{"5-" + node.Id: false}
	rollbackFailedEcEncode(env, &out, []needle.VolumeId{5}, map[needle.VolumeId]string{5: ""}, map[needle.VolumeId][]wdclient.Location{5: locations}, marks, 1)
	slices.Sort(server.deleted)
	if got := slices.Compact(server.deleted); len(got) != 2 {
		t.Errorf("deleted in the original: %v, want 2 files: %s", got, out.String())
	}
	if server.writable || server.takesDeletes {
		t.Error("the read-only mark that the volume had before was not put back")
	}
}

// slowJournalServer sends its journal in pieces, and then stalls or ends.
type slowJournalServer struct {
	encodingVolumeServer
	pieces int
	stalls bool
}

func (s *slowJournalServer) CopyFile(_ *volume_server_pb.CopyFileRequest, stream volume_server_pb.VolumeServer_CopyFileServer) error {
	for i := range s.pieces {
		time.Sleep(ecCopyIdleTimeout / 4)
		content := make([]byte, types.NeedleIdSize)
		types.NeedleIdToBytes(content, types.NeedleId(i+1))
		if err := stream.Send(&volume_server_pb.CopyFileResponse{FileContent: content}); err != nil {
			return err
		}
	}
	if s.stalls {
		<-stream.Context().Done()
	}
	return nil
}

func TestFailedEcEncodeDoesNotWaitForAStalledJournal(t *testing.T) {
	defer func(d time.Duration) { ecCopyIdleTimeout = d }(ecCopyIdleTimeout)
	ecCopyIdleTimeout = time.Second

	for _, stalls := range []bool{false, true} {
		server := &slowJournalServer{pieces: 6, stalls: stalls}
		server.mounted = true
		env, topology := startDecodingVolumeServer(t, server)
		node := topology.DataCenterInfos[0].RackInfos[0].DataNodeInfos[0]
		node.DiskInfos[""].VolumeInfos = []*master_pb.VolumeInformationMessage{{Id: 5}}
		locations := []wdclient.Location{{Url: node.Id, GrpcPort: int(node.GrpcPort)}}
		env.FetchTopology = func(time.Duration) (*master_pb.TopologyInfo, uint64, error) { return topology, 1024, nil }
		env.GetVolumeLocations = func(uint32) ([]wdclient.Location, bool) { return locations, true }

		var out bytes.Buffer
		done := make(chan struct{})
		go func() {
			defer close(done)
			rollbackFailedEcEncode(env, &out, []needle.VolumeId{5}, map[needle.VolumeId]string{5: ""}, map[needle.VolumeId][]wdclient.Location{5: locations}, nil, 1)
		}()
		select {
		case <-done:
		case <-time.After(20 * time.Second):
			t.Fatal("the rollback still waits for the journal")
		}
		if reported := strings.Contains(out.String(), "may be back"); reported != stalls {
			t.Errorf("stalls %v: %s", stalls, out.String())
		}
		if !server.writable {
			t.Errorf("stalls %v: the original takes no writes", stalls)
		}
		slices.Sort(server.deleted)
		if got := slices.Compact(server.deleted); len(got) != server.pieces {
			t.Errorf("stalls %v: deleted in the original: %v, want the %d files read", stalls, got, server.pieces)
		}
	}
}
