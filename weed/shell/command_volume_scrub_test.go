package shell

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestVolumeServerAddressesUseRegisteredGrpcPort(t *testing.T) {
	dataNodes := []*master_pb.DataNodeInfo{
		{Id: "10.0.0.1:8080", Address: "10.0.0.1:8080", GrpcPort: 18080},
		{Id: "10.0.0.2:7000", Address: "10.0.0.2:7000", GrpcPort: 7500},
		{Id: "10.0.0.3:8081"},
	}
	tests := []struct {
		nodes    string
		wantGrpc []string
	}{
		{"", []string{"10.0.0.1:18080", "10.0.0.2:7500", "10.0.0.3:18081"}},
		{"10.0.0.2:7000", []string{"10.0.0.2:7500"}},
		{" 10.0.0.2:7000 ,,10.0.0.1:8080", []string{"10.0.0.2:7500", "10.0.0.1:18080"}},
		{"10.0.0.9:7000.7600", []string{"10.0.0.9:7600"}},
		{"10.0.0.2:7000.7600", []string{"10.0.0.2:7600"}},
	}
	for _, tt := range tests {
		var gotGrpc []string
		for _, addr := range volumeServerAddresses(dataNodes, tt.nodes) {
			gotGrpc = append(gotGrpc, addr.ToGrpcAddress())
		}
		if !reflect.DeepEqual(gotGrpc, tt.wantGrpc) {
			t.Errorf("volumeServerAddresses(%q) dials %v, want %v", tt.nodes, gotGrpc, tt.wantGrpc)
		}
	}
}

func TestEveryNodeNamesGrpcPort(t *testing.T) {
	tests := []struct {
		nodes string
		want  bool
	}{
		{"10.0.0.9:7000.7600", true},
		{" 10.0.0.9:7000.7600 ,,[::1]:8080.18080", true},
		{"10.0.0.9:7000.7600,10.0.0.2:7000", false},
		{"10.0.0.2:7000", false},
		{"volume.example.com", false},
		{"volume.example.com:8080", false},
	}
	for _, tt := range tests {
		if got := everyNodeNamesGrpcPort(tt.nodes); got != tt.want {
			t.Errorf("everyNodeNamesGrpcPort(%q) = %v, want %v", tt.nodes, got, tt.want)
		}
	}
}

type scrubTestMaster struct {
	fakeDiscoveryServer
	nodes []*master_pb.DataNodeInfo
}

func (m *scrubTestMaster) VolumeList(context.Context, *master_pb.VolumeListRequest) (*master_pb.VolumeListResponse, error) {
	return &master_pb.VolumeListResponse{TopologyInfo: &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		RackInfos: []*master_pb.RackInfo{{DataNodeInfos: m.nodes}},
	}}}}, nil
}

// scrubTestVolumeServer fails a scrub naming a volume it lacks, as a volume
// server does.
type scrubTestVolumeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	vid uint32

	mu       sync.Mutex
	received [][]uint32
}

// takeReceived returns the ids of each request since the last call.
func (s *scrubTestVolumeServer) takeReceived() (received [][]uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	received, s.received = s.received, nil
	return
}

func (s *scrubTestVolumeServer) check(vids []uint32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.received = append(s.received, vids)
	if slices.ContainsFunc(vids, func(vid uint32) bool { return vid != s.vid }) {
		return fmt.Errorf("volume id not found in %v", vids)
	}
	return nil
}

func (s *scrubTestVolumeServer) ScrubVolume(_ context.Context, req *volume_server_pb.ScrubVolumeRequest) (*volume_server_pb.ScrubVolumeResponse, error) {
	return &volume_server_pb.ScrubVolumeResponse{TotalVolumes: 1}, s.check(req.VolumeIds)
}

func (s *scrubTestVolumeServer) ScrubEcVolume(_ context.Context, req *volume_server_pb.ScrubEcVolumeRequest) (*volume_server_pb.ScrubEcVolumeResponse, error) {
	return &volume_server_pb.ScrubEcVolumeResponse{TotalVolumes: 1}, s.check(req.VolumeIds)
}

func TestScrubAsksEachServerOnlyForTheVolumesItHolds(t *testing.T) {
	var nodes []*master_pb.DataNodeInfo
	var servers []*scrubTestVolumeServer
	for _, vid := range []uint32{1, 2} {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		grpcServer := grpc.NewServer()
		servers = append(servers, &scrubTestVolumeServer{vid: vid})
		volume_server_pb.RegisterVolumeServerServer(grpcServer, servers[len(servers)-1])
		go grpcServer.Serve(lis)
		t.Cleanup(grpcServer.Stop)
		pb.InvalidateGrpcConnection(lis.Addr().String())
		port := lis.Addr().(*net.TCPAddr).Port
		nodes = append(nodes, &master_pb.DataNodeInfo{
			Id:       fmt.Sprintf("127.0.0.1:%d", port),
			GrpcPort: uint32(port),
			DiskInfos: map[string]*master_pb.DiskInfo{"": {
				VolumeInfos:  []*master_pb.VolumeInformationMessage{{Id: vid}},
				EcShardInfos: []*master_pb.VolumeEcShardInformationMessage{{Id: vid}},
			}},
		})
	}
	master := startFakeDiscoveryMaster(t, &scrubTestMaster{nodes: nodes})
	commandEnv, cancel := discoveryEnv(master, 10*time.Second)
	defer cancel()
	commandEnv.noLock = true

	for _, c := range []command{&commandVolumeScrub{}, &commandEcVolumeScrub{}} {
		for _, tc := range []struct {
			volumeIds string
			want      string
			received  []string
		}{
			{"1", "1 volumes on 1 nodes", []string{"[[1]]", "[]"}},
			{"1,2", "2 volumes on 2 nodes", []string{"[[1]]", "[[2]]"}},
		} {
			var output bytes.Buffer
			if err := c.Do([]string{"-volumeId", tc.volumeIds}, commandEnv, &output); err != nil {
				t.Errorf("%s -volumeId %s: %v", c.Name(), tc.volumeIds, err)
			} else if !strings.Contains(output.String(), tc.want) {
				t.Errorf("%s -volumeId %s printed %q, want %q", c.Name(), tc.volumeIds, output.String(), tc.want)
			}
			for i, server := range servers {
				if got := fmt.Sprint(server.takeReceived()); got != tc.received[i] {
					t.Errorf("%s -volumeId %s: server of volume %d received %s, want %s", c.Name(), tc.volumeIds, server.vid, got, tc.received[i])
				}
			}
		}
		err := c.Do([]string{"-volumeId", "1,9"}, commandEnv, &bytes.Buffer{})
		if err == nil || !strings.Contains(err.Error(), "not found on master: [9]") {
			t.Errorf("%s -volumeId 1,9: %v, want volume 9 reported as not found", c.Name(), err)
		}
		if err := c.Do([]string{"-volumeId", " , "}, commandEnv, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "no volume ID") {
			t.Errorf("%s -volumeId ' , ': %v, want it refused", c.Name(), err)
		}
		for _, server := range servers {
			if got := server.takeReceived(); len(got) != 0 {
				t.Errorf("%s: a refused command scrubbed volume server %d: %v", c.Name(), server.vid, got)
			}
		}
	}
}

// repairTestVolumeServer serves one volume, as a volume server does.
type repairTestVolumeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	v        *storage.Volume
	scrubErr error
	earlier  bool // a version that does not name the damaged needles
}

func (s *repairTestVolumeServer) ScrubVolume(context.Context, *volume_server_pb.ScrubVolumeRequest) (*volume_server_pb.ScrubVolumeResponse, error) {
	if s.scrubErr != nil {
		return nil, s.scrubErr
	}
	res := &volume_server_pb.ScrubVolumeResponse{TotalVolumes: 1}
	_, errs := s.v.Scrub()
	for _, err := range errs {
		res.BrokenVolumeIds = []uint32{uint32(s.v.Id)}
		d, ok := err.(*storage.DamagedNeedle)
		if !ok || s.earlier {
			continue
		}
		reads, err := s.v.ReadsRecordOf(d)
		if err != nil {
			return nil, err
		}
		if reads {
			res.BrokenNeedles = append(res.BrokenNeedles, &volume_server_pb.BrokenNeedle{VolumeId: uint32(s.v.Id), NeedleId: uint64(d.Id), Size: int32(d.Size)})
		}
	}
	return res, nil
}

func (s *repairTestVolumeServer) CopyFile(req *volume_server_pb.CopyFileRequest, stream volume_server_pb.VolumeServer_CopyFileServer) error {
	content, err := os.ReadFile(s.v.FileName(req.Ext))
	if err != nil {
		return err
	}
	return stream.Send(&volume_server_pb.CopyFileResponse{FileContent: content})
}

func (s *repairTestVolumeServer) ReadNeedleBlob(_ context.Context, req *volume_server_pb.ReadNeedleBlobRequest) (*volume_server_pb.ReadNeedleBlobResponse, error) {
	blob, err := s.v.ReadNeedleBlob(req.Offset, types.Size(req.Size))
	return &volume_server_pb.ReadNeedleBlobResponse{NeedleBlob: blob}, err
}

func (s *repairTestVolumeServer) WriteNeedleBlob(_ context.Context, req *volume_server_pb.WriteNeedleBlobRequest) (*volume_server_pb.WriteNeedleBlobResponse, error) {
	if !req.Repair {
		return nil, errors.New("not a repair")
	}
	err := s.v.RepairNeedle(types.NeedleId(req.NeedleId), req.NeedleBlob, types.Size(req.Size))
	if errors.Is(err, storage.ErrNotRepaired) {
		err = status.Error(codes.FailedPrecondition, err.Error())
	}
	return &volume_server_pb.WriteNeedleBlobResponse{}, err
}

func TestVolumeScrubRepair(t *testing.T) {
	const vid = 5
	content := func(id uint64) string { return fmt.Sprintf("the content of needle %d", id) }
	otherVersion := map[uint64]string{4: "another version of it", 5: strings.ToUpper(content(5))}
	var replicas []*storage.Volume
	var servers []*repairTestVolumeServer
	var nodes []*master_pb.DataNodeInfo
	for i := range 3 {
		dir := t.TempDir()
		files := newTestRestoreVolume(t, filepath.Join(dir, strconv.Itoa(vid)))
		for id := uint64(1); id <= 6; id++ {
			data := content(id)
			if other, found := otherVersion[id]; found && i > 0 {
				data = other
			}
			files.write(id, 7, []byte(data), false)
		}
		files.close()
		v, err := storage.NewVolume(dir, dir, "", vid, storage.NeedleMapInMemory, nil, nil, 0, needle.GetCurrentVersion(), 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(v.Close)
		replicas = append(replicas, v)
		servers = append(servers, &repairTestVolumeServer{v: v})

		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		grpcServer := grpc.NewServer()
		volume_server_pb.RegisterVolumeServerServer(grpcServer, servers[i])
		go grpcServer.Serve(lis)
		t.Cleanup(grpcServer.Stop)
		pb.InvalidateGrpcConnection(lis.Addr().String())
		port := lis.Addr().(*net.TCPAddr).Port
		nodes = append(nodes, &master_pb.DataNodeInfo{Id: fmt.Sprintf("127.0.0.1:%d", port), GrpcPort: uint32(port), DiskInfos: map[string]*master_pb.DiskInfo{"": {
			VolumeInfos: []*master_pb.VolumeInformationMessage{{Id: vid, Version: uint32(needle.GetCurrentVersion())}},
		}}})
	}
	index := func(v *storage.Volume, id uint64) needle_map.NeedleValue {
		t.Helper()
		content, err := os.ReadFile(v.FileName(".idx"))
		if err != nil {
			t.Fatal(err)
		}
		db := needle_map.NewMemDb()
		defer db.Close()
		if err := db.LoadFilterFromReaderAt(bytes.NewReader(content), true, false); err != nil {
			t.Fatal(err)
		}
		value, found := db.Get(types.NeedleId(id))
		if !found {
			t.Fatalf("needle %d is not in the index", id)
		}
		return *value
	}
	read := func(v *storage.Volume, id uint64) string {
		t.Helper()
		value := index(v, id)
		blob, err := v.ReadNeedleBlob(value.Offset.ToActualOffset(), value.Size)
		if err != nil {
			t.Fatal(err)
		}
		n := new(needle.Needle)
		if err := n.ReadBytes(blob, value.Offset.ToActualOffset(), value.Size, v.Version()); err != nil {
			return "damaged"
		}
		return string(n.Data)
	}
	damage := func(v *storage.Volume, ids ...uint64) {
		for _, id := range ids {
			if _, err := v.DataBackend.WriteAt([]byte{0}, index(v, id).Offset.ToActualOffset()+types.NeedleHeaderSize+4); err != nil {
				t.Fatal(err)
			}
		}
	}
	master := startFakeDiscoveryMaster(t, &scrubTestMaster{nodes: nodes})
	commandEnv, cancel := discoveryEnv(master, 10*time.Second)
	defer cancel()
	commandEnv.noLock = true
	scrub := func(args ...string) string {
		t.Helper()
		var output bytes.Buffer
		if err := (&commandVolumeScrub{}).Do(args, commandEnv, &output); err != nil {
			t.Fatalf("volume.scrub %v: %v", args, err)
		}
		return output.String()
	}

	// 1 is damaged on one replica, 2 on two, 3 on all. Of 4 and 5 the others have another
	// version, which is as long for 5.
	damage(replicas[0], 1, 2, 3, 4, 5)
	damage(replicas[1], 2, 3)
	damage(replicas[2], 3)

	if output := scrub(); strings.Contains(output, "epair") || read(replicas[0], 1) != "damaged" {
		t.Errorf("a scrub without -repair: %s", output)
	}
	output := scrub("-repair")
	for _, want := range []string{
		"volume 5 on " + nodes[0].Id + ": repaired 2 of 5 damaged needles",
		": repaired 1 of 2 damaged needles",
		": repaired 0 of 1 damaged needles",
		"Repaired 3 of 8 damaged needles",
		"has another version of it, of size",
		"the other record may be another version of it",
	} {
		if !strings.Contains(output, want) {
			t.Errorf("-repair did not print %q:\n%s", want, output)
		}
	}
	for i, v := range replicas {
		for id := uint64(1); id <= 6; id++ {
			want := content(id)
			switch {
			case id == 3, i == 0 && otherVersion[id] != "":
				want = "damaged"
			case otherVersion[id] != "":
				want = otherVersion[id]
			}
			if got := read(v, id); got != want {
				t.Errorf("replica %d, needle %d: read %q, want %q", i, id, got, want)
			}
		}
	}

	// What is repaired is not repaired again, though its old record is still there.
	if output := scrub("-repair"); !strings.Contains(output, "Repaired 0 of 5 damaged needles") {
		t.Errorf("a second -repair: %s", output)
	}

	// What the others have found is repaired also if one server cannot be scrubbed.
	damage(replicas[0], 6)
	damage(replicas[2], 1)
	servers[1].scrubErr = errors.New("a disk that hangs")
	servers[2].earlier = true
	var partly bytes.Buffer
	err := (&commandVolumeScrub{}).Do([]string{"-repair"}, commandEnv, &partly)
	if err == nil || !strings.Contains(err.Error(), "a disk that hangs") {
		t.Errorf("-repair with a server that fails the scrub: %v", err)
	}
	for _, want := range []string{
		"2 volumes on 2 nodes",
		"volume 5 on " + nodes[0].Id + ": repaired 1 of 4 damaged needles",
		"volumes [5] on " + nodes[2].Id + ": nothing repaired",
		"Repaired 1 of 4 damaged needles",
	} {
		if !strings.Contains(partly.String(), want) {
			t.Errorf("-repair without the second server did not print %q:\n%s", want, partly.String())
		}
	}
	if got := read(replicas[0], 6); got != content(6) {
		t.Errorf("needle 6 is not repaired without the second server: %q", got)
	}
	servers[1].scrubErr, servers[2].earlier = nil, false

	damage(replicas[0], 6)
	replicas[0].RestoreMarks(true, false)
	var refused bytes.Buffer
	err = (&commandVolumeScrub{}).Do([]string{"-repair"}, commandEnv, &refused)
	if err == nil || !strings.Contains(err.Error(), "the volume takes no needle") || !strings.Contains(err.Error(), "read only") || read(replicas[0], 6) != "damaged" {
		t.Errorf("-repair of a volume that is read-only: %v", err)
	}
	_, left, _ := strings.Cut(refused.String(), "volume 5 on "+nodes[0].Id+": repaired 0 of 4 damaged needles\n")
	left, _, _ = strings.Cut(left, "volume 5 on ")
	if strings.Count(left, "\tneedle 5,") != 4 {
		t.Errorf("-repair of a volume that is read-only does not tell what is left: %s", refused.String())
	}
	for _, args := range [][]string{{"-repair", "-markBrokenReadonly"}, {"-repair", "-mode", "index"}} {
		if err := (&commandVolumeScrub{}).Do(args, commandEnv, &bytes.Buffer{}); err == nil {
			t.Errorf("%v is not refused", args)
		}
	}
}
