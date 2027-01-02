package topology

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/sequence"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

func TestIsEmptyVolumeDeleteCandidate(t *testing.T) {
	now := time.Now().Unix()
	old := now - 7200
	base := storage.VolumeInfo{
		Size:             0,
		ModifiedAtSecond: old,
	}
	for _, tc := range []struct {
		name  string
		v     storage.VolumeInfo
		quiet int64
		want  bool
	}{
		{"empty and quiet", base, 3600, true},
		{"all garbage and quiet", storage.VolumeInfo{Size: 1 << 20, FileCount: 100, DeleteCount: 100, ModifiedAtSecond: old}, 3600, true},
		{"remote-backed", storage.VolumeInfo{Size: 0, ModifiedAtSecond: old, RemoteStorageName: "s3"}, 3600, false},
		{"read-only without delete permission", storage.VolumeInfo{Size: 0, ModifiedAtSecond: old, ReadOnly: true}, 3600, false},
		{"read-only can delete", storage.VolumeInfo{Size: 0, ModifiedAtSecond: old, ReadOnly: true, ReadOnlyCanDelete: true}, 3600, true},
		{"live files", storage.VolumeInfo{Size: 1 << 20, FileCount: 100, DeleteCount: 50, ModifiedAtSecond: old}, 3600, false},
		{"no live files but oversized is fine", storage.VolumeInfo{Size: 1 << 20, FileCount: 100, DeleteCount: 100, ModifiedAtSecond: old}, 3600, true},
		{"unreported mtime", storage.VolumeInfo{Size: 0}, 3600, false},
		{"still quiet-recent", storage.VolumeInfo{Size: 0, ModifiedAtSecond: now - 60}, 3600, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := isEmptyVolumeDeleteCandidate(tc.v, tc.quiet, now); got != tc.want {
				t.Errorf("isEmptyVolumeDeleteCandidate() = %v, want %v", got, tc.want)
			}
		})
	}
}

type fakeVolumeDeleteServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	mu       sync.Mutex
	deletes  []*volume_server_pb.VolumeDeleteRequest
	failures int
}

func (f *fakeVolumeDeleteServer) VolumeDelete(ctx context.Context, req *volume_server_pb.VolumeDeleteRequest) (*volume_server_pb.VolumeDeleteResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failures > 0 {
		f.failures--
		return nil, errors.New("volume server busy")
	}
	f.deletes = append(f.deletes, req)
	return &volume_server_pb.VolumeDeleteResponse{}, nil
}

func startFakeVolumeServer(t *testing.T, vs volume_server_pb.VolumeServerServer) (grpcPort int, dialOption grpc.DialOption) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	volume_server_pb.RegisterVolumeServerServer(srv, vs)
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
		if err := <-serveErr; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("fake volume server: %v", err)
		}
	})
	return lis.Addr().(*net.TCPAddr).Port, grpc.WithTransportCredentials(insecure.NewCredentials())
}

func TestDeleteEmptyVolumesDeletesOnlyQuietEmptyCopies(t *testing.T) {
	fake := &fakeVolumeDeleteServer{}
	grpcPort, dialOption := startFakeVolumeServer(t, fake)

	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	rack := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1")
	dn := rack.GetOrCreateDataNode("127.0.0.1", 8080, grpcPort, "127.0.0.1", fmt.Sprintf("dn-%d", grpcPort), map[string]uint32{"": 10})

	now := time.Now().Unix()
	old := now - 7200
	volume := func(id int, size uint64, files, deleted uint32, mtime int64) storage.VolumeInfo {
		return storage.VolumeInfo{
			Id:               needle.VolumeId(id),
			Size:             size,
			Collection:       "c",
			FileCount:        files,
			DeleteCount:      deleted,
			ModifiedAtSecond: mtime,
			Version:          needle.GetCurrentVersion(),
			ReplicaPlacement: &super_block.ReplicaPlacement{},
			Ttl:              needle.EMPTY_TTL,
		}
	}
	quietEmpty := volume(1, 0, 0, 0, old)
	quietGarbage := volume(2, 1<<20, 100, 100, old)
	recentEmpty := volume(3, 0, 0, 0, now)
	live := volume(4, 1<<20, 100, 50, old)

	todo := make(map[needle.VolumeId]*VolumeLocationList)
	dn.UpdateVolumes([]storage.VolumeInfo{quietEmpty, quietGarbage, recentEmpty, live})
	for _, v := range []storage.VolumeInfo{quietEmpty, quietGarbage, recentEmpty, live} {
		topo.RegisterVolumeLayout(v, dn)
		ll := NewVolumeLocationList()
		ll.list = append(ll.list, dn)
		todo[v.Id] = ll
	}

	vl := topo.GetVolumeLayout("c", &super_block.ReplicaPlacement{}, needle.EMPTY_TTL, types.ToDiskType(""))
	topo.deleteEmptyVolumes(dialOption, vl, todo, time.Hour)

	if _, ok := todo[quietEmpty.Id]; ok {
		t.Error("quiet empty volume stayed in the sweep map")
	}
	if _, ok := todo[quietGarbage.Id]; ok {
		t.Error("quiet all-garbage volume stayed in the sweep map")
	}
	for _, v := range []storage.VolumeInfo{recentEmpty, live} {
		if _, ok := todo[v.Id]; !ok {
			t.Errorf("volume %d was deleted though not an empty-quiet candidate", v.Id)
		}
	}

	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.deletes) != 2 {
		t.Fatalf("VolumeDelete calls = %d, want 2", len(fake.deletes))
	}
	got := map[uint32]*volume_server_pb.VolumeDeleteRequest{}
	for _, d := range fake.deletes {
		if !d.OnlyEmpty {
			t.Errorf("VolumeDelete %d missing the onlyEmpty guard", d.VolumeId)
		}
		got[d.VolumeId] = d
	}
	if got[uint32(quietEmpty.Id)].OnlyGarbage {
		t.Error("truly empty volume deleted with onlyGarbage")
	}
	if !got[uint32(quietGarbage.Id)].OnlyGarbage {
		t.Error("all-garbage volume should carry onlyGarbage")
	}
}

// A volume whose sibling replica holds live files is not "empty": deleting
// the empty copy would silently cut the live copy's replica count, so the
// whole vid is left alone.
func TestDeleteEmptyVolumesSkipsVidWithLiveReplica(t *testing.T) {
	fake := &fakeVolumeDeleteServer{}
	grpcPort, dialOption := startFakeVolumeServer(t, fake)

	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	rack := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1")
	emptyDn := rack.GetOrCreateDataNode("127.0.0.1", 8080, grpcPort, "127.0.0.1", "dn-empty", map[string]uint32{"": 10})
	liveDn := rack.GetOrCreateDataNode("127.0.0.2", 8080, 1, "127.0.0.2", "dn-live", map[string]uint32{"": 10})

	now := time.Now().Unix()
	v := storage.VolumeInfo{
		Id:               needle.VolumeId(1),
		Size:             0,
		Collection:       "c",
		ModifiedAtSecond: now - 7200,
		Version:          needle.GetCurrentVersion(),
		ReplicaPlacement: &super_block.ReplicaPlacement{},
		Ttl:              needle.EMPTY_TTL,
	}
	live := storage.VolumeInfo{
		Id:               v.Id,
		Size:             1 << 20,
		Collection:       "c",
		FileCount:        100,
		DeleteCount:      50,
		ModifiedAtSecond: now - 7200,
		Version:          needle.GetCurrentVersion(),
		ReplicaPlacement: &super_block.ReplicaPlacement{},
		Ttl:              needle.EMPTY_TTL,
	}
	emptyDn.UpdateVolumes([]storage.VolumeInfo{v})
	liveDn.UpdateVolumes([]storage.VolumeInfo{live})
	topo.RegisterVolumeLayout(v, emptyDn)
	topo.RegisterVolumeLayout(live, liveDn)

	ll := NewVolumeLocationList()
	ll.list = append(ll.list, emptyDn, liveDn)
	todo := map[needle.VolumeId]*VolumeLocationList{v.Id: ll}

	vl := topo.GetVolumeLayout("c", &super_block.ReplicaPlacement{}, needle.EMPTY_TTL, types.ToDiskType(""))
	topo.deleteEmptyVolumes(dialOption, vl, todo, time.Hour)

	if _, ok := todo[v.Id]; !ok {
		t.Fatal("vid left the sweep map while a live replica keeps it")
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.deletes) != 0 {
		t.Fatalf("VolumeDelete calls = %d, want 0 (a live sibling keeps the whole vid)", len(fake.deletes))
	}
}

func TestDeleteEmptyVolumesSkipsUnderReplicatedVid(t *testing.T) {
	fake := &fakeVolumeDeleteServer{}
	grpcPort, dialOption := startFakeVolumeServer(t, fake)

	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	dn := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, grpcPort, "127.0.0.1", "dn-online", map[string]uint32{"": 10})
	rp, err := super_block.NewReplicaPlacementFromString("001")
	if err != nil {
		t.Fatal(err)
	}
	v := storage.VolumeInfo{
		Id:                needle.VolumeId(1),
		Collection:        "c",
		ModifiedAtSecond:  time.Now().Unix() - 7200,
		Version:           needle.GetCurrentVersion(),
		ReplicaPlacement:  rp,
		Ttl:               needle.EMPTY_TTL,
		ReadOnly:          true,
		ReadOnlyCanDelete: true,
	}
	dn.UpdateVolumes([]storage.VolumeInfo{v})
	topo.RegisterVolumeLayout(v, dn)

	ll := NewVolumeLocationList()
	ll.list = append(ll.list, dn)
	todo := map[needle.VolumeId]*VolumeLocationList{v.Id: ll}

	vl := topo.GetVolumeLayout("c", rp, needle.EMPTY_TTL, types.ToDiskType(""))
	topo.deleteEmptyVolumes(dialOption, vl, todo, time.Hour)

	if _, ok := todo[v.Id]; !ok {
		t.Fatal("vid left the sweep map while a replica is missing")
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.deletes) != 0 {
		t.Fatalf("VolumeDelete calls = %d, want 0 (the missing replica may still hold data)", len(fake.deletes))
	}
}

// A delete that removed one copy and failed on the other leaves the vid with
// fewer copies than its replica placement; the next sweep must still finish
// it instead of treating it as a volume with a replica offline.
func TestDeleteEmptyVolumesFinishesPartialDelete(t *testing.T) {
	okFake := &fakeVolumeDeleteServer{}
	okPort, dialOption := startFakeVolumeServer(t, okFake)
	flakyFake := &fakeVolumeDeleteServer{failures: 1}
	flakyPort, _ := startFakeVolumeServer(t, flakyFake)

	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	rack := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1")
	okDn := rack.GetOrCreateDataNode("127.0.0.1", 8080, okPort, "127.0.0.1", "dn-ok", map[string]uint32{"": 10})
	flakyDn := rack.GetOrCreateDataNode("127.0.0.1", 8081, flakyPort, "127.0.0.1", "dn-flaky", map[string]uint32{"": 10})
	rp, err := super_block.NewReplicaPlacementFromString("001")
	if err != nil {
		t.Fatal(err)
	}
	v := storage.VolumeInfo{
		Id:               needle.VolumeId(1),
		Collection:       "c",
		ModifiedAtSecond: time.Now().Unix() - 7200,
		Version:          needle.GetCurrentVersion(),
		ReplicaPlacement: rp,
		Ttl:              needle.EMPTY_TTL,
	}
	for _, dn := range []*DataNode{okDn, flakyDn} {
		dn.UpdateVolumes([]storage.VolumeInfo{v})
		topo.RegisterVolumeLayout(v, dn)
	}
	vl := topo.GetVolumeLayout("c", rp, needle.EMPTY_TTL, types.ToDiskType(""))

	sweep := func() map[needle.VolumeId]*VolumeLocationList {
		vl.accessLock.RLock()
		todo := map[needle.VolumeId]*VolumeLocationList{}
		for vid, ll := range vl.vid2location {
			todo[vid] = ll.Copy()
		}
		vl.accessLock.RUnlock()
		topo.deleteEmptyVolumes(dialOption, vl, todo, time.Hour)
		return todo
	}

	if todo := sweep(); todo[v.Id] == nil {
		t.Fatal("vid left the sweep map while a copy delete failed")
	}
	if !vl.IsMarkedDeleting(v.Id) {
		t.Fatal("partly deleted vid lost its deleting mark")
	}
	if todo := sweep(); todo[v.Id] != nil {
		t.Fatal("next sweep left the partly deleted vid behind")
	}
	if vl.IsMarkedDeleting(v.Id) {
		t.Error("fully deleted vid kept its deleting mark")
	}
	flakyFake.mu.Lock()
	defer flakyFake.mu.Unlock()
	if len(flakyFake.deletes) != 1 {
		t.Fatalf("VolumeDelete on the flaky copy = %d, want 1 after the retry", len(flakyFake.deletes))
	}
}

// A survivor that turns read-only between sweeps only postpones the cleanup;
// once it is deletable again the next sweep must still finish the vid.
func TestDeleteEmptyVolumesResumesAfterReadOnlySurvivor(t *testing.T) {
	okFake := &fakeVolumeDeleteServer{}
	okPort, dialOption := startFakeVolumeServer(t, okFake)
	flakyFake := &fakeVolumeDeleteServer{failures: 1}
	flakyPort, _ := startFakeVolumeServer(t, flakyFake)

	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	rack := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1")
	okDn := rack.GetOrCreateDataNode("127.0.0.1", 8080, okPort, "127.0.0.1", "dn-ok", map[string]uint32{"": 10})
	flakyDn := rack.GetOrCreateDataNode("127.0.0.1", 8081, flakyPort, "127.0.0.1", "dn-flaky", map[string]uint32{"": 10})
	rp, err := super_block.NewReplicaPlacementFromString("001")
	if err != nil {
		t.Fatal(err)
	}
	v := storage.VolumeInfo{
		Id:               needle.VolumeId(1),
		Collection:       "c",
		ModifiedAtSecond: time.Now().Unix() - 7200,
		Version:          needle.GetCurrentVersion(),
		ReplicaPlacement: rp,
		Ttl:              needle.EMPTY_TTL,
	}
	for _, dn := range []*DataNode{okDn, flakyDn} {
		dn.UpdateVolumes([]storage.VolumeInfo{v})
		topo.RegisterVolumeLayout(v, dn)
	}
	vl := topo.GetVolumeLayout("c", rp, needle.EMPTY_TTL, types.ToDiskType(""))

	sweep := func() map[needle.VolumeId]*VolumeLocationList {
		vl.accessLock.RLock()
		todo := map[needle.VolumeId]*VolumeLocationList{}
		for vid, ll := range vl.vid2location {
			todo[vid] = ll.Copy()
		}
		vl.accessLock.RUnlock()
		topo.deleteEmptyVolumes(dialOption, vl, todo, time.Hour)
		return todo
	}

	sweep()
	if !vl.IsMarkedDeleting(v.Id) {
		t.Fatal("partly deleted vid lost its deleting mark")
	}

	readOnly := v
	readOnly.ReadOnly = true
	flakyDn.UpdateVolumes([]storage.VolumeInfo{readOnly})
	if todo := sweep(); todo[v.Id] == nil {
		t.Fatal("read-only survivor was deleted")
	}
	if !vl.IsMarkedDeleting(v.Id) {
		t.Fatal("read-only survivor dropped the deleting mark")
	}

	flakyDn.UpdateVolumes([]storage.VolumeInfo{v})
	if todo := sweep(); todo[v.Id] != nil {
		t.Fatal("sweep left the vid behind once the survivor was deletable again")
	}
	flakyFake.mu.Lock()
	defer flakyFake.mu.Unlock()
	if len(flakyFake.deletes) != 1 {
		t.Fatalf("VolumeDelete on the survivor = %d, want 1 after it was deletable again", len(flakyFake.deletes))
	}
}

// With every copy eligible a copy whose delete RPC fails keeps the vid in the
// sweep map; the deleted copy is gone but the vid falls through to the normal
// compaction path for its surviving replicas.
func TestDeleteEmptyVolumesKeepsVidWhenCopyDeleteFails(t *testing.T) {
	fake := &fakeVolumeDeleteServer{}
	grpcPort, dialOption := startFakeVolumeServer(t, fake)

	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	rack := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1")
	emptyDn := rack.GetOrCreateDataNode("127.0.0.1", 8080, grpcPort, "127.0.0.1", "dn-empty", map[string]uint32{"": 10})
	deadDn := rack.GetOrCreateDataNode("127.0.0.2", 8080, 1, "127.0.0.2", "dn-dead", map[string]uint32{"": 10})

	now := time.Now().Unix()
	v := storage.VolumeInfo{
		Id:               needle.VolumeId(1),
		Size:             0,
		Collection:       "c",
		ModifiedAtSecond: now - 7200,
		Version:          needle.GetCurrentVersion(),
		ReplicaPlacement: &super_block.ReplicaPlacement{},
		Ttl:              needle.EMPTY_TTL,
	}
	emptyDn.UpdateVolumes([]storage.VolumeInfo{v})
	deadDn.UpdateVolumes([]storage.VolumeInfo{v})
	topo.RegisterVolumeLayout(v, emptyDn)
	topo.RegisterVolumeLayout(v, deadDn)

	ll := NewVolumeLocationList()
	ll.list = append(ll.list, emptyDn, deadDn)
	todo := map[needle.VolumeId]*VolumeLocationList{v.Id: ll}

	vl := topo.GetVolumeLayout("c", &super_block.ReplicaPlacement{}, needle.EMPTY_TTL, types.ToDiskType(""))
	topo.deleteEmptyVolumes(dialOption, vl, todo, time.Hour)

	if _, ok := todo[v.Id]; !ok {
		t.Fatal("vid left the sweep map while a replica delete failed")
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.deletes) != 1 {
		t.Fatalf("VolumeDelete calls = %d, want 1 (only the reachable copy)", len(fake.deletes))
	}
}

type fakeVacuumServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	mu             sync.Mutex
	checks         map[uint32]*volume_server_pb.VacuumVolumeCheckResponse
	committed      []uint32
	compactErr     error
	hang           string
	entered        chan string
	cancelled      chan struct{}
	compactGate    chan struct{}
	compactTracker *compactTracker
}

type compactTracker struct {
	mu       sync.Mutex
	inFlight int
	max      int
}

func (t *compactTracker) maxInFlight() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.max
}

func (f *fakeVacuumServer) stall(ctx context.Context, phase string) error {
	select {
	case f.entered <- phase:
	default:
	}
	<-ctx.Done()
	f.mu.Lock()
	if f.cancelled != nil {
		select {
		case <-f.cancelled:
		default:
			close(f.cancelled)
		}
	}
	f.mu.Unlock()
	return ctx.Err()
}

func (f *fakeVacuumServer) VacuumVolumeCheck(ctx context.Context, req *volume_server_pb.VacuumVolumeCheckRequest) (*volume_server_pb.VacuumVolumeCheckResponse, error) {
	if f.hang == "check" {
		return nil, f.stall(ctx, "check")
	}
	resp, ok := f.checks[req.VolumeId]
	if !ok {
		return nil, fmt.Errorf("volume %d not found", req.VolumeId)
	}
	return resp, nil
}

func (f *fakeVacuumServer) VacuumVolumeCompact(_ *volume_server_pb.VacuumVolumeCompactRequest, stream volume_server_pb.VolumeServer_VacuumVolumeCompactServer) error {
	if f.hang == "compact" {
		return f.stall(stream.Context(), "compact")
	}
	if f.compactGate != nil {
		select {
		case f.entered <- "compact":
		default:
		}
		f.compactTracker.mu.Lock()
		f.compactTracker.inFlight++
		if f.compactTracker.inFlight > f.compactTracker.max {
			f.compactTracker.max = f.compactTracker.inFlight
		}
		f.compactTracker.mu.Unlock()
		defer func() {
			f.compactTracker.mu.Lock()
			f.compactTracker.inFlight--
			f.compactTracker.mu.Unlock()
		}()
		select {
		case <-f.compactGate:
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
	return f.compactErr
}

func (f *fakeVacuumServer) VacuumVolumeCommit(ctx context.Context, req *volume_server_pb.VacuumVolumeCommitRequest) (*volume_server_pb.VacuumVolumeCommitResponse, error) {
	if f.hang == "commit" {
		return nil, f.stall(ctx, "commit")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.committed = append(f.committed, req.VolumeId)
	return &volume_server_pb.VacuumVolumeCommitResponse{IsReadOnly: true}, nil
}

func (f *fakeVacuumServer) VacuumVolumeCleanup(ctx context.Context, _ *volume_server_pb.VacuumVolumeCleanupRequest) (*volume_server_pb.VacuumVolumeCleanupResponse, error) {
	if f.hang == "cleanup" {
		return nil, f.stall(ctx, "cleanup")
	}
	return &volume_server_pb.VacuumVolumeCleanupResponse{}, nil
}

// CopyFile sends an empty index.
func (f *fakeVacuumServer) CopyFile(*volume_server_pb.CopyFileRequest, volume_server_pb.VolumeServer_CopyFileServer) error {
	return nil
}

func (f *fakeVacuumServer) VolumeStatus(ctx context.Context, _ *volume_server_pb.VolumeStatusRequest) (*volume_server_pb.VolumeStatusResponse, error) {
	if f.hang == "status" {
		return nil, f.stall(ctx, "status")
	}
	return &volume_server_pb.VolumeStatusResponse{}, nil
}

// A sweep keeps a read-only replica eligible only when the volume server
// reports disk_space_low; other read-only causes stay skipped unless the
// request names the volume explicitly.
func TestVacuumReadOnlyDiskLowVolume(t *testing.T) {
	fake := &fakeVacuumServer{
		checks: map[uint32]*volume_server_pb.VacuumVolumeCheckResponse{
			1: {GarbageRatio: 0.9, DiskSpaceLow: true},
			2: {GarbageRatio: 0.9},
			3: {GarbageRatio: 0.9},
			4: {GarbageRatio: 0.1, DiskSpaceLow: true},
			5: {GarbageRatio: 0.9},
		},
	}
	grpcPort, dialOption := startFakeVolumeServer(t, fake)

	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	dn := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, grpcPort, "127.0.0.1", "dn", map[string]uint32{"": 10})

	newVolumeInfo := func(vid needle.VolumeId, readOnly bool) storage.VolumeInfo {
		return storage.VolumeInfo{
			Id:               vid,
			Size:             1 << 20,
			Collection:       "c",
			ReadOnly:         readOnly,
			ModifiedAtSecond: time.Now().Unix(),
			Version:          needle.GetCurrentVersion(),
			ReplicaPlacement: &super_block.ReplicaPlacement{},
			Ttl:              needle.EMPTY_TTL,
		}
	}
	vl := topo.GetVolumeLayout("c", &super_block.ReplicaPlacement{}, needle.EMPTY_TTL, types.ToDiskType(""))
	volumes := []storage.VolumeInfo{
		newVolumeInfo(1, true),
		newVolumeInfo(2, true),
		newVolumeInfo(3, false),
		newVolumeInfo(4, true),
		newVolumeInfo(5, true),
	}
	dn.UpdateVolumes(volumes)
	for _, v := range volumes {
		topo.RegisterVolumeLayout(v, dn)
	}
	c := NewCollection("c", topo.volumeSizeLimit, false)

	vacuum := func(vid needle.VolumeId, skipReadOnly bool) {
		vl.accessLock.RLock()
		ll := vl.vid2location[vid].Copy()
		vl.accessLock.RUnlock()
		topo.vacuumOneVolumeId(dialOption, vl, c, 0.3, ll, vid, 0, skipReadOnly)
	}

	vacuum(1, true)  // read-only but disk_low: compacted
	vacuum(2, true)  // read-only otherwise: skipped by sweep
	vacuum(3, true)  // writable: compacted
	vacuum(4, true)  // disk_low but below threshold: skipped
	vacuum(5, false) // read-only, explicit request: compacted

	fake.mu.Lock()
	defer fake.mu.Unlock()
	want := map[uint32]bool{1: true, 3: true, 5: true}
	got := map[uint32]bool{}
	for _, vid := range fake.committed {
		got[vid] = true
	}
	for vid := range want {
		if !got[vid] {
			t.Errorf("volume %d was not vacuum-committed", vid)
		}
	}
	for _, vid := range fake.committed {
		if !want[vid] {
			t.Errorf("volume %d vacuum-committed unexpectedly", vid)
		}
	}
}

// A sweep also compacts a read-only replica the volume server reports as held
// by a readonlyCanDelete mark, unless the master pushed that mark itself for
// a duplicate-id quarantine. The compacted replica stays out of the writables.
func TestVacuumReadOnlyCanDeleteMarkedVolume(t *testing.T) {
	fake := &fakeVacuumServer{
		checks: map[uint32]*volume_server_pb.VacuumVolumeCheckResponse{
			1: {GarbageRatio: 0.9, CanDeleteMark: true},
			2: {GarbageRatio: 0.9, CanDeleteMark: true},
			3: {GarbageRatio: 0.1, CanDeleteMark: true},
			4: {GarbageRatio: 0.9},
		},
	}
	grpcPort, dialOption := startFakeVolumeServer(t, fake)

	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	dn := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, grpcPort, "127.0.0.1", "dn", map[string]uint32{"": 10})

	vl := topo.GetVolumeLayout("c", &super_block.ReplicaPlacement{}, needle.EMPTY_TTL, types.ToDiskType(""))
	var volumes []storage.VolumeInfo
	for vid := needle.VolumeId(1); vid <= 4; vid++ {
		volumes = append(volumes, storage.VolumeInfo{
			Id:                vid,
			Size:              1 << 20,
			Collection:        "c",
			ReadOnly:          true,
			ReadOnlyCanDelete: true,
			ModifiedAtSecond:  time.Now().Unix(),
			Version:           needle.GetCurrentVersion(),
			ReplicaPlacement:  &super_block.ReplicaPlacement{},
			Ttl:               needle.EMPTY_TTL,
		})
	}
	dn.UpdateVolumes(volumes)
	for _, v := range volumes {
		topo.RegisterVolumeLayout(v, dn)
	}
	// Registration starts async duplicate-id checks, which release a record
	// they find no conflict for; let them finish before planting one.
	topo.duplicateFlagChecks.Wait()
	topo.quarantinedVolumeIds.Store(quarantinedVolume{dn.Id(), 2}, quarantinedVolumeState{reported: true, enforced: true})
	c := NewCollection("c", topo.volumeSizeLimit, false)

	for vid := needle.VolumeId(1); vid <= 4; vid++ {
		vl.accessLock.RLock()
		ll := vl.vid2location[vid].Copy()
		vl.accessLock.RUnlock()
		topo.vacuumOneVolumeId(dialOption, vl, c, 0.3, ll, vid, 0, true)
	}

	fake.mu.Lock()
	committed := append([]uint32(nil), fake.committed...)
	fake.mu.Unlock()
	// 2 is the master's own quarantine, 3 is below the threshold, and 4 is
	// read-only by a mark that refuses deletes.
	if want := []uint32{1}; !slices.Equal(committed, want) {
		t.Fatalf("vacuum-committed %v, want %v", committed, want)
	}
	vl.accessLock.RLock()
	_, writable := vl.writableMembers[1]
	vl.accessLock.RUnlock()
	if writable {
		t.Fatal("the compacted read-only replica must stay out of the writables")
	}
}

// A volume server that keeps a vacuum RPC pending must not hold the
// topology-wide vacuum guard forever: the phase deadline cancels the call,
// Vacuum returns, and the next request is not skipped.
func TestVacuumStalledVolumeServerReleasesGuard(t *testing.T) {
	for _, phase := range []string{"check", "compact", "commit", "status", "cleanup"} {
		t.Run(phase, func(t *testing.T) {
			old := vacuumPhaseTimeout
			vacuumPhaseTimeout = 250 * time.Millisecond
			defer func() { vacuumPhaseTimeout = old }()

			hangFake := &fakeVacuumServer{
				checks:    map[uint32]*volume_server_pb.VacuumVolumeCheckResponse{1: {GarbageRatio: 0.9}},
				hang:      phase,
				entered:   make(chan string, 1),
				cancelled: make(chan struct{}),
			}
			if phase == "cleanup" {
				hangFake.compactErr = errors.New("compact failed")
			}
			if phase == "status" {
				hangFake.checks[1] = &volume_server_pb.VacuumVolumeCheckResponse{GarbageRatio: 0.1}
			}

			topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 1, 5, true)
			rack := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1")

			var dns []*DataNode
			if phase == "status" {
				okFake := &fakeVacuumServer{
					checks: map[uint32]*volume_server_pb.VacuumVolumeCheckResponse{1: {GarbageRatio: 0.9}},
				}
				okPort, _ := startFakeVolumeServer(t, okFake)
				dns = append(dns, rack.GetOrCreateDataNode("127.0.0.1", 8080, okPort, "127.0.0.1", "dn-ok", map[string]uint32{"": 10}))
			}
			hangPort, dialOption := startFakeVolumeServer(t, hangFake)
			dns = append(dns, rack.GetOrCreateDataNode("127.0.0.1", 8081, hangPort, "127.0.0.1", "dn-hang", map[string]uint32{"": 10}))

			v := storage.VolumeInfo{
				Id:               needle.VolumeId(1),
				Size:             1 << 20,
				Collection:       "c",
				ModifiedAtSecond: time.Now().Unix(),
				Version:          needle.GetCurrentVersion(),
				ReplicaPlacement: &super_block.ReplicaPlacement{},
				Ttl:              needle.EMPTY_TTL,
			}
			for _, dn := range dns {
				dn.UpdateVolumes([]storage.VolumeInfo{v})
				topo.RegisterVolumeLayout(v, dn)
			}

			done := make(chan struct{})
			go func() {
				topo.Vacuum(dialOption, 0.3, 1, 0, 1, "c", 0, false, 0)
				close(done)
			}()

			select {
			case <-hangFake.entered:
			case <-time.After(15 * time.Second):
				t.Fatalf("vacuum never reached the %s RPC", phase)
			}
			select {
			case <-done:
			case <-time.After(15 * time.Second):
				t.Fatalf("vacuum did not return while the %s RPC was pending", phase)
			}
			select {
			case <-hangFake.cancelled:
			case <-time.After(15 * time.Second):
				t.Fatalf("the %s RPC was not cancelled", phase)
			}
			if c := atomic.LoadInt64(&topo.vacuumLockCounter); c != 0 {
				t.Fatalf("vacuumLockCounter = %d, want 0", c)
			}
		})
	}
}

// A request that finds another vacuum running is dropped, not queued. It has
// to say so: returning as if it had run leaves the caller believing its volume
// was compacted.
func TestVacuumReportsAnotherVacuumRunning(t *testing.T) {
	fake := &fakeVacuumServer{
		checks: map[uint32]*volume_server_pb.VacuumVolumeCheckResponse{
			1: {GarbageRatio: 0.9},
			2: {GarbageRatio: 0.9},
		},
		entered:        make(chan string, 1),
		compactGate:    make(chan struct{}),
		compactTracker: &compactTracker{},
	}
	grpcPort, dialOption := startFakeVolumeServer(t, fake)

	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	dn := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, grpcPort, "127.0.0.1", "dn", map[string]uint32{"": 10})
	var volumes []storage.VolumeInfo
	for vid := 1; vid <= 2; vid++ {
		volumes = append(volumes, storage.VolumeInfo{
			Id:               needle.VolumeId(vid),
			Size:             1 << 20,
			Collection:       "c",
			ModifiedAtSecond: time.Now().Unix(),
			Version:          needle.GetCurrentVersion(),
			ReplicaPlacement: &super_block.ReplicaPlacement{},
			Ttl:              needle.EMPTY_TTL,
		})
	}
	dn.UpdateVolumes(volumes)
	for _, v := range volumes {
		topo.RegisterVolumeLayout(v, dn)
	}
	committed := func() []uint32 {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		return append([]uint32(nil), fake.committed...)
	}

	// the first request holds the guard for as long as its compaction is gated
	first := make(chan error, 1)
	go func() {
		first <- topo.Vacuum(dialOption, 0.3, 1, 0, 1, "c", 0, false, 0)
	}()
	select {
	case <-fake.entered:
	case <-time.After(15 * time.Second):
		t.Fatal("the first vacuum never reached the compact phase")
	}

	if err := topo.Vacuum(dialOption, 0.3, 1, 0, 2, "c", 0, false, 0); !errors.Is(err, ErrVacuumRunning) {
		t.Fatalf("vacuum of volume 2 while volume 1 is compacting: err = %v, want ErrVacuumRunning", err)
	}
	if got := committed(); len(got) != 0 {
		t.Fatalf("committed volumes = %v, want none while the first vacuum is gated", got)
	}

	close(fake.compactGate)
	select {
	case err := <-first:
		if err != nil {
			t.Fatalf("the first vacuum: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the first vacuum did not finish after the gate opened")
	}

	// with the guard free again, the same request runs
	if err := topo.Vacuum(dialOption, 0.3, 1, 0, 2, "c", 0, false, 0); err != nil {
		t.Fatalf("vacuum of volume 2 after the first one finished: %v", err)
	}
	if got := committed(); len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Fatalf("committed volumes = %v, want [1 2]", got)
	}
}

// A replica tiered to remote storage is never compacted by a vacuum, not even
// on an explicit request with a zero threshold: its .dat is the remote object.
// volume.tier.compact is the way to reclaim its garbage.
func TestVacuumSkipsTieredReplica(t *testing.T) {
	fake := &fakeVacuumServer{
		checks: map[uint32]*volume_server_pb.VacuumVolumeCheckResponse{
			1: {GarbageRatio: 0.9},
			2: {GarbageRatio: 0.9},
		},
	}
	grpcPort, dialOption := startFakeVolumeServer(t, fake)

	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	dn := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, grpcPort, "127.0.0.1", "dn", map[string]uint32{"": 10})
	newVolumeInfo := func(vid needle.VolumeId, remote string) storage.VolumeInfo {
		return storage.VolumeInfo{
			Id:                vid,
			Size:              1 << 20,
			Collection:        "c",
			ReadOnly:          remote != "",
			ModifiedAtSecond:  time.Now().Unix(),
			Version:           needle.GetCurrentVersion(),
			ReplicaPlacement:  &super_block.ReplicaPlacement{},
			Ttl:               needle.EMPTY_TTL,
			RemoteStorageName: remote,
		}
	}
	vl := topo.GetVolumeLayout("c", &super_block.ReplicaPlacement{}, needle.EMPTY_TTL, types.ToDiskType(""))
	volumes := []storage.VolumeInfo{newVolumeInfo(1, "s3.default"), newVolumeInfo(2, "")}
	dn.UpdateVolumes(volumes)
	for _, v := range volumes {
		topo.RegisterVolumeLayout(v, dn)
	}
	c := NewCollection("c", topo.volumeSizeLimit, false)
	for _, vid := range []needle.VolumeId{1, 2} {
		vl.accessLock.RLock()
		ll := vl.vid2location[vid].Copy()
		vl.accessLock.RUnlock()
		topo.vacuumOneVolumeId(dialOption, vl, c, 0, ll, vid, 0, false)
	}

	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.committed) != 1 || fake.committed[0] != 2 {
		t.Fatalf("committed %v, want only the local volume 2", fake.committed) // volume 2 is the positive control
	}
}

// A copy that does not answer may have missed deletes that only the other copy
// still records, so that one keeps its tombstones until both can be compared.
func TestVacuumWaitsForACopyThatCannotBeCompared(t *testing.T) {
	checks := map[uint32]*volume_server_pb.VacuumVolumeCheckResponse{1: {GarbageRatio: 0.9}, 2: {GarbageRatio: 0.9}}
	fake := &fakeVacuumServer{checks: checks}
	silent := &statusFailsServer{fakeVacuumServer{checks: map[uint32]*volume_server_pb.VacuumVolumeCheckResponse{1: {GarbageRatio: 0.1}}}}
	grpcPort, dialOption := startFakeVolumeServer(t, fake)
	silentPort, _ := startFakeVolumeServer(t, silent)

	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	rack := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1")
	dn := rack.GetOrCreateDataNode("127.0.0.1", 8080, grpcPort, "127.0.0.1", "dn", map[string]uint32{"": 10})
	silentDn := rack.GetOrCreateDataNode("127.0.0.1", 8081, silentPort, "127.0.0.1", "dn-silent", map[string]uint32{"": 10})
	c := NewCollection("c", topo.volumeSizeLimit, false)
	for vid, dns := range map[needle.VolumeId][]*DataNode{1: {dn, silentDn}, 2: {dn}} {
		rp := &super_block.ReplicaPlacement{SameRackCount: len(dns) - 1}
		v := storage.VolumeInfo{Id: vid, Size: 1 << 20, Collection: "c", ModifiedAtSecond: time.Now().Unix(),
			Version: needle.GetCurrentVersion(), ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}
		vl := topo.GetVolumeLayout("c", rp, needle.EMPTY_TTL, types.ToDiskType(""))
		for _, d := range dns {
			d.UpdateVolumes([]storage.VolumeInfo{v})
			topo.RegisterVolumeLayout(v, d)
		}
		vl.accessLock.RLock()
		ll := vl.vid2location[vid].Copy()
		vl.accessLock.RUnlock()
		topo.vacuumOneVolumeId(dialOption, vl, c, 0.3, ll, vid, 0, true)
	}

	fake.mu.Lock()
	defer fake.mu.Unlock()
	if !slices.Equal(fake.committed, []uint32{2}) { // volume 2 is the positive control
		t.Fatalf("committed %v, want only volume 2", fake.committed)
	}
}

type statusFailsServer struct{ fakeVacuumServer }

func (*statusFailsServer) VolumeStatus(context.Context, *volume_server_pb.VolumeStatusRequest) (*volume_server_pb.VolumeStatusResponse, error) {
	return nil, errors.New("volume status failed")
}

// A rack cap bounds copies compacting in parallel inside one rack even when
// every data node still has per-server quota left: volumes whose only copy
// sits on different data nodes of the same rack serialize.
func TestVacuumRackLimitSerializesVolumes(t *testing.T) {
	tracker := &compactTracker{}
	newFake := func(vid uint32) *fakeVacuumServer {
		return &fakeVacuumServer{
			checks:         map[uint32]*volume_server_pb.VacuumVolumeCheckResponse{vid: {GarbageRatio: 0.9}},
			entered:        make(chan string, 1),
			compactGate:    make(chan struct{}),
			compactTracker: tracker,
		}
	}
	fake1, fake2 := newFake(1), newFake(2)
	port1, dialOption := startFakeVolumeServer(t, fake1)
	port2, _ := startFakeVolumeServer(t, fake2)

	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	rack := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1")
	dns := []*DataNode{
		rack.GetOrCreateDataNode("127.0.0.1", 8080, port1, "127.0.0.1", "dn-1", map[string]uint32{"": 10}),
		rack.GetOrCreateDataNode("127.0.0.1", 8081, port2, "127.0.0.1", "dn-2", map[string]uint32{"": 10}),
	}
	for i, dn := range dns {
		v := storage.VolumeInfo{
			Id:               needle.VolumeId(i + 1),
			Size:             1 << 20,
			Collection:       "c",
			ModifiedAtSecond: time.Now().Unix(),
			Version:          needle.GetCurrentVersion(),
			ReplicaPlacement: &super_block.ReplicaPlacement{},
			Ttl:              needle.EMPTY_TTL,
		}
		dn.UpdateVolumes([]storage.VolumeInfo{v})
		topo.RegisterVolumeLayout(v, dn)
	}

	done := make(chan struct{})
	go func() {
		topo.Vacuum(dialOption, 0.3, 10, 1, 0, "c", 0, false, 0)
		close(done)
	}()

	deadline := time.After(15 * time.Second)
	var winner *fakeVacuumServer
	for winner == nil {
		select {
		case <-fake1.entered:
			winner = fake1
		case <-fake2.entered:
			winner = fake2
		case <-deadline:
			t.Fatal("no volume reached the compact phase")
		}
	}

	// while the first compact is gated, the rack cap must keep the second
	// volume from starting one
	time.Sleep(300 * time.Millisecond)
	if got := tracker.maxInFlight(); got != 1 {
		t.Fatalf("in-flight compacts = %d, want the rack cap to hold it at 1", got)
	}

	close(fake1.compactGate)
	close(fake2.compactGate)

	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("vacuum did not finish after the gates opened")
	}
	for _, fake := range []*fakeVacuumServer{fake1, fake2} {
		fake.mu.Lock()
		n := len(fake.committed)
		fake.mu.Unlock()
		if n != 1 {
			t.Fatalf("committed volumes = %d, want 1", n)
		}
	}
}

// Racks that share a name in different data centers are independent: a per
// rack cap must not serialize volumes sitting in dc1/rack1 and dc2/rack1.
func TestVacuumRackLimitScopesRacksByDataCenter(t *testing.T) {
	tracker := &compactTracker{}
	newFake := func(vid uint32) *fakeVacuumServer {
		return &fakeVacuumServer{
			checks:         map[uint32]*volume_server_pb.VacuumVolumeCheckResponse{vid: {GarbageRatio: 0.9}},
			entered:        make(chan string, 1),
			compactGate:    make(chan struct{}),
			compactTracker: tracker,
		}
	}
	fake1, fake2 := newFake(1), newFake(2)
	port1, dialOption := startFakeVolumeServer(t, fake1)
	port2, _ := startFakeVolumeServer(t, fake2)

	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	dns := []*DataNode{
		topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
			GetOrCreateDataNode("127.0.0.1", 8080, port1, "127.0.0.1", "dn-1", map[string]uint32{"": 10}),
		topo.GetOrCreateDataCenter("dc2").GetOrCreateRack("rack1").
			GetOrCreateDataNode("127.0.0.1", 8081, port2, "127.0.0.1", "dn-2", map[string]uint32{"": 10}),
	}
	for i, dn := range dns {
		v := storage.VolumeInfo{
			Id:               needle.VolumeId(i + 1),
			Size:             1 << 20,
			Collection:       "c",
			ModifiedAtSecond: time.Now().Unix(),
			Version:          needle.GetCurrentVersion(),
			ReplicaPlacement: &super_block.ReplicaPlacement{},
			Ttl:              needle.EMPTY_TTL,
		}
		dn.UpdateVolumes([]storage.VolumeInfo{v})
		topo.RegisterVolumeLayout(v, dn)
	}

	done := make(chan struct{})
	go func() {
		topo.Vacuum(dialOption, 0.3, 10, 1, 0, "c", 0, false, 0)
		close(done)
	}()

	// both volumes sit in different racks, so both compacts start while the
	// gates stay closed
	deadline := time.After(15 * time.Second)
	for _, fake := range []*fakeVacuumServer{fake1, fake2} {
		select {
		case <-fake.entered:
		case <-deadline:
			t.Fatal("a volume in an independent rack never reached the compact phase")
		}
	}

	close(fake1.compactGate)
	close(fake2.compactGate)

	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("vacuum did not finish after the gates opened")
	}
}

// A data node that unregisters while its volume is still compacting must not
// crash the sweep when the quota is credited back: the rack key was captured
// before the RPCs ran.
func TestVacuumRackLimitSurvivesUnregister(t *testing.T) {
	fake := &fakeVacuumServer{
		checks:         map[uint32]*volume_server_pb.VacuumVolumeCheckResponse{1: {GarbageRatio: 0.9}},
		entered:        make(chan string, 1),
		compactGate:    make(chan struct{}),
		compactTracker: &compactTracker{},
	}
	grpcPort, dialOption := startFakeVolumeServer(t, fake)

	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	dn := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, grpcPort, "127.0.0.1", "dn-1", map[string]uint32{"": 10})
	v := storage.VolumeInfo{
		Id:               needle.VolumeId(1),
		Size:             1 << 20,
		Collection:       "c",
		ModifiedAtSecond: time.Now().Unix(),
		Version:          needle.GetCurrentVersion(),
		ReplicaPlacement: &super_block.ReplicaPlacement{},
		Ttl:              needle.EMPTY_TTL,
	}
	dn.UpdateVolumes([]storage.VolumeInfo{v})
	topo.RegisterVolumeLayout(v, dn)

	done := make(chan struct{})
	go func() {
		topo.Vacuum(dialOption, 0.3, 1, 1, 0, "c", 0, false, 0)
		close(done)
	}()

	select {
	case <-fake.entered:
	case <-time.After(15 * time.Second):
		t.Fatal("volume never reached the compact phase")
	}

	topo.UnRegisterDataNode(dn)
	close(fake.compactGate)

	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("vacuum did not finish after the data node unregistered")
	}
}
