package shell

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

func tierUploadTopo(nodes map[string]*master_pb.VolumeInformationMessage) *master_pb.TopologyInfo {
	var dns []*master_pb.DataNodeInfo
	for _, id := range []string{"n1", "n2", "n3"} {
		vi, found := nodes[id]
		if !found {
			continue
		}
		dns = append(dns, &master_pb.DataNodeInfo{
			Id:        id,
			DiskInfos: map[string]*master_pb.DiskInfo{"": {VolumeInfos: []*master_pb.VolumeInformationMessage{vi}}},
		})
	}
	return &master_pb.TopologyInfo{
		DataCenterInfos: []*master_pb.DataCenterInfo{{
			RackInfos: []*master_pb.RackInfo{{DataNodeInfos: dns}},
		}},
	}
}

// A replica that is already tiered must become the upload source, so a rerun
// after a partial failure reuses its remote object instead of uploading a
// second copy under a new key.
func TestCollectVolumeTierUploadLocationsPrefersTieredReplica(t *testing.T) {
	topo := tierUploadTopo(map[string]*master_pb.VolumeInformationMessage{
		"n1": {Id: 1, Collection: "c"},
		"n2": {Id: 1, Collection: "c", RemoteStorageName: "s3.default", RemoteStorageKey: "some-key"},
		"n3": {Id: 1, Collection: "c"},
	})
	locations, _, _ := collectVolumeTierUploadLocations(topo, needle.VolumeId(1), "c", io.Discard)
	if len(locations) != 3 {
		t.Fatalf("want 3 locations, got %d", len(locations))
	}
	if locations[0].Url != "n2" {
		t.Fatalf("want tiered replica n2 first, got %s", locations[0].Url)
	}
}

func TestCollectVolumeTierUploadLocationsFiltersCollection(t *testing.T) {
	topo := tierUploadTopo(map[string]*master_pb.VolumeInformationMessage{
		"n1": {Id: 1, Collection: "c"},
		"n2": {Id: 1, Collection: "other"},
	})
	if locations, _, _ := collectVolumeTierUploadLocations(topo, needle.VolumeId(1), "c", io.Discard); len(locations) != 1 || locations[0].Url != "n1" {
		t.Fatalf("want only n1, got %+v", locations)
	}
}

// A failed upload must not reopen a replica that was read-only before it.
func TestCollectVolumeTierUploadLocationsReportsReadOnly(t *testing.T) {
	topo := tierUploadTopo(map[string]*master_pb.VolumeInformationMessage{
		"n1": {Id: 1, Collection: "c"},
		"n2": {Id: 1, Collection: "c", ReadOnly: true},
	})
	locations, readOnly, _ := collectVolumeTierUploadLocations(topo, needle.VolumeId(1), "c", io.Discard)
	if len(locations) != 2 {
		t.Fatalf("want 2 locations, got %d", len(locations))
	}
	if readOnly["n1"] || !readOnly["n2"] {
		t.Fatalf("want only n2 read-only, got %v", readOnly)
	}
}

// An unset -disk must not become an hdd-only filter: flag.String always
// returns a non-nil pointer and ToDiskType("") is the hdd type.
func TestTierUploadDiskTypeEmptyMeansAnyDisk(t *testing.T) {
	if got := tierUploadDiskType(""); got != nil {
		t.Fatalf("want nil disk filter for empty -disk, got %v", *got)
	}
}

func TestTierUploadDiskType(t *testing.T) {
	for disk, want := range map[string]types.DiskType{
		"hdd":     types.HardDriveType,
		"ssd":     types.SsdType,
		"nvme":    types.NvmeType,
		"archive": types.DiskType("archive"),
	} {
		got := tierUploadDiskType(disk)
		if got == nil || *got != want {
			t.Fatalf("tierUploadDiskType(%q) = %v, want %q", disk, got, want)
		}
	}
}

// The destination check must accept exactly the names the volume server can
// resolve: every "type.id" pair plus the bare type alias for id "default".
func TestTierUploadBackendNames(t *testing.T) {
	backends := []*master_pb.StorageBackend{
		{Type: "s3", Id: "default"},
		{Type: "s3", Id: "telegram"},
		{Type: "azure", Id: "archive"},
		nil,
		{Type: "", Id: "broken"},
	}
	names := tierUploadBackendNames(backends)
	for _, want := range []string{"s3.default", "s3", "s3.telegram", "azure.archive"} {
		if !names[want] {
			t.Fatalf("want backend name %q accepted, got %v", want, names)
		}
	}
	for _, unwanted := range []string{"azure", "s3.", "telegram", "broken.x"} {
		if names[unwanted] {
			t.Fatalf("backend name %q must not be accepted, got %v", unwanted, names)
		}
	}
}

func TestCollectVolumeIdsForTierUpload(t *testing.T) {
	const limitMb = 100
	const full = 99 << 20
	now := time.Now().Unix()
	day := int64(24 * 60 * 60)
	volume := func(id uint32, age int64) *master_pb.VolumeInformationMessage {
		return &master_pb.VolumeInformationMessage{Id: id, Size: full, ModifiedAtSecond: now - age}
	}
	disk := func(free int64, volumes ...*master_pb.VolumeInformationMessage) *master_pb.DiskInfo {
		return &master_pb.DiskInfo{FreeVolumeCount: free, VolumeInfos: volumes}
	}

	small := volume(3, 9*day)
	small.Size = 10 << 20
	otherCollection := volume(4, 9*day)
	otherCollection.Collection = "other"
	tiered := volume(5, 9*day)
	tiered.RemoteStorageName = "s3.default"
	tieredReplica := volume(6, 4*day)
	tieredReplica.RemoteStorageName = "s3.default"
	ssd := volume(8, 5*day)
	ssd.DiskType = "ssd"

	topo := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		RackInfos: []*master_pb.RackInfo{{DataNodeInfos: []*master_pb.DataNodeInfo{
			// Below -minFreeSpace: max is reported as the used slots.
			{Id: "full", DiskInfos: map[string]*master_pb.DiskInfo{
				"":    disk(0, volume(1, 2*day), volume(2, 3*day), small, otherCollection, tiered, tieredReplica, volume(7, 9*day)),
				"ssd": disk(0, ssd),
			}},
			{Id: "roomy", DiskInfos: map[string]*master_pb.DiskInfo{
				"": disk(50, volume(2, 3*day), volume(6, 4*day), volume(7, 60)),
			}},
		}}},
	}}}

	for _, tc := range []struct {
		name string
		disk string
		want []needle.VolumeId
	}{
		{"any disk", "", []needle.VolumeId{8, 6, 2, 1}},
		{"hdd", "hdd", []needle.VolumeId{6, 2, 1}},
		{"ssd", "ssd", []needle.VolumeId{8}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := collectVolumeIdsForTierUpload(topo, limitMb, tierUploadDiskType(tc.disk), "", 95, 24*time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("selected %v, want %v", got, tc.want)
			}
		})
	}
}

func TestRunTierUploadPlanOnePerSourceServer(t *testing.T) {
	sources := map[needle.VolumeId]string{1: "a", 2: "a", 3: "b", 4: "c", 5: "a", 6: "b"}
	vids := []needle.VolumeId{1, 2, 3, 4, 5, 6}
	for _, maxParallelization := range []int{1, 2, 5} {
		want := min(maxParallelization, 3)
		var mu sync.Mutex
		running := make(map[string]int)
		total, peak := 0, 0
		var started []needle.VolumeId
		firstGroup := make(chan struct{})
		err := runTierUploadPlan(vids, slices.Clone[[]needle.VolumeId], sources, maxParallelization, func(vid needle.VolumeId) error {
			mu.Lock()
			started = append(started, vid)
			running[sources[vid]]++
			total++
			peak = max(peak, total)
			if running[sources[vid]] > 1 {
				t.Errorf("two uploads from %s at once", sources[vid])
			}
			if len(started) == want {
				close(firstGroup)
			}
			mu.Unlock()
			select {
			case <-firstGroup:
			case <-time.After(5 * time.Second):
				t.Errorf("parallel %d: volume %d waited for %d uploads to start", maxParallelization, vid, want)
			}
			time.Sleep(10 * time.Millisecond)
			mu.Lock()
			running[sources[vid]]--
			total--
			mu.Unlock()
			if vid == 4 {
				return io.ErrUnexpectedEOF
			}
			return nil
		})
		if err == nil || !strings.Contains(err.Error(), "volume 4") {
			t.Errorf("parallel %d: want the volume 4 error, got %v", maxParallelization, err)
		}
		if len(started) != len(vids) {
			t.Errorf("parallel %d: started %v", maxParallelization, started)
		}
		if peak != want {
			t.Errorf("parallel %d: peak %d uploads at once, want %d", maxParallelization, peak, want)
		}
		if maxParallelization == 1 && !slices.Equal(started, vids) {
			t.Errorf("sequential order %v, want %v", started, vids)
		}
	}
}

func TestTierUploadSourcesPrefersTieredReplica(t *testing.T) {
	topo := tierUploadTopo(map[string]*master_pb.VolumeInformationMessage{
		"n1": {Id: 1},
		"n2": {Id: 1, RemoteStorageName: "s3.default"},
		"n3": {Id: 1, RemoteStorageName: "s3.default"},
	})
	if got := tierUploadSources(topo)[1]; got != "n2" {
		t.Fatalf("source %q, want n2", got)
	}
	topo = tierUploadTopo(map[string]*master_pb.VolumeInformationMessage{"n2": {Id: 1}, "n3": {Id: 1}})
	if got := tierUploadSources(topo)[1]; got != "n2" {
		t.Fatalf("source %q, want n2", got)
	}
}

func TestTierUploadSourceIgnoresListingOrder(t *testing.T) {
	for _, order := range [][]string{{"n1", "n2", "n3"}, {"n3", "n2", "n1"}, {"n2", "n3", "n1"}} {
		var dns []*master_pb.DataNodeInfo
		for _, id := range order {
			vi := &master_pb.VolumeInformationMessage{Id: 1}
			if id != "n1" {
				vi.RemoteStorageName = "s3.default"
			}
			dns = append(dns, &master_pb.DataNodeInfo{Id: id, DiskInfos: map[string]*master_pb.DiskInfo{"": {VolumeInfos: []*master_pb.VolumeInformationMessage{vi}}}})
		}
		topo := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{RackInfos: []*master_pb.RackInfo{{DataNodeInfos: dns}}}}}
		locations, _, _ := collectVolumeTierUploadLocations(topo, 1, "", io.Discard)
		if got := tierUploadSources(topo)[1]; got != "n2" || locations[0].Url != got {
			t.Fatalf("listing %v: planned %q, uploads from %q, want n2", order, got, locations[0].Url)
		}
	}
}

// tierUploadVolumeServer keeps the marks of one replica the way Store does.
type tierUploadVolumeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	mu                             sync.Mutex
	frozen, savedReadOnly, offline bool
	copies                         int
	markDuringUpload               bool
	tiered                         bool
	index                          []byte
	damaged                        []uint64
	reads                          int // of all of the data
	failedStatus                   int // how many of the next status requests fail
	uploads, replaced              int // the volume was uploaded, and copied from another replica
	// what the master lists until the next heartbeat
	listedWritable, listedFrozen bool
}

func (s *tierUploadVolumeServer) ReadVolumeFileStatus(context.Context, *volume_server_pb.ReadVolumeFileStatusRequest) (*volume_server_pb.ReadVolumeFileStatusResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failedStatus > 0 {
		s.failedStatus--
		return nil, status.Error(codes.Unavailable, "try again")
	}
	info := &volume_server_pb.VolumeInfo{ReadOnly: s.savedReadOnly}
	if s.tiered {
		info.Files = []*volume_server_pb.RemoteFile{{Key: "object"}}
	}
	return &volume_server_pb.ReadVolumeFileStatusResponse{VolumeInfo: info}, nil
}

func (s *tierUploadVolumeServer) VolumeMarkReadonly(_ context.Context, req *volume_server_pb.VolumeMarkReadonlyRequest) (*volume_server_pb.VolumeMarkReadonlyResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !req.CanDelete || req.Persist {
		s.frozen = !req.CanDelete
	}
	s.savedReadOnly = s.savedReadOnly || req.Persist
	s.listedWritable, s.listedFrozen = false, true // even for a can-delete mark
	return &volume_server_pb.VolumeMarkReadonlyResponse{}, nil
}

func (s *tierUploadVolumeServer) VolumeMarkWritable(context.Context, *volume_server_pb.VolumeMarkWritableRequest) (*volume_server_pb.VolumeMarkWritableResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.frozen, s.savedReadOnly = false, false
	s.listedWritable, s.listedFrozen = true, false
	return &volume_server_pb.VolumeMarkWritableResponse{}, nil
}

func (s *tierUploadVolumeServer) VolumeUnmount(context.Context, *volume_server_pb.VolumeUnmountRequest) (*volume_server_pb.VolumeUnmountResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.offline = true
	return &volume_server_pb.VolumeUnmountResponse{}, nil
}

// VolumeMount loads a tiered volume, which accepts deletes whatever is saved,
// and a local one as saved.
func (s *tierUploadVolumeServer) VolumeMount(context.Context, *volume_server_pb.VolumeMountRequest) (*volume_server_pb.VolumeMountResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.offline, s.frozen = false, s.savedReadOnly && !s.tiered
	s.listedFrozen = s.frozen
	return &volume_server_pb.VolumeMountResponse{}, nil
}

// VolumeTierMoveDatToRemote thaws only a single copy, and only when it uploads.
func (s *tierUploadVolumeServer) VolumeTierMoveDatToRemote(*volume_server_pb.VolumeTierMoveDatToRemoteRequest, volume_server_pb.VolumeServer_VolumeTierMoveDatToRemoteServer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.tiered && s.copies == 1 {
		s.frozen = false
	}
	if !s.tiered {
		s.uploads++
	}
	s.tiered = true
	s.savedReadOnly = s.savedReadOnly || s.markDuringUpload
	return nil
}

func (s *tierUploadVolumeServer) VolumeStatus(context.Context, *volume_server_pb.VolumeStatusRequest) (*volume_server_pb.VolumeStatusResponse, error) {
	return &volume_server_pb.VolumeStatusResponse{}, nil
}

func (s *tierUploadVolumeServer) CopyFile(req *volume_server_pb.CopyFileRequest, stream volume_server_pb.VolumeServer_CopyFileServer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if req.Ext != ".idx" {
		return fmt.Errorf("unexpected copy of the %s", req.Ext)
	}
	return stream.Send(&volume_server_pb.CopyFileResponse{FileContent: s.index})
}

func (s *tierUploadVolumeServer) ScrubVolume(_ context.Context, req *volume_server_pb.ScrubVolumeRequest) (*volume_server_pb.ScrubVolumeResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads++
	resp := &volume_server_pb.ScrubVolumeResponse{TotalFiles: uint64(len(s.index) / types.NeedleMapEntrySize)}
	for _, id := range s.damaged {
		resp.BrokenNeedles = append(resp.BrokenNeedles, &volume_server_pb.BrokenNeedle{VolumeId: req.VolumeIds[0], NeedleId: id})
	}
	return resp, nil
}

// ReadNeedleMeta answers as if each record was appended as many ns after the epoch as
// it is bytes into the .dat.
func (s *tierUploadVolumeServer) ReadNeedleMeta(_ context.Context, req *volume_server_pb.ReadNeedleMetaRequest) (*volume_server_pb.ReadNeedleMetaResponse, error) {
	return &volume_server_pb.ReadNeedleMetaResponse{AppendAtNs: uint64(req.Offset)}, nil
}

// tierUploadIndex has a row for each needle, and one that deletes it for a negative id.
func tierUploadIndex(ids ...int) (index []byte) {
	for i, id := range ids {
		size := types.Size(100)
		if id < 0 {
			id, size = -id, types.TombstoneFileSize
		}
		index = append(index, needle_map.ToBytes(types.NeedleId(id), types.ToOffset(int64(8+128*i)), size)...)
	}
	return index
}

func (s *tierUploadVolumeServer) VolumeCopy(*volume_server_pb.VolumeCopyRequest, volume_server_pb.VolumeServer_VolumeCopyServer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.frozen, s.listedFrozen, s.tiered = false, false, true
	s.replaced++
	return nil
}

func TestTierUploadLetsEveryReplicaAcceptDeletes(t *testing.T) {
	for _, tc := range []struct {
		name          string
		replicas      int
		placement     uint32
		tiered        bool
		savedReadOnly bool
		markedLater   bool
		keepLocal     bool
	}{
		{"two replicas", 2, 10, false, false, false, false},
		{"one replica is missing", 1, 10, false, false, false, false},
		{"a saved read-only mark is kept", 2, 10, false, true, false, false},
		{"a read-only mark saved during the upload is kept", 2, 10, false, false, true, false},
		{"a single copy", 1, 0, false, false, false, false},
		{"a single copy that is already tiered", 1, 0, true, false, false, false},
		{"two replicas keeping the local .dat", 2, 10, false, false, false, true},
		{"a saved read-only mark is kept with the local .dat", 2, 10, false, true, false, true},
		{"a single copy keeping the local .dat", 1, 0, false, false, false, true},
		{"a tiered single copy keeping the local .dat", 1, 0, true, false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var servers []*tierUploadVolumeServer
			var nodes []*master_pb.DataNodeInfo
			for range tc.replicas {
				server := &tierUploadVolumeServer{frozen: tc.savedReadOnly, savedReadOnly: tc.savedReadOnly, tiered: tc.tiered, copies: 1 + int(tc.placement/10), index: tierUploadIndex(1, 2)}
				node := startConfigureReplicationTestVolumeServer(t, server, 7)
				node.DiskInfos[""].VolumeInfos[0].ReplicaPlacement = tc.placement
				servers, nodes = append(servers, server), append(nodes, node)
			}
			if tc.markedLater {
				source := slices.IndexFunc(nodes, func(n *master_pb.DataNodeInfo) bool {
					return !slices.ContainsFunc(nodes, func(o *master_pb.DataNodeInfo) bool { return o.Id < n.Id })
				})
				servers[source].markDuringUpload = true
			}
			_, topology := configureReplicationTestEnv(nodes...)
			master := &fsckIndexMaster{topology: topology}
			master.leader = startFakeDiscoveryMaster(t, master)
			env, cancel := discoveryEnv(master.leader, 3*time.Second)
			defer cancel()

			if err := doVolumeTierUpload(env, io.Discard, "", 7, "", "s3.default", tc.keepLocal, 0); err != nil {
				t.Fatal(err)
			}
			if tc.replicas > 1 && !slices.ContainsFunc(servers, func(s *tierUploadVolumeServer) bool { return !s.listedWritable }) {
				t.Errorf("the master sees every replica writable")
			}
			for i, server := range servers {
				// only a mark saved on a replica that stays local goes on refusing them
				refuses := tc.savedReadOnly && !server.tiered
				if server.frozen != refuses || server.offline {
					t.Errorf("replica %d: refuses deletes %v, want %v, offline %v", i, server.frozen, refuses, server.offline)
				}
				if server.copies == 1 && server.listedWritable {
					t.Errorf("replica %d: the master hands out a tiered volume for writes", i)
				}
				if server.copies > 1 && server.listedFrozen != refuses {
					t.Errorf("replica %d: the master lists it as refusing deletes", i)
				}
				want := tc.savedReadOnly || server.markDuringUpload
				if server.savedReadOnly != want {
					t.Errorf("replica %d: saved read-only mark %v, want %v", i, server.savedReadOnly, want)
				}
			}
		})
	}
}

// The upload puts the files of one replica in the place of those of the others.
func TestTierUploadKeepsWhatOnlyOneReplicaHas(t *testing.T) {
	const tiered, fullDisk, readOnly = "tiered", "on a full disk", "read-only"
	for _, tc := range []struct {
		name          string
		first, second []int  // the indexes; a negative id is a delete
		state         string // of the first replica if it is tiered, of the second otherwise
		keepLocal     bool
		uploadsFrom   int // -1 for an upload that is refused
	}{
		{"the same needles", []int{1, 2}, []int{2, 1}, "", false, 0},
		{"the first lacks a needle", []int{1}, []int{1, 2}, "", false, -1},
		{"the second lacks a needle", []int{1, 2}, []int{1}, "", false, -1},
		{"the first missed a delete", []int{1, 2}, []int{1, 2, -2}, "", false, 1},
		{"each keeps its .dat", []int{1}, []int{1, 2}, "", true, 0},
		{"nothing is left", []int{1, -1}, []int{1, -1}, "", false, 0},
		{"the first missed the last delete", []int{1}, []int{1, -1}, "", false, 1},
		{"the first is tiered", []int{1, 2}, []int{1, 2}, tiered, false, 0},
		{"the first is tiered and lacks a needle", []int{1}, []int{1, 2}, tiered, false, -1},
		{"the first is tiered and missed a delete", []int{1, 2}, []int{1, 2, -2}, tiered, false, -1},
		{"the first is tiered and missed the last delete", []int{1}, []int{1, -1}, tiered, false, -1},
		{"they differ on a full disk", []int{1, 2}, []int{1}, fullDisk, false, -1},
		{"they differ, and one is read-only", []int{1, 2}, []int{1}, readOnly, false, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			servers := []*tierUploadVolumeServer{{copies: 2}, {copies: 2}}
			var nodes []*master_pb.DataNodeInfo
			for _, server := range servers {
				nodes = append(nodes, startConfigureReplicationTestVolumeServer(t, server, 7))
			}
			if nodes[1].Id < nodes[0].Id {
				slices.Reverse(servers)
				slices.Reverse(nodes)
			}
			first, second := nodes[0].DiskInfos[""].VolumeInfos[0], nodes[1].DiskInfos[""].VolumeInfos[0]
			first.ReplicaPlacement, second.ReplicaPlacement = 10, 10
			servers[0].index, servers[1].index = tierUploadIndex(tc.first...), tierUploadIndex(tc.second...)
			switch tc.state {
			case tiered:
				servers[0].tiered = true
				first.RemoteStorageName, first.ReadOnly, first.ReadOnlyCanDelete = "s3.default", true, true
			case fullDisk:
				second.ReadOnly, second.ReadOnlyCanDelete = true, true
			case readOnly:
				servers[1].frozen, servers[1].savedReadOnly = true, true
				second.ReadOnly = true
			}
			_, topology := configureReplicationTestEnv(nodes...)
			master := &fsckIndexMaster{topology: topology}
			master.leader = startFakeDiscoveryMaster(t, master)
			env, cancel := discoveryEnv(master.leader, 3*time.Second)
			defer cancel()

			err := doVolumeTierUpload(env, io.Discard, "", 7, "", "s3.default", tc.keepLocal, 0)
			if (err == nil) != (tc.uploadsFrom >= 0) {
				t.Errorf("error %v, want one: %v", err, tc.uploadsFrom < 0)
			}
			if err != nil && !strings.Contains(err.Error(), "volume.check.disk -volumeId 7") {
				t.Errorf("the error does not tell what to do: %v", err)
			}
			if (tc.state == tiered || tc.state == fullDisk) && servers[0].listedWritable && servers[1].listedWritable {
				t.Errorf("the master sees every replica writable")
			}
			for i, server := range servers {
				if uploads := i == tc.uploadsFrom && tc.state != tiered; server.uploads > 0 != uploads {
					t.Errorf("replica %d: %d uploads, want them from replica %d", i, server.uploads, tc.uploadsFrom)
				}
				if replaced := tc.uploadsFrom >= 0 && i != tc.uploadsFrom && !tc.keepLocal; server.replaced > 0 != replaced {
					t.Errorf("replica %d: its files are replaced: %v, want %v", i, !replaced, replaced)
				}
				if refused := tc.state == readOnly && i == 1; server.frozen != refused {
					t.Errorf("replica %d refuses deletes afterwards: %v, and before: %v", i, server.frozen, refused)
				}
			}
		})
	}
}

// The upload gives up the data of the other replicas. A needle that is damaged on the one
// that is uploaded must not be intact on another one.
func TestTierUploadTakesTheIntactReplica(t *testing.T) {
	for _, tc := range []struct {
		name          string
		first, second []uint64 // the needles that are damaged
		tiered        int      // how many replicas are, by an earlier upload
		keepLocal     bool
		uploadsFrom   int // -1 for an upload that is refused
		reads         int
	}{
		{"both are intact", nil, nil, 0, false, 0, 1},
		{"the first is damaged", []uint64{1, 2}, nil, 0, false, 1, 2},
		{"the second is damaged", nil, []uint64{1}, 0, false, 0, 1},
		{"the same needle is damaged on both", []uint64{1}, []uint64{1}, 0, false, 0, 2},
		{"each has one that is intact on the other", []uint64{1}, []uint64{2}, 0, false, -1, 2},
		{"the first is tiered", nil, []uint64{1}, 1, false, 0, 1},
		{"the first is tiered and damaged", []uint64{1}, nil, 1, false, -1, 2},
		{"both are tiered", []uint64{1}, []uint64{1}, 2, false, 0, 0},
		{"each keeps its .dat", []uint64{1}, nil, 0, true, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			servers := []*tierUploadVolumeServer{{copies: 2}, {copies: 2}}
			var nodes []*master_pb.DataNodeInfo
			for _, server := range servers {
				server.index = tierUploadIndex(1, 2, 3)
				node := startConfigureReplicationTestVolumeServer(t, server, 7)
				node.DiskInfos[""].VolumeInfos[0].ReplicaPlacement = 10
				nodes = append(nodes, node)
			}
			if nodes[1].Id < nodes[0].Id {
				slices.Reverse(servers)
				slices.Reverse(nodes)
			}
			servers[0].damaged, servers[1].damaged = tc.first, tc.second
			for i := range tc.tiered {
				servers[i].tiered = true
				volume := nodes[i].DiskInfos[""].VolumeInfos[0]
				volume.RemoteStorageName, volume.ReadOnly, volume.ReadOnlyCanDelete = "s3.default", true, true
			}
			_, topology := configureReplicationTestEnv(nodes...)
			master := &fsckIndexMaster{topology: topology}
			master.leader = startFakeDiscoveryMaster(t, master)
			env, cancel := discoveryEnv(master.leader, 3*time.Second)
			defer cancel()

			err := doVolumeTierUpload(env, io.Discard, "", 7, "", "s3.default", tc.keepLocal, 0)
			if (err == nil) != (tc.uploadsFrom >= 0) {
				t.Errorf("error %v, want one: %v", err, tc.uploadsFrom < 0)
			}
			if err != nil && !strings.Contains(err.Error(), "volume.scrub -volumeId 7 -repair") {
				t.Errorf("the error does not tell what to do: %v", err)
			}
			if reads := servers[0].reads + servers[1].reads; reads != tc.reads {
				t.Errorf("the data was read %d times, want %d", reads, tc.reads)
			}
			for i, server := range servers {
				if uploads := i == tc.uploadsFrom && tc.tiered == 0; server.uploads > 0 != uploads {
					t.Errorf("replica %d: %d uploads, want them from replica %d", i, server.uploads, tc.uploadsFrom)
				}
				if server.frozen {
					t.Errorf("replica %d refuses deletes afterwards", i)
				}
			}
		})
	}
}

// Without an answer it is not known whether the replica was uploaded already, and so
// whether its data has to be read.
func TestTierUploadNeedsTheStatusOfTheSource(t *testing.T) {
	servers := []*tierUploadVolumeServer{{copies: 2}, {copies: 2}}
	var nodes []*master_pb.DataNodeInfo
	for _, server := range servers {
		server.index = tierUploadIndex(1, 2, 3)
		server.damaged = []uint64{1}
		server.failedStatus = 1
		nodes = append(nodes, startConfigureReplicationTestVolumeServer(t, server, 7))
	}
	_, topology := configureReplicationTestEnv(nodes...)
	master := &fsckIndexMaster{topology: topology}
	master.leader = startFakeDiscoveryMaster(t, master)
	env, cancel := discoveryEnv(master.leader, 3*time.Second)
	defer cancel()

	if err := doVolumeTierUpload(env, io.Discard, "", 7, "", "s3.default", false, 0); err == nil || !strings.Contains(err.Error(), "try again") {
		t.Errorf("the upload does not fail with the status of the source: %v", err)
	}
	for i, server := range servers {
		if server.uploads > 0 || server.replaced > 0 || server.frozen {
			t.Errorf("replica %d: %d uploads, replaced %d times, refuses deletes: %v", i, server.uploads, server.replaced, server.frozen)
		}
	}
}

func TestFilterTierUploadByDiskUsage(t *testing.T) {
	volume := func(id uint32, diskId uint32, size uint64) *master_pb.VolumeInformationMessage {
		return &master_pb.VolumeInformationMessage{Id: id, DiskId: diskId, Size: size}
	}
	tiered := func(id uint32) *master_pb.VolumeInformationMessage {
		v := volume(id, 0, 500)
		v.RemoteStorageName = "s3.default"
		return v
	}
	topo := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		RackInfos: []*master_pb.RackInfo{{DataNodeInfos: []*master_pb.DataNodeInfo{
			// disk 0 needs 95 bytes freed to get below 855; disk 1 is roomy
			{Id: "a", DiskInfos: map[string]*master_pb.DiskInfo{"": {
				VolumeInfos:          []*master_pb.VolumeInformationMessage{volume(1, 0, 100), volume(2, 0, 100), volume(3, 0, 100), volume(4, 1, 100), volume(7, 1, 100), volume(8, 1, 100)},
				DiskTotalBytesByDisk: map[uint32]uint64{0: 1000, 1: 1000},
				DiskFreeBytesByDisk:  map[uint32]uint64{0: 50, 1: 900},
			}}},
			// needs 145 bytes freed; the tiered replicas free nothing, but
			// their unfinished uploads are kept
			{Id: "c", DiskInfos: map[string]*master_pb.DiskInfo{"": {
				VolumeInfos:    []*master_pb.VolumeInformationMessage{volume(2, 0, 100), volume(6, 0, 100), tiered(7), tiered(8)},
				DiskTotalBytes: 1000,
			}}},
			// reports no disk bytes
			{Id: "old", DiskInfos: map[string]*master_pb.DiskInfo{"": {
				VolumeInfos: []*master_pb.VolumeInformationMessage{volume(5, 0, 100)},
			}}},
		}}},
	}}}

	got := filterTierUploadByDiskUsage(topo, []needle.VolumeId{4, 7, 1, 2, 3, 6, 5, 8}, 90)
	if want := []needle.VolumeId{7, 8, 1, 2, 6}; !slices.Equal(got, want) {
		t.Fatalf("selected %v, want %v", got, want)
	}
	if got := filterTierUploadByDiskUsage(topo, []needle.VolumeId{4, 7, 1, 2, 3, 6, 5, 8}, 99); !slices.Equal(got, []needle.VolumeId{7, 8, 2}) {
		t.Fatalf("at 99%%: selected %v, want [7 8 2]", got)
	}
}

func TestFilterTierUploadByDiskUsageAtTheMark(t *testing.T) {
	for _, tc := range []struct {
		total, free uint64
		percent     int
		want        bool
	}{
		{102400000000, 45056000000, 56, true},
		{102400000000, 45056000000, 57, false},
		{200_000_000_000_000_000, 10_000_000_000_000_000, 56, true},
		{200_000_000_000_000_000, 10_000_000_000_000_000, 96, false},
	} {
		topo := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
			RackInfos: []*master_pb.RackInfo{{DataNodeInfos: []*master_pb.DataNodeInfo{
				{Id: "a", DiskInfos: map[string]*master_pb.DiskInfo{"": {
					VolumeInfos:    []*master_pb.VolumeInformationMessage{{Id: 1, Size: 100}},
					DiskTotalBytes: tc.total,
					DiskFreeBytes:  tc.free,
				}}},
			}}},
		}}}
		got := filterTierUploadByDiskUsage(topo, []needle.VolumeId{1}, tc.percent)
		if selected := slices.Equal(got, []needle.VolumeId{1}); selected != tc.want {
			t.Errorf("total %d free %d at %d%%: selected %v, want %v", tc.total, tc.free, tc.percent, got, tc.want)
		}
	}
}

func TestFilterTierUploadByDiskUsageCountsUnfinishedUploadsFirst(t *testing.T) {
	tiered := &master_pb.VolumeInformationMessage{Id: 2, Size: 200, RemoteStorageName: "s3.default"}
	topo := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		RackInfos: []*master_pb.RackInfo{{DataNodeInfos: []*master_pb.DataNodeInfo{
			// needs 145 bytes freed, which the unfinished volume 2 alone frees
			{Id: "a", DiskInfos: map[string]*master_pb.DiskInfo{"": {
				VolumeInfos:    []*master_pb.VolumeInformationMessage{{Id: 1, Size: 100}, {Id: 2, Size: 200}},
				DiskTotalBytes: 1000,
			}}},
			{Id: "b", DiskInfos: map[string]*master_pb.DiskInfo{"": {
				VolumeInfos:    []*master_pb.VolumeInformationMessage{tiered},
				DiskTotalBytes: 1000,
				DiskFreeBytes:  1000,
			}}},
		}}},
	}}}
	if got := filterTierUploadByDiskUsage(topo, []needle.VolumeId{1, 2}, 90); !slices.Equal(got, []needle.VolumeId{2}) {
		t.Fatalf("selected %v, want [2]", got)
	}
}

func TestRunTierUploadPlanReplansAfterAFailure(t *testing.T) {
	topo := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		RackInfos: []*master_pb.RackInfo{{DataNodeInfos: []*master_pb.DataNodeInfo{
			// needs 145 bytes freed, which the unfinished volume 3 alone frees
			{Id: "a", DiskInfos: map[string]*master_pb.DiskInfo{"": {
				VolumeInfos:    []*master_pb.VolumeInformationMessage{{Id: 1, Size: 100}, {Id: 2, Size: 100}, {Id: 3, Size: 200}},
				DiskTotalBytes: 1000,
			}}},
			{Id: "b", DiskInfos: map[string]*master_pb.DiskInfo{"": {
				VolumeInfos:    []*master_pb.VolumeInformationMessage{{Id: 3, Size: 200, RemoteStorageName: "s3.default"}},
				DiskTotalBytes: 1000,
				DiskFreeBytes:  1000,
			}}},
		}}},
	}}}
	plan := func(vids []needle.VolumeId) []needle.VolumeId {
		return filterTierUploadByDiskUsage(topo, vids, 90)
	}
	for _, maxParallelization := range []int{1, 2} {
		var mu sync.Mutex
		var uploaded []needle.VolumeId
		err := runTierUploadPlan([]needle.VolumeId{1, 2, 3}, plan, tierUploadSources(topo), maxParallelization, func(vid needle.VolumeId) error {
			mu.Lock()
			defer mu.Unlock()
			uploaded = append(uploaded, vid)
			if vid == 3 {
				return errors.New("copy failed")
			}
			return nil
		})
		if err == nil {
			t.Fatalf("parallel %d: the failed upload is not reported", maxParallelization)
		}
		if want := []needle.VolumeId{3, 1, 2}; !slices.Equal(uploaded, want) {
			t.Fatalf("parallel %d: uploaded %v, want %v", maxParallelization, uploaded, want)
		}
	}
}

func TestFilterTierUploadByDiskUsageSkipsSummedDisks(t *testing.T) {
	topo := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		RackInfos: []*master_pb.RackInfo{{DataNodeInfos: []*master_pb.DataNodeInfo{
			{Id: "a", DiskInfos: map[string]*master_pb.DiskInfo{"": {
				VolumeInfos:    []*master_pb.VolumeInformationMessage{{Id: 1, DiskId: 0, Size: 100}, {Id: 2, DiskId: 1, Size: 100}},
				DiskTotalBytes: 2000,
			}}},
		}}},
	}}}
	if got := filterTierUploadByDiskUsage(topo, []needle.VolumeId{1, 2}, 90); len(got) != 0 {
		t.Fatalf("selected %v from disks reporting only their summed bytes", got)
	}
}

func TestTierUploadRefusesDiskUsageCombinations(t *testing.T) {
	for _, args := range [][]string{
		{"-maxDiskUsagePercent=101"},
		{"-maxDiskUsagePercent=-1"},
		{"-maxDiskUsagePercent=90", "-volumeId=3"},
		{"-maxDiskUsagePercent=90", "-keepLocalDatFile"},
	} {
		if err := (&commandVolumeTierUpload{}).Do(args, nil, io.Discard); err == nil {
			t.Errorf("%v: want an error", args)
		}
	}
}

func TestTierUploadRefusesAnotherSourceThanPlanned(t *testing.T) {
	server := &tierUploadVolumeServer{copies: 1}
	node := startConfigureReplicationTestVolumeServer(t, server, 7)
	_, topology := configureReplicationTestEnv(node)
	master := &fsckIndexMaster{topology: topology}
	master.leader = startFakeDiscoveryMaster(t, master)
	env, cancel := discoveryEnv(master.leader, 3*time.Second)
	defer cancel()

	if err := doVolumeTierUpload(env, io.Discard, "", 7, "elsewhere:8080", "s3.default", false, 0); err == nil {
		t.Fatal("want an error when the volume no longer uploads from the planned server")
	}
	if server.tiered || server.frozen {
		t.Fatalf("tiered %v, frozen %v: nothing should change", server.tiered, server.frozen)
	}
}
