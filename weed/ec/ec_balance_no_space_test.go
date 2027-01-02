package ec

import (
	"context"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding/ecbalancer"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// ecBalanceFakeServer answers the EC-shard RPC subset a balance run drives:
// copy (rejected when full), mount, inventory, unmount, delete. The disk state
// a real server tracks lives in shards; what the planner saw is rebuilt from it
// through FetchTopology, so a landed move is visible to the next plan.
type ecBalanceFakeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer

	mu        sync.Mutex
	shards    map[uint32]map[uint32]bool // vid -> shardId -> present
	full      bool                       // VolumeEcShardsCopy answers "no space left"
	run       int64                      // encode run VolumeEcShardsInfo reports
	stall     bool                       // VolumeEcShardsInfo never answers
	infoErr   error                      // VolumeEcShardsInfo answers this error
	copyCalls int
	sources   []string // SourceDataNode of each VolumeEcShardsCopy
	diskIds   []uint32 // DiskId of each VolumeEcShardsCopy
	diskTypes []string // DiskType of each VolumeEcShardsCopy
	grpcAddr  string
	stop      func()
}

func (f *ecBalanceFakeServer) VolumeEcShardsCopy(ctx context.Context, req *volume_server_pb.VolumeEcShardsCopyRequest) (*volume_server_pb.VolumeEcShardsCopyResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.copyCalls++
	f.sources = append(f.sources, req.SourceDataNode)
	f.diskIds = append(f.diskIds, req.DiskId)
	f.diskTypes = append(f.diskTypes, req.DiskType)
	if f.full {
		return nil, fmt.Errorf("no space left")
	}
	return &volume_server_pb.VolumeEcShardsCopyResponse{}, nil
}

func (f *ecBalanceFakeServer) VolumeEcShardsMount(ctx context.Context, req *volume_server_pb.VolumeEcShardsMountRequest) (*volume_server_pb.VolumeEcShardsMountResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, sid := range req.ShardIds {
		f.shards[req.VolumeId][sid] = true
	}
	return &volume_server_pb.VolumeEcShardsMountResponse{}, nil
}

func (f *ecBalanceFakeServer) VolumeEcShardsInfo(ctx context.Context, req *volume_server_pb.VolumeEcShardsInfoRequest) (*volume_server_pb.VolumeEcShardsInfoResponse, error) {
	f.mu.Lock()
	if f.stall {
		f.mu.Unlock()
		<-ctx.Done()
		return nil, ctx.Err()
	}
	defer f.mu.Unlock()
	if f.infoErr != nil {
		return nil, f.infoErr
	}
	resp := &volume_server_pb.VolumeEcShardsInfoResponse{}
	if f.run != 0 {
		resp.EcShardConfig = &volume_server_pb.EcShardConfig{EncodeTsNs: f.run}
	}
	for sid := range f.shards[req.VolumeId] {
		resp.EcShardInfos = append(resp.EcShardInfos, &volume_server_pb.EcShardInfo{
			VolumeId: req.VolumeId,
			ShardId:  sid,
			Size:     1,
		})
	}
	return resp, nil
}

func (f *ecBalanceFakeServer) VolumeEcShardsUnmount(ctx context.Context, req *volume_server_pb.VolumeEcShardsUnmountRequest) (*volume_server_pb.VolumeEcShardsUnmountResponse, error) {
	return &volume_server_pb.VolumeEcShardsUnmountResponse{}, nil
}

func (f *ecBalanceFakeServer) VolumeEcShardsDelete(ctx context.Context, req *volume_server_pb.VolumeEcShardsDeleteRequest) (*volume_server_pb.VolumeEcShardsDeleteResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, sid := range req.ShardIds {
		delete(f.shards[req.VolumeId], sid)
	}
	return &volume_server_pb.VolumeEcShardsDeleteResponse{}, nil
}

// nodeId returns the "host:httpPort.grpcPort" node id form the cluster uses, so
// ToGrpcAddress resolves to this server's listener.
func (f *ecBalanceFakeServer) nodeId() string {
	host, port, err := net.SplitHostPort(f.grpcAddr)
	if err != nil {
		return f.grpcAddr
	}
	return fmt.Sprintf("%s:1.%s", host, port)
}

func (f *ecBalanceFakeServer) copies() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.copyCalls
}

func (f *ecBalanceFakeServer) copySources() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.sources)
}

func (f *ecBalanceFakeServer) shardCount(vid uint32) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.shards[vid])
}

func startEcBalanceFakeServer(t *testing.T, vid uint32, present ...uint32) *ecBalanceFakeServer {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	f := &ecBalanceFakeServer{
		shards:   map[uint32]map[uint32]bool{vid: {}},
		grpcAddr: listener.Addr().String(),
	}
	for _, sid := range present {
		f.shards[vid][sid] = true
	}

	server := grpc.NewServer()
	volume_server_pb.RegisterVolumeServerServer(server, f)
	go func() { _ = server.Serve(listener) }()
	f.stop = server.Stop
	t.Cleanup(server.Stop)
	return f
}

// fetchEcBalanceTopology builds a FetchTopology that reports the fake servers'
// live shard inventory.
func fetchEcBalanceTopology(servers []*ecBalanceFakeServer) func(delay time.Duration) (*master_pb.TopologyInfo, uint64, error) {
	return func(delay time.Duration) (*master_pb.TopologyInfo, uint64, error) {
		var nodes []*master_pb.DataNodeInfo
		for _, f := range servers {
			di := &master_pb.DiskInfo{Type: string(types.HardDriveType), MaxVolumeCount: 100}
			f.mu.Lock()
			for v, set := range f.shards {
				if len(set) == 0 {
					continue
				}
				si := erasure_coding.NewShardsInfo()
				for sid := range set {
					si.Set(erasure_coding.NewShardInfo(erasure_coding.ShardId(sid), 1))
				}
				di.EcShardInfos = append(di.EcShardInfos, &master_pb.VolumeEcShardInformationMessage{
					Id:          v,
					Collection:  "c1",
					EcIndexBits: si.Bitmap(),
					ShardSizes:  si.SizesInt64(),
					DiskType:    string(types.HardDriveType),
				})
			}
			f.mu.Unlock()
			nodes = append(nodes, &master_pb.DataNodeInfo{
				Id:        f.nodeId(),
				DiskInfos: map[string]*master_pb.DiskInfo{string(types.HardDriveType): di},
			})
		}
		return &master_pb.TopologyInfo{
			DataCenterInfos: []*master_pb.DataCenterInfo{{
				Id: "dc1",
				RackInfos: []*master_pb.RackInfo{{
					Id:            "r1",
					DataNodeInfos: nodes,
				}},
			}},
		}, 0, nil
	}
}

// TestEcBalanceReplanAfterNoSpaceLeft reproduces seaweedfs/seaweedfs#11753:
// the planner works from heartbeat free-slot counts that can disagree with the
// volume server's own check, so a planned target can reject the copy with
// "no space left" mid-run. The balance must re-plan without that node as a
// target rather than fail the whole run.
func TestEcBalanceReplanAfterNoSpaceLeft(t *testing.T) {
	const vid = uint32(1)
	var allShards []uint32
	for sid := 0; sid < erasure_coding.DataShardsCount+erasure_coding.ParityShardsCount; sid++ {
		allShards = append(allShards, uint32(sid))
	}

	full := startEcBalanceFakeServer(t, vid)
	accept := startEcBalanceFakeServer(t, vid)
	source := startEcBalanceFakeServer(t, vid, allShards...)
	full.full = true

	env := &Env{
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		FetchTopology:  fetchEcBalanceTopology([]*ecBalanceFakeServer{source, full, accept}),
	}

	err := EcBalance(env, []string{"c1"}, "", nil, types.HardDriveType, 3, 0, true, nil, nil, nil)
	if err != nil {
		t.Fatalf("balance should re-plan around the full target, got: %v", err)
	}
	if full.copyCalls == 0 {
		t.Fatalf("expected the full server to have rejected at least one copy")
	}
	if got := full.shardCount(vid); got != 0 {
		t.Fatalf("full server should receive no shards, holds %d", got)
	}
	total := source.shardCount(vid) + full.shardCount(vid) + accept.shardCount(vid)
	if total != len(allShards) {
		t.Fatalf("shards lost or duplicated: total %d, want %d", total, len(allShards))
	}
	if source.shardCount(vid) == len(allShards) {
		t.Fatalf("no shards were moved off the source")
	}
}

// TestEcBalanceReplanAfterNoSpaceLeftStaleSnapshot serves the pre-move
// topology on every collection after the first, simulating a master heartbeat
// that lags the landed moves. The re-plan must replay its completed moves onto
// the stale snapshot instead of re-moving shards off the deleted source.
func TestEcBalanceReplanAfterNoSpaceLeftStaleSnapshot(t *testing.T) {
	const vid = uint32(1)
	var allShards []uint32
	for sid := 0; sid < erasure_coding.DataShardsCount+erasure_coding.ParityShardsCount; sid++ {
		allShards = append(allShards, uint32(sid))
	}

	full := startEcBalanceFakeServer(t, vid)
	accept := startEcBalanceFakeServer(t, vid)
	source := startEcBalanceFakeServer(t, vid, allShards...)
	full.full = true

	live := fetchEcBalanceTopology([]*ecBalanceFakeServer{source, full, accept})
	var stale *master_pb.TopologyInfo
	calls := 0
	fetchTopology := func(delay time.Duration) (*master_pb.TopologyInfo, uint64, error) {
		topo, size, err := live(delay)
		if err != nil {
			return nil, 0, err
		}
		calls++
		if stale == nil {
			stale = topo
		}
		if calls > 1 {
			return stale, size, nil
		}
		return topo, size, nil
	}

	env := &Env{
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		FetchTopology:  fetchTopology,
	}

	err := EcBalance(env, []string{"c1"}, "", nil, types.HardDriveType, 3, 0, true, nil, nil, nil)
	if err != nil {
		t.Fatalf("balance should re-plan around the full target, got: %v", err)
	}
	if calls < 2 {
		t.Fatalf("expected a re-plan, topology collected %d time(s)", calls)
	}
	// Each shard lands on the accepting server exactly once; a stale re-plan
	// would copy already-moved shards again.
	if got, want := accept.copyCalls, accept.shardCount(vid); got != want {
		t.Fatalf("accepting server saw %d copies for %d held shards: completed moves were re-planned", got, want)
	}
	total := source.shardCount(vid) + full.shardCount(vid) + accept.shardCount(vid)
	if total != len(allShards) {
		t.Fatalf("shards lost or duplicated: total %d, want %d", total, len(allShards))
	}
}

// A server can have disks of several types. A balance for hdd, the default, is
// to leave its ssd alone: a later balance does not see the shards there.
func TestEcBalanceForHddLeavesTheSsdAlone(t *testing.T) {
	const vid = uint32(1)
	mixed := startEcBalanceFakeServer(t, vid)
	source := startEcBalanceFakeServer(t, vid, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)
	live := fetchEcBalanceTopology([]*ecBalanceFakeServer{source, mixed})
	env := &Env{
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		FetchTopology: func(delay time.Duration) (*master_pb.TopologyInfo, uint64, error) {
			topo, size, err := live(delay)
			disks := topo.DataCenterInfos[0].RackInfos[0].DataNodeInfos[1].DiskInfos
			disks[""].VolumeInfos = []*master_pb.VolumeInformationMessage{{Id: 8}}
			disks["ssd"] = &master_pb.DiskInfo{Type: "ssd", MaxVolumeCount: 100,
				VolumeInfos: []*master_pb.VolumeInformationMessage{{Id: 9, DiskType: "ssd", DiskId: 1}}}
			return topo, size, err
		},
	}

	if err := EcBalance(env, []string{"c1"}, "", nil, types.HardDriveType, 3, 0, true, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	if mixed.copies() == 0 {
		t.Fatal("no shard was moved")
	}
	for i, diskId := range mixed.diskIds {
		if diskId != 0 || mixed.diskTypes[i] != "hdd" {
			t.Errorf("a shard was sent to disk %d, type %q, want the hdd", diskId, mixed.diskTypes[i])
		}
	}
}

// mixedDiskNode is a server with an hdd of hddSlots free ec slots, none when
// negative, and ssdCount ssds.
func mixedDiskNode(id string, hddSlots, ssdCount int) *master_pb.DataNodeInfo {
	dn := &master_pb.DataNodeInfo{Id: id, DiskInfos: map[string]*master_pb.DiskInfo{}}
	if hddSlots >= 0 {
		dn.DiskInfos[""] = &master_pb.DiskInfo{VolumeCount: 1, MaxVolumeCount: 1 + int64(hddSlots/erasure_coding.DataShardsCount),
			VolumeInfos: []*master_pb.VolumeInformationMessage{{Id: 100}}}
	}
	if ssdCount > 0 {
		ssd := &master_pb.DiskInfo{Type: "ssd", VolumeCount: int64(ssdCount), MaxVolumeCount: 100}
		for i := 1; i <= ssdCount; i++ {
			ssd.VolumeInfos = append(ssd.VolumeInfos, &master_pb.VolumeInformationMessage{Id: uint32(100 + i), DiskType: "ssd", DiskId: uint32(i)})
		}
		dn.DiskInfos["ssd"] = ssd
	}
	return dn
}

// The free slots of the hdd are all its own, however many ssds sit beside it.
// A server that seems to have less room than it has leaves the shards clumped.
func TestEcBalanceSpreadsOverHddBesideManySsds(t *testing.T) {
	for _, ssdCount := range []int{0, 1, 3, 9} {
		topo := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{Id: "dc1"}}}
		for i := 1; i <= 4; i++ {
			dn := mixedDiskNode(fmt.Sprintf("dn%d:8080", i), erasure_coding.DataShardsCount, ssdCount)
			if i == 1 {
				dn.DiskInfos[""].MaxVolumeCount += 2
				dn.DiskInfos[""].EcShardInfos = []*master_pb.VolumeEcShardInformationMessage{{Id: 1, Collection: "c1", EcIndexBits: 1<<erasure_coding.TotalShardsCount - 1}}
			}
			topo.DataCenterInfos[0].RackInfos = append(topo.DataCenterInfos[0].RackInfos,
				&master_pb.RackInfo{Id: fmt.Sprintf("r%d", i), DataNodeInfos: []*master_pb.DataNodeInfo{dn}})
		}
		nodes, _ := CollectEcVolumeServersByDc(topo, "", types.HardDriveType)
		ecb := &ecBalancer{ecNodes: nodes, diskType: types.HardDriveType}
		if err := ecb.balance([]string{"c1"}); err != nil {
			t.Fatal(err)
		}
		for _, en := range nodes {
			if got := en.LocalShardIdCount(1); got > erasure_coding.ParityShardsCount {
				t.Errorf("%d ssds: %s holds %d shards, more than the parity", ssdCount, en.Info.Id, got)
			}
		}
	}
}

// An encode can leave its shards on servers without a disk of the target type.
// They are to give shards away, and not to get some of each other.
func TestEcBalanceSendsNothingToServerWithoutTheDiskType(t *testing.T) {
	for _, tc := range []struct {
		from, to types.DiskType
	}{{types.HardDriveType, types.SsdType}, {types.SsdType, types.HardDriveType}} {
		rack := func(id string, nodes ...*master_pb.DataNodeInfo) *master_pb.RackInfo {
			return &master_pb.RackInfo{Id: id, DataNodeInfos: nodes}
		}
		node := func(id string, diskType types.DiskType) *master_pb.DataNodeInfo {
			if diskType == types.SsdType {
				return mixedDiskNode(id, -1, 1)
			}
			return mixedDiskNode(id, 100, 0)
		}
		src1, src2 := node("src1:8080", tc.from), node("src2:8080", tc.from)
		for i, dn := range []*master_pb.DataNodeInfo{src1, src2} {
			dn.DiskInfos[string(tc.from)].EcShardInfos = []*master_pb.VolumeEcShardInformationMessage{{
				Id: uint32(i + 1), Collection: "c1", DiskType: string(tc.from), EcIndexBits: 1<<erasure_coding.TotalShardsCount - 1}}
		}
		topo := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{Id: "dc1", RackInfos: []*master_pb.RackInfo{
			rack("r1", src1, src2), rack("r2", node("dst1:8080", tc.to)), rack("r3", node("dst2:8080", tc.to))}}}}

		nodes, _ := CollectEcVolumeServersByDc(topo, "", tc.to)
		migrating := map[uint32]bool{1: true, 2: true}
		planned, volumeRatio, _ := toBalancerTopology(nodes, []string{"c1"}, tc.to, migrating, migrating, nil, nil)
		moves := ecbalancer.Plan(planned, ecbalancer.Options{DiskType: string(tc.to), Ratio: defaultECRatio, VolumeRatio: volumeRatio})
		if len(moves) == 0 {
			t.Errorf("%s to %s: no shard was moved", tc.from.ReadableString(), tc.to.ReadableString())
		}
		for _, m := range moves {
			if m.TargetNode == "src1:8080" || m.TargetNode == "src2:8080" {
				t.Errorf("%s to %s: shard %d.%d is sent to %s", tc.from.ReadableString(), tc.to.ReadableString(), m.VolumeID, m.ShardID, m.TargetNode)
			}
		}
	}
}

// ssdSourceTopology is a server with a full hdd and the new shards of volume 1 on
// its ssd, beside two servers with five free ec slots each on their hdd.
func ssdSourceTopology() *master_pb.TopologyInfo {
	src := mixedDiskNode("src:8080", 0, 1)
	src.DiskInfos["ssd"].EcShardInfos = []*master_pb.VolumeEcShardInformationMessage{{
		Id: 1, Collection: "c1", DiskType: "ssd", DiskId: 1, EcIndexBits: 1<<erasure_coding.TotalShardsCount - 1}}
	rack := &master_pb.RackInfo{Id: "r1", DataNodeInfos: []*master_pb.DataNodeInfo{src}}
	for i := 1; i <= 2; i++ {
		dn := mixedDiskNode(fmt.Sprintf("dst%d:8080", i), erasure_coding.DataShardsCount, 0)
		dn.DiskInfos[""].EcShardInfos = []*master_pb.VolumeEcShardInformationMessage{{
			Id: uint32(50 + i), Collection: "other", EcIndexBits: 1<<(erasure_coding.DataShardsCount-5) - 1}}
		rack.DataNodeInfos = append(rack.DataNodeInfos, dn)
	}
	return &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{Id: "dc1", RackInfos: []*master_pb.RackInfo{rack}}}}
}

// The shards that leave the ssd of a server make no room on its full hdd.
func TestEcBalanceSendsNothingBackToFullHdd(t *testing.T) {
	for name, hdd := range map[string]*master_pb.DiskInfo{
		"full hdd":             {VolumeCount: 1, MaxVolumeCount: 1, VolumeInfos: []*master_pb.VolumeInformationMessage{{Id: 100}}},
		"hdd without any slot": {},
	} {
		topo := ssdSourceTopology()
		topo.DataCenterInfos[0].RackInfos[0].DataNodeInfos[0].DiskInfos[""] = hdd
		nodes, _ := CollectEcVolumeServersByDc(topo, "", types.HardDriveType)
		migrating := map[uint32]bool{1: true}
		planned, volumeRatio, _ := toBalancerTopology(nodes, []string{"c1"}, types.HardDriveType, migrating, migrating, nil, nil)
		moves := ecbalancer.Plan(planned, ecbalancer.Options{Ratio: defaultECRatio, VolumeRatio: volumeRatio, GlobalUtilizationBased: true})
		if len(moves) == 0 {
			t.Errorf("%s: no shard was moved", name)
		}
		for _, m := range moves {
			if m.TargetNode == "src:8080" {
				t.Errorf("%s: shard %d.%d is sent back by phase %s", name, m.VolumeID, m.ShardID, m.Phase)
			}
		}
	}
}

// A replan replays the moves already made. One off the ssd frees no hdd slot.
func TestReplayedMoveOffTheSsdFreesNoHddSlot(t *testing.T) {
	nodes, _ := CollectEcVolumeServersByDc(ssdSourceTopology(), "", types.HardDriveType)
	applyCompletedMoves(nodes, []ecbalancer.Move{{VolumeID: 1, ShardID: 0, Collection: "c1",
		SourceNode: "src:8080", SourceDisk: 1, TargetNode: "dst1:8080", Phase: "within_rack"}}, types.HardDriveType)
	for _, en := range nodes {
		want := map[string]int{"src:8080": 0, "dst1:8080": 4, "dst2:8080": 5}[en.Info.Id]
		if en.FreeEcSlot != want {
			t.Errorf("%s has %d free slots, want %d", en.Info.Id, en.FreeEcSlot, want)
		}
	}
}

// TestEcBalanceNoReceivingTargetFails surfaces the refusal when every
// destination that could take a shard has rejected a copy, rather than
// reporting success for a plan that moved nothing.
func TestEcBalanceNoReceivingTargetFails(t *testing.T) {
	const vid = uint32(1)
	var allShards []uint32
	for sid := 0; sid < erasure_coding.DataShardsCount+erasure_coding.ParityShardsCount; sid++ {
		allShards = append(allShards, uint32(sid))
	}

	full := startEcBalanceFakeServer(t, vid)
	source := startEcBalanceFakeServer(t, vid, allShards...)
	full.full = true

	env := &Env{
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		FetchTopology:  fetchEcBalanceTopology([]*ecBalanceFakeServer{source, full}),
	}

	err := EcBalance(env, []string{"c1"}, "", nil, types.HardDriveType, 3, 0, true, nil, nil, nil)
	if err == nil {
		t.Fatalf("balance with no receiving target should fail")
	}
	if !strings.Contains(err.Error(), "no space left") {
		t.Fatalf("expected the refusal to surface, got: %v", err)
	}
}

// TestApplyCompletedMovesReplaysDiskState checks that replaying a landed move
// onto a stale snapshot carries the shard's disk attribution and the per-disk
// slot accounting, so a re-plan does not treat the just-filled disk as empty.
func TestApplyCompletedMovesReplaysDiskState(t *testing.T) {
	const vid = uint32(1)

	source := newEcNode("dc1", "r1", "dn1", 99)
	source.Info.DiskInfos["hdd"] = &master_pb.DiskInfo{
		Type: "hdd",
		EcShardInfos: []*master_pb.VolumeEcShardInformationMessage{{
			Id:          vid,
			Collection:  "c1",
			DiskId:      1,
			DiskType:    "hdd",
			EcIndexBits: uint32(erasure_coding.ShardBits(0).Set(5)),
		}},
	}
	si := erasure_coding.NewShardsInfo()
	si.Set(erasure_coding.NewShardInfo(5, 1))
	source.Disks = map[uint32]*EcDisk{
		1: {DiskId: 1, DiskType: "hdd", FreeEcSlots: 99, EcShardCount: 1, EcShards: map[needle.VolumeId]*erasure_coding.ShardsInfo{1: si}},
	}

	target := newEcNode("dc1", "r1", "dn2", 100)
	target.Disks = map[uint32]*EcDisk{
		1: {DiskId: 1, DiskType: "hdd", FreeEcSlots: 10, EcShardCount: 0, EcShards: map[needle.VolumeId]*erasure_coding.ShardsInfo{}},
		2: {DiskId: 2, DiskType: "hdd", FreeEcSlots: 10, EcShardCount: 0, EcShards: map[needle.VolumeId]*erasure_coding.ShardsInfo{}},
	}

	nodes := []*EcNode{source, target}
	move := ecbalancer.Move{
		VolumeID:   vid,
		ShardID:    5,
		Collection: "c1",
		SourceNode: "dn1",
		TargetNode: "dn2",
		TargetDisk: 2,
		Phase:      "within_rack",
	}
	applyCompletedMoves(nodes, []ecbalancer.Move{move}, types.HardDriveType)

	if ecNodeHasShard(source, needle.VolumeId(vid), 5) {
		t.Fatalf("source still holds shard 5")
	}
	if d := source.Disks[1]; d.EcShardCount != 0 || d.FreeEcSlots != 100 {
		t.Fatalf("source disk counts not restored: %+v", d)
	}
	if !ecNodeHasShard(target, needle.VolumeId(vid), 5) {
		t.Fatalf("target missing shard 5")
	}
	if d := target.Disks[2]; d.EcShardCount != 1 || d.FreeEcSlots != 9 {
		t.Fatalf("target disk 2 not charged: %+v", d)
	}
	if d := target.Disks[1]; d.EcShardCount != 0 {
		t.Fatalf("shard attributed to wrong disk: %+v", d)
	}
	if target.FreeEcSlot != 99 {
		t.Fatalf("target free slots = %d, want 99", target.FreeEcSlot)
	}

	// Replaying again (or onto a fresher snapshot) must not double-count.
	applyCompletedMoves(nodes, []ecbalancer.Move{move}, types.HardDriveType)
	if d := target.Disks[2]; d.EcShardCount != 1 || d.FreeEcSlots != 9 {
		t.Fatalf("double-applied move: %+v", d)
	}
	if target.FreeEcSlot != 99 {
		t.Fatalf("target free slots = %d, want 99", target.FreeEcSlot)
	}
}
