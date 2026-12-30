package erasure_coding

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/worker_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const ownEncode, otherEncode = int64(2000), int64(1000)

// what a Rust volume server answers for the EC volume of the fake task when it has none
var rustNotFound = status.Error(codes.NotFound, "ec volume 147 not found")

// startEcHolders starts one fake server per holder and a task that plans
// shards on all of them. The first one also has the source volume.
func startEcHolders(t *testing.T, holders ...*fakeEcTeardownServer) *ErasureCodingTask {
	t.Helper()
	var task *ErasureCodingTask
	for i, holder := range holders {
		server, location := startFakeEcTeardownServer(t)
		server.shards, server.generation, server.ratio, server.infoErr = holder.shards, holder.generation, holder.ratio, holder.infoErr
		holders[i] = server
		node := string(pb.NewServerAddressFromLocation(location))
		if task == nil {
			task = newFakeMasterHolderCleanupTask(&master_pb.Location{Url: location.Url, GrpcPort: location.GrpcPort})
			task.encodeTsNs = ownEncode
			continue
		}
		task.targets = append(task.targets, &worker_pb.TaskTarget{Node: node, VolumeId: task.volumeID, ShardIds: []uint32{uint32(i)}})
	}
	return task
}

func wasCleared(holder *fakeEcTeardownServer) bool {
	unmounted, deleted := holder.calls()
	return len(unmounted)+len(deleted) > 0
}

func wasMarkedWritable(holder *fakeEcTeardownServer) bool {
	holder.mu.Lock()
	defer holder.mu.Unlock()
	return holder.writable
}

// The preflight clears what a failed encode left, but not a complete EC copy,
// or one that may be complete: the job that made it may be about to delete the
// source.
func TestEnsureCleanEcStartKeepsEcCopy(t *testing.T) {
	noAnswer := status.Error(codes.Unavailable, "connection refused")
	served := func(from, to int, generation int64) *fakeEcTeardownServer {
		return &fakeEcTeardownServer{shards: shardRange(from, to), generation: generation}
	}
	for _, tc := range []struct {
		name    string
		holders []*fakeEcTeardownServer
		change  func(t *testing.T, task *ErasureCodingTask)
		refused string // part of the error; "" if the shards are cleared
	}{
		{name: "complete", holders: []*fakeEcTeardownServer{served(0, 7, otherEncode), served(7, 14, otherEncode)},
			refused: "14 of 14 EC shards"},
		{name: "one server does not answer", holders: []*fakeEcTeardownServer{served(0, 10, otherEncode), {infoErr: noAnswer}},
			refused: "connection refused"},
		{name: "master does not answer", holders: []*fakeEcTeardownServer{served(0, 5, otherEncode), served(5, 10, otherEncode)},
			change: func(t *testing.T, task *ErasureCodingTask) {
				task.masterAddresses = []string{startFakeEcLookupMaster(t, &fakeEcLookupMaster{err: errors.New("not leader")})}
			}, refused: "lookup EC shard holders"},
		{name: "master does not answer, no shards seen", holders: []*fakeEcTeardownServer{{}, {}},
			change: func(t *testing.T, task *ErasureCodingTask) {
				task.masterAddresses = []string{startFakeEcLookupMaster(t, &fakeEcLookupMaster{err: errors.New("not leader")})}
			}, refused: "lookup EC shard holders"},
		{name: "complete, but of a smaller ratio than asked for", holders: []*fakeEcTeardownServer{
			{shards: shardRange(0, 5), generation: otherEncode, ratio: [2]uint32{6, 3}},
			{shards: shardRange(5, 9), generation: otherEncode, ratio: [2]uint32{6, 3}},
		}, refused: "9 of 9 EC shards"},
		{name: "as many shards as asked for, but of a larger ratio", holders: []*fakeEcTeardownServer{
			{shards: shardRange(0, 5), generation: otherEncode, ratio: [2]uint32{10, 4}},
			{shards: shardRange(5, 9), generation: otherEncode, ratio: [2]uint32{10, 4}},
		}, change: func(_ *testing.T, task *ErasureCodingTask) { task.dataShards, task.parityShards = 6, 3 }},
		{name: "enough to rebuild, beside another encode that needs more", holders: []*fakeEcTeardownServer{
			{shards: shardRange(0, 1), generation: ownEncode, ratio: [2]uint32{6, 3}},
			{shards: shardRange(0, 5), generation: otherEncode, ratio: [2]uint32{5, 5}},
		}, refused: "5 of 10 EC shards"},
		{name: "enough to rebuild, some of an encode that is not reported and needs more", holders: []*fakeEcTeardownServer{
			{shards: shardRange(0, 1), ratio: [2]uint32{6, 3}},
			{shards: shardRange(0, 5), generation: otherEncode, ratio: [2]uint32{5, 5}},
		}, refused: "5 of 10 EC shards"},
		{name: "two encodes on the disks of one server, which reports one ratio", holders: []*fakeEcTeardownServer{
			{shards: shardRange(0, 5), generation: erasure_coding.MixedEncodeRuns, ratio: [2]uint32{6, 3}}, {},
		}, refused: "more than one encode"},
		{name: "two encodes of different ratios, neither enough", holders: []*fakeEcTeardownServer{
			{shards: shardRange(0, 5), generation: ownEncode, ratio: [2]uint32{6, 3}},
			{shards: shardRange(5, 9), generation: otherEncode, ratio: [2]uint32{5, 5}},
		}},
		{name: "enough to rebuild", holders: []*fakeEcTeardownServer{served(0, 5, otherEncode), served(5, 10, otherEncode)},
			refused: "ec.encode -volumeId=147"},
		{name: "enough to rebuild, in the plan", holders: []*fakeEcTeardownServer{served(0, 5, otherEncode), served(5, 10, otherEncode)},
			change: func(_ *testing.T, task *ErasureCodingTask) {
				task.sources = append(task.sources, &worker_pb.TaskSource{Node: task.targets[1].Node, VolumeId: task.volumeID, ShardIds: shardRange(5, 10)})
			}, refused: "10 of 14 EC shards"},
		{name: "too few to rebuild", holders: []*fakeEcTeardownServer{served(0, 5, otherEncode), served(5, 9, otherEncode)}},
		{name: "shards of two encodes", holders: []*fakeEcTeardownServer{served(0, 7, otherEncode), served(7, 14, ownEncode)}},
		{name: "complete, beside a shard of another encode", holders: []*fakeEcTeardownServer{served(0, 14, otherEncode), served(13, 14, ownEncode)},
			refused: "14 of 14 EC shards"},
		{name: "complete, some of an encode that is not reported", holders: []*fakeEcTeardownServer{served(0, 7, otherEncode), served(7, 14, 0)},
			refused: "14 of 14 EC shards"},
		{name: "an index cannot be read", holders: []*fakeEcTeardownServer{served(0, 9, otherEncode), {infoErr: errors.New("cannot read the index")}},
			refused: "cannot read the index"},
		{name: "no index can be read", holders: []*fakeEcTeardownServer{{infoErr: errors.New("cannot read the index")}, {infoErr: errors.New("cannot read the index")}},
			refused: "cannot read the index"},
		{name: "no server answers", holders: []*fakeEcTeardownServer{{infoErr: noAnswer}, {infoErr: noAnswer}}, refused: "connection refused"},
		{name: "too few to rebuild, beside a Rust server without shards", holders: []*fakeEcTeardownServer{served(0, 9, otherEncode), {infoErr: rustNotFound}}},
		{name: "no shards", holders: []*fakeEcTeardownServer{{}, {}}},
		{name: "no shards and no ratio", holders: []*fakeEcTeardownServer{{}, {}},
			change: func(_ *testing.T, task *ErasureCodingTask) { task.dataShards, task.parityShards = 0, 0 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := startEcHolders(t, tc.holders...)
			if tc.change != nil {
				tc.change(t, task)
			}
			err := task.ensureCleanEcStart(context.Background())
			if tc.refused == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "refusing to clear them")
				require.ErrorContains(t, err, tc.refused)
			}
			for _, holder := range tc.holders {
				require.Equal(t, tc.refused == "", wasCleared(holder))
			}
		})
	}
}

// Another job mounts shards, too few to rebuild the volume, while the preflight
// clears the first server.
func TestEnsureCleanEcStartKeepsShardsMountedMeanwhile(t *testing.T) {
	t.Run("seen", func(t *testing.T) { testShardsMountedMeanwhile(t, nil, "changed during the clean-up") })
	t.Run("no answer", func(t *testing.T) {
		testShardsMountedMeanwhile(t, status.Error(codes.Unavailable, "connection refused"), "connection refused")
	})
}

func testShardsMountedMeanwhile(t *testing.T, infoErr error, refused string) {
	holders := []*fakeEcTeardownServer{{}, {}, {}}
	task := startEcHolders(t, holders...)
	var once sync.Once
	for i, holder := range holders {
		holder.onDelete = func() {
			once.Do(func() {
				for j, other := range holders {
					if j != i {
						other.mu.Lock()
						other.shards, other.generation = shardRange(j*5, j*5+4), otherEncode
						other.infoErr = infoErr
						other.mu.Unlock()
					}
				}
			})
		}
	}
	require.ErrorContains(t, task.ensureCleanEcStart(context.Background()), refused)
	cleared := 0
	for _, holder := range holders {
		if wasCleared(holder) {
			cleared++
		}
	}
	require.Equal(t, 1, cleared, "only the server cleared before the shards were mounted")
}

// Another job mounts the rest of its shards after the preflight looked at all
// servers. None may be cleared then, also not one that looks as before.
func TestEnsureCleanEcStartLooksAtAllServersAgain(t *testing.T) {
	for first := range 3 { // whichever server is cleared first
		holders := []*fakeEcTeardownServer{{}, {}, {}}
		holders[first] = &fakeEcTeardownServer{shards: shardRange(0, 5), generation: otherEncode}
		task := startEcHolders(t, holders...)
		var asked atomic.Int32
		for _, holder := range holders {
			holder.onInfo = func() {
				if asked.Add(1) != int32(len(holders)) {
					return
				}
				for i := 1; i < len(holders); i++ {
					other := holders[(first+i)%len(holders)]
					other.mu.Lock()
					other.shards, other.generation = shardRange(i*5, min(i*5+5, 14)), otherEncode
					other.mu.Unlock()
				}
			}
		}
		require.ErrorContains(t, task.ensureCleanEcStart(context.Background()), "14 of 14 EC shards")
		for _, holder := range holders {
			require.False(t, wasCleared(holder))
		}
	}
}

// Once the source is gone, this attempt's shards may be the only copy.
func TestRollbackDistributeKeepsShardsWithoutSource(t *testing.T) {
	holders := []*fakeEcTeardownServer{
		{shards: shardRange(0, 5), generation: ownEncode},
		{shards: shardRange(5, 14), generation: ownEncode},
	}
	task := startEcHolders(t, holders...)
	holders[0].noVolume = true
	task.rollbackDistribute(context.Background())
	for _, holder := range holders {
		require.False(t, wasCleared(holder))
	}
}

// A job that fails must not make the source writable while another one has its
// shards mounted and may be about to delete the source.
func TestRollbackReadonlyBesideOtherEncode(t *testing.T) {
	for _, tc := range []struct {
		name     string
		second   *fakeEcTeardownServer
		writable bool
	}{
		{"another encode's shards", &fakeEcTeardownServer{shards: shardRange(5, 10), generation: otherEncode}, false},
		{"no shards", &fakeEcTeardownServer{}, true},
		{"no answer", &fakeEcTeardownServer{infoErr: status.Error(codes.Unavailable, "connection refused")}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			holders := []*fakeEcTeardownServer{{}, tc.second}
			startEcHolders(t, holders...).rollbackReadonly(context.Background())
			require.Equal(t, tc.writable, wasMarkedWritable(holders[0]))
		})
	}
}

// A rollback clears this attempt's shards and leaves those of another encode,
// even an older one: that one may have committed and deleted the source.
func TestRollbackDistributeKeepsOtherEncodeShards(t *testing.T) {
	for _, tc := range []struct {
		name          string
		second        *fakeEcTeardownServer
		secondCleared bool
		writable      bool
	}{
		{"own shards", &fakeEcTeardownServer{shards: shardRange(5, 10), generation: ownEncode}, true, true},
		{"no shards", &fakeEcTeardownServer{}, true, true},
		{"no shards on a Rust server", &fakeEcTeardownServer{infoErr: rustNotFound}, true, true},
		{"an older encode's shards", &fakeEcTeardownServer{shards: shardRange(5, 10), generation: otherEncode}, false, false},
		{"unknown", &fakeEcTeardownServer{infoErr: errors.New("cannot read the index")}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			holders := []*fakeEcTeardownServer{{shards: shardRange(0, 5), generation: ownEncode}, tc.second}
			startEcHolders(t, holders...).rollbackDistribute(context.Background())
			require.True(t, wasCleared(holders[0]), "this attempt's shards")
			require.Equal(t, tc.secondCleared, wasCleared(holders[1]))
			require.Equal(t, tc.writable, wasMarkedWritable(holders[0]), "source writable again")
		})
	}
}
