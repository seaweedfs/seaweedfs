package erasure_coding

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/test/volume_server/framework"
	"github.com/seaweedfs/seaweedfs/test/volume_server/matrix"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/worker_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// The shards take the deletes of a volume from their mount on. When the encode
// fails after that, the files must not be back in the source.
func TestRollbackKeepsFilesDeleted(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	for i, tc := range []struct {
		name         string
		sourceShards bool // the server of the source gets shards too
		cancelled    bool
		maintenance  bool // the source takes no deletes
	}{
		{name: "failed"},
		{name: "failed, shards beside the source", sourceShards: true},
		{name: "cancelled", cancelled: true},
		{name: "cancelled, shards beside the source", sourceShards: true, cancelled: true},
		{name: "source in maintenance mode", sourceShards: true, maintenance: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster := framework.StartMultiVolumeClusterAuto(t, matrix.P1(), 3)
			node := func(server int) string { return serverAddress(cluster, server) }
			steps := &jobSteps{stops: map[string]*stop{}}
			dial := grpc.WithTransportCredentials(insecure.NewCredentials())
			for server := 0; server < 3; server++ {
				address := pb.ServerAddress(node(server))
				pb.InvalidateGrpcConnection(address.ToGrpcAddress())
				t.Cleanup(func() { pb.InvalidateGrpcConnection(address.ToGrpcAddress()) })
				require.NoError(t, operation.WithVolumeServerClientOptions(false, address,
					func(volume_server_pb.VolumeServerClient) error { return nil }, dial, grpc.WithChainUnaryInterceptor(steps.intercept)))
			}
			volumeID, collection := uint32(9760+i), "ec-rollback-deletes"
			conn, source := framework.DialVolumeServer(t, cluster.VolumeGRPCAddress(0))
			defer conn.Close()
			framework.AllocateVolume(t, source, volumeID, collection)
			ctx := context.Background()

			// The admin issues the generation before the source is readonly.
			generation := time.Now().UnixNano()
			httpClient := framework.NewHTTPClient()
			fid := func(n int) string { return framework.NewFileID(volumeID, uint64(n), 0x9760CA00+uint32(n)) }
			for n := 1; n <= 20; n++ {
				resp := framework.UploadBytes(t, httpClient, cluster.VolumeAdminURL(0), fid(n), bytes.Repeat([]byte{byte(n)}, 4096))
				framework.ReadAllAndClose(t, resp)
				require.Equal(t, http.StatusCreated, resp.StatusCode)
			}

			targets := []*worker_pb.TaskTarget{{Node: node(1), ShardIds: shardRange(0, 7)}, {Node: node(2), ShardIds: shardRange(7, 14)}}
			if tc.sourceShards {
				targets = []*worker_pb.TaskTarget{{Node: node(0), ShardIds: shardRange(0, 5)}, {Node: node(1), ShardIds: shardRange(5, 10)}, {Node: node(2), ShardIds: shardRange(10, 14)}}
			}
			encode := func(job string, generation int64) (cancel func(), ended chan error) {
				jobCtx, cancel := context.WithTimeout(context.WithValue(ctx, jobName{}, job), 120*time.Second)
				t.Cleanup(cancel)
				ended = make(chan error, 1)
				task, dir := NewErasureCodingTask(job, node(0), volumeID, collection, dial), t.TempDir()
				go func() {
					ended <- task.Execute(jobCtx, &worker_pb.TaskParams{
						VolumeId: volumeID, Collection: collection,
						Sources: []*worker_pb.TaskSource{{Node: node(0), VolumeId: volumeID}},
						Targets: targets,
						TaskParams: &worker_pb.TaskParams_ErasureCodingParams{ErasureCodingParams: &worker_pb.ErasureCodingTaskParams{
							DataShards: erasure_coding.DataShardsCount, ParityShards: erasure_coding.ParityShardsCount,
							WorkingDir: dir, MasterClient: cluster.MasterAddress(), EncodeTsNs: generation,
						}},
					})
				}()
				return cancel, ended
			}
			reached := func(st *stop, ended chan error) {
				t.Helper()
				select {
				case <-st.reached:
				case err := <-ended:
					t.Fatalf("the encode ended early: %v", err)
				}
			}

			mount := steps.before("A", "VolumeEcShardsMount")
			cancel, ended := encode("A", generation)
			reached(mount, ended)
			unchanged := steps.before("A", "ReadVolumeFileStatus") // after the shards were verified
			unchanged.err = errors.New("no connection")
			close(mount.resume)
			reached(unchanged, ended)

			for n := 1; n <= 10; n++ {
				server := 1 + n%2
				require.Eventually(t, func() bool { // the master needs a heartbeat to learn of the shards
					req, err := http.NewRequest(http.MethodDelete, cluster.VolumeAdminURL(server)+"/"+fid(n), nil)
					require.NoError(t, err)
					resp, err := httpClient.Do(req)
					if err != nil {
						return false
					}
					framework.ReadAllAndClose(t, resp)
					return resp.StatusCode == http.StatusAccepted
				}, 30*time.Second, 200*time.Millisecond, "delete %s", fid(n))
			}
			setMaintenance := func(on bool) {
				state, err := source.GetState(ctx, &volume_server_pb.GetStateRequest{})
				require.NoError(t, err)
				state.State.Maintenance = on
				_, err = source.SetState(ctx, &volume_server_pb.SetStateRequest{State: state.State})
				require.NoError(t, err)
			}
			if tc.maintenance {
				setMaintenance(true)
			}
			if tc.cancelled {
				cancel()
			} else {
				close(unchanged.resume)
			}
			require.Error(t, <-ended)

			shards := func() int {
				var nodes []string
				for _, target := range targets {
					nodes = append(nodes, target.Node)
				}
				union, _ := erasure_coding.VerifyShardsAcrossServers(ctx, volumeID, nodes, dial)
				return union.Count()
			}
			requireFiles := func(server int) {
				t.Helper()
				for n := 1; n <= 20; n++ {
					want := http.StatusOK
					if n <= 10 {
						want = http.StatusNotFound
					}
					var got int
					for deadline := time.Now().Add(20 * time.Second); got != want && time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
						resp, err := httpClient.Get(cluster.VolumeAdminURL(server) + "/" + fid(n))
						require.NoError(t, err)
						framework.ReadAllAndClose(t, resp)
						if got = resp.StatusCode; got == http.StatusOK && want == http.StatusNotFound {
							break // it is not deleted
						}
					}
					require.Equal(t, want, got, "file %d", n)
				}
			}
			status, err := source.VolumeStatus(ctx, &volume_server_pb.VolumeStatusRequest{VolumeId: volumeID})
			require.NoError(t, err)
			require.Equal(t, tc.cancelled || tc.maintenance, status.GetIsReadOnly(), "readonly")
			if tc.maintenance {
				setMaintenance(false)
				require.Equal(t, erasure_coding.TotalShardsCount, shards(), "the shards have the only record of the deletes")
				requireFiles(1)
				return
			}
			require.Zero(t, shards())
			requireFiles(0)

			_, ended = encode("B", time.Now().UnixNano())
			require.NoError(t, <-ended)
			requireFiles(1)
		})
	}
}

func TestRollbackRepeatsOnlyItsOwnDeletes(t *testing.T) {
	for _, tc := range []struct {
		name      string
		change    func(source, other *fakeEcTeardownServer)
		repeated  []uint64
		left      [2]int // shards mounted afterwards
		writable  bool
		otherKept bool // never unmounted
	}{
		{name: "own shards", repeated: []uint64{1, 2}, writable: true},
		{name: "another encode's shards", change: func(_, other *fakeEcTeardownServer) { other.generation = otherEncode },
			repeated: []uint64{1}, left: [2]int{0, 5}, otherKept: true},
		{name: "source in maintenance mode", change: func(source, _ *fakeEcTeardownServer) { source.maintenance = true }, left: [2]int{5, 5}},
		{name: "source in maintenance mode, no deletes", change: func(source, other *fakeEcTeardownServer) {
			source.maintenance, source.journal, other.journal = true, nil, nil
		}, writable: true},
		{name: "a journal cannot be read", change: func(_, other *fakeEcTeardownServer) { other.journalErr = errors.New("disk error") }, left: [2]int{5, 5}},
		{name: "a server answers the second query", change: func(_, other *fakeEcTeardownServer) { other.infoFails = 1 },
			repeated: []uint64{1, 2}, writable: true},
		{name: "a server answers after the journals were read", change: func(_, other *fakeEcTeardownServer) { other.infoFails = ecShardQueryAttempts },
			repeated: []uint64{1}, left: [2]int{0, 5}, otherKept: true},
		{name: "source fails to delete", change: func(source, _ *fakeEcTeardownServer) { source.deleteErr = "disk error" }, left: [2]int{0, 5}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			holders := []*fakeEcTeardownServer{{shards: shardRange(0, 5), generation: ownEncode}, {shards: shardRange(5, 10), generation: ownEncode}}
			task := startEcHolders(t, holders...)
			source, other := holders[0], holders[1]
			source.journal, other.journal = []uint64{1}, []uint64{2}
			if tc.change != nil {
				tc.change(source, other)
			}
			task.rollbackDistribute(context.Background())

			var want []string
			for _, id := range tc.repeated {
				want = append(want, needle.NewFileId(needle.VolumeId(task.volumeID), id, 0).String())
			}
			require.ElementsMatch(t, want, source.repeated)
			require.Empty(t, other.repeated)
			require.Equal(t, tc.left, [2]int{len(source.shards), len(other.shards)}, "shards left")
			require.Equal(t, tc.writable, wasMarkedWritable(source), "source writable again")
			if tc.otherKept {
				require.False(t, wasCleared(other))
			}
		})
	}
}

// Shards can have moved to a server outside the plan, which only the master knows.
func TestRollbackKeepsShardsThatTheMasterListsLate(t *testing.T) {
	source, sourceLocation := startFakeEcTeardownServer(t)
	moved, movedLocation := startFakeEcTeardownServer(t)
	source.shards, source.generation, source.journal = shardRange(0, 5), ownEncode, []uint64{1}
	moved.shards, moved.generation, moved.journal = shardRange(5, 10), ownEncode, []uint64{2}
	master := &fakeEcLookupMaster{holders: []*master_pb.Location{movedLocation}, fails: 1}
	task := newFakeMasterHolderCleanupTask(sourceLocation, startFakeEcLookupMaster(t, master))
	task.encodeTsNs = ownEncode

	task.rollbackDistribute(context.Background())

	require.Equal(t, 2, master.lookupCount())
	require.Len(t, source.repeated, 1)
	require.False(t, wasCleared(moved), "its journal was not read")
	require.False(t, wasMarkedWritable(source))
}
