package erasure_coding

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/test/volume_server/framework"
	"github.com/seaweedfs/seaweedfs/test/volume_server/matrix"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/worker_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// jobSteps lets a test stop one job right before one of its RPCs. Jobs in one
// process share their connections, so the job is told by its context.
type jobSteps struct {
	mu    sync.Mutex
	stops map[string]*stop // job + " " + method
}

type stop struct {
	reached chan struct{} // closed when the job gets there
	resume  chan struct{} // the test closes it to let the job go on
	err     error         // the RPC fails with it
}

type jobName struct{}

func (s *jobSteps) before(job, method string) *stop {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := &stop{reached: make(chan struct{}), resume: make(chan struct{})}
	s.stops[job+" "+method] = st
	return st
}

func (s *jobSteps) intercept(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	job, _ := ctx.Value(jobName{}).(string)
	key := job + " " + method[strings.LastIndex(method, "/")+1:]
	if del, ok := req.(*volume_server_pb.VolumeDeleteRequest); ok && del.OnlyEmpty {
		key = job + " sweep" // of empty stubs, right before the shards are sent
	}
	s.mu.Lock()
	st := s.stops[key]
	delete(s.stops, key) // only the first call stops
	s.mu.Unlock()
	if st != nil {
		close(st.reached)
		select {
		case <-st.resume:
		case <-ctx.Done():
			return ctx.Err()
		}
		if st.err != nil {
			return st.err
		}
	}
	return invoker(ctx, method, req, reply, cc, opts...)
}

// Two jobs encode one volume. The admin tries not to run them at the same time
// but cannot rule it out, so the volume's data must survive the jobs' orders.
func TestTwoEncodesOfOneVolumeKeepItsData(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	type running struct {
		ended chan struct{} // closed when the job ends, with err set
		err   error
	}
	type run struct {
		steps *jobSteps
		dir   string // the worker's working directory
		// start plans a job; seen are the shards that detection saw.
		start  func(job string, seen ...*worker_pb.TaskSource) *running
		stop   func(job string)
		write  func()                            // one more file, which must survive too
		vacuum func() (commit func())            // of the source, after a delete
		lose   func(server int, shards []uint32) // the server serves them no more
		node   func(server int) string
		result map[string]error
	}
	wait := func(t *testing.T, what string, ch <-chan struct{}) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(60 * time.Second):
			t.Fatalf("timed out waiting for %s", what)
		}
	}
	// A job that refuses to go on may never get to the step.
	waitOrEnd := func(t *testing.T, what string, ch <-chan struct{}, job *running) {
		t.Helper()
		select {
		case <-ch:
		case <-job.ended:
		case <-time.After(60 * time.Second):
			t.Fatalf("timed out waiting for %s", what)
		}
	}
	finish := func(t *testing.T, r *run, job string, j *running) {
		t.Helper()
		select {
		case <-j.ended:
			r.result[job] = j.err
		case <-time.After(90 * time.Second):
			t.Fatalf("job %s did not end", job)
		}
	}

	// verifyDegraded runs job A until it deletes the source, over 10 of 14 shards.
	verifyDegraded := func(t *testing.T, r *run) (*running, *stop) {
		t.Helper()
		mount := r.steps.before("A", "VolumeEcShardsMount")
		a := r.start("A")
		wait(t, "A to have written its shards", mount.reached)
		verify, del := r.steps.before("A", "VolumeEcShardsInfo"), r.steps.before("A", "VolumeDelete")
		close(mount.resume)
		wait(t, "A to have mounted its shards", verify.reached)
		r.lose(2, shardRange(10, 14))
		close(verify.resume)
		wait(t, "A to have verified its shards", del.reached)
		return a, del
	}

	for i, tc := range []struct {
		name string
		play func(t *testing.T, r *run)
	}{
		{"only one job", func(t *testing.T, r *run) {
			finish(t, r, "A", r.start("A"))
			require.NoError(t, r.result["A"])
		}},
		{"B starts after A", func(t *testing.T, r *run) {
			finish(t, r, "A", r.start("A"))
			require.NoError(t, r.result["A"])
			finish(t, r, "B", r.start("B"))
			require.ErrorContains(t, r.result["B"], "refusing to clear EC shards")
		}},
		{"B clears shards before A mounts them", func(t *testing.T, r *run) {
			mount := r.steps.before("A", "VolumeEcShardsMount")
			cleared := r.steps.before("B", "VolumeMarkReadonly")
			a := r.start("A")
			wait(t, "A to have written its shards", mount.reached)
			b := r.start("B")
			waitOrEnd(t, "B to have cleared the shards", cleared.reached, b)
			close(mount.resume)
			finish(t, r, "A", a)
			close(cleared.resume)
			finish(t, r, "B", b)
		}},
		{"B clears shards after A verified them", func(t *testing.T, r *run) {
			del := r.steps.before("A", "VolumeDelete")
			cleared := r.steps.before("B", "VolumeMarkReadonly")
			a := r.start("A")
			wait(t, "A to have verified its shards", del.reached)
			b := r.start("B")
			waitOrEnd(t, "B to have cleared the shards", cleared.reached, b)
			close(del.resume)
			finish(t, r, "A", a)
			close(cleared.resume)
			finish(t, r, "B", b)
		}},
		{"B clears shards after A verified enough of them", func(t *testing.T, r *run) {
			a, del := verifyDegraded(t, r)
			cleared := r.steps.before("B", "VolumeMarkReadonly")
			b := r.start("B")
			waitOrEnd(t, "B to have cleared the shards", cleared.reached, b)
			close(del.resume)
			finish(t, r, "A", a)
			close(cleared.resume)
			finish(t, r, "B", b)
		}},
		{"A deletes the source between B's check and its clearing, and detection saw A's shards", func(t *testing.T, r *run) {
			a, del := verifyDegraded(t, r)
			clear := r.steps.before("B", "VolumeEcShardsUnmount")
			b := r.start("B", &worker_pb.TaskSource{Node: r.node(1), ShardIds: shardRange(5, 10)})
			waitOrEnd(t, "B to have seen the source", clear.reached, b)
			close(del.resume)
			finish(t, r, "A", a)
			close(clear.resume)
			finish(t, r, "B", b)
		}},
		{"B clears what A left when it died", func(t *testing.T, r *run) {
			a, _ := verifyDegraded(t, r)
			r.stop("A")
			finish(t, r, "A", a)
			require.Error(t, r.result["A"])
			r.lose(1, []uint32{5}) // 9 are left: the volume cannot be rebuilt from them
			finish(t, r, "B", r.start("B", &worker_pb.TaskSource{Node: r.node(1), ShardIds: shardRange(6, 10)}))
			require.NoError(t, r.result["B"])
		}},
		{"A ends while B still encodes", func(t *testing.T, r *run) {
			sendA, sendB := r.steps.before("A", "sweep"), r.steps.before("B", "sweep")
			time.Sleep(time.Until(time.Now().Truncate(time.Second).Add(time.Second))) // both start in one second
			a, b := r.start("A"), r.start("B")
			waitOrEnd(t, "A to have encoded the volume", sendA.reached, a)
			waitOrEnd(t, "B to have encoded the volume", sendB.reached, b)
			encoded, err := filepath.Glob(filepath.Join(r.dir, "*", "*.dat"))
			require.NoError(t, err)
			require.Len(t, encoded, 2, "each job must encode its own copy of the volume")
			close(sendA.resume)
			finish(t, r, "A", a)
			require.NoError(t, r.result["A"])
			close(sendB.resume)
			finish(t, r, "B", b)
			require.ErrorContains(t, r.result["B"], "failed to distribute EC shards")
		}},
		{"A mounts the shards that B wrote over its own", func(t *testing.T, r *run) {
			mountA, mountB := r.steps.before("A", "VolumeEcShardsMount"), r.steps.before("B", "VolumeEcShardsMount")
			a := r.start("A")
			wait(t, "A to have written its shards", mountA.reached)
			b := r.start("B")
			wait(t, "B to have written its shards", mountB.reached)
			close(mountA.resume)
			finish(t, r, "A", a)
			require.ErrorContains(t, r.result["A"], "refusing to delete source volume")
			close(mountB.resume)
			finish(t, r, "B", b)
			require.NoError(t, r.result["B"])
		}},
		{"B fails and opens the source to a write while A encodes", func(t *testing.T, r *run) {
			send := r.steps.before("A", "sweep")
			a := r.start("A")
			wait(t, "A to have encoded the volume", send.reached)
			mark := r.steps.before("B", "VolumeMarkReadonly")
			mark.err = errors.New("no connection")
			close(mark.resume)
			finish(t, r, "B", r.start("B"))
			require.ErrorIs(t, r.result["B"], mark.err)
			r.write()
			close(send.resume)
			finish(t, r, "A", a)
		}},
		{"a vacuum of the source ends while A encodes", func(t *testing.T, r *run) {
			commit := r.vacuum()
			send := r.steps.before("A", "sweep")
			a := r.start("A")
			wait(t, "A to have encoded the volume", send.reached)
			commit()
			close(send.resume)
			finish(t, r, "A", a)
			require.NoError(t, r.result["A"])
		}},
		{"B fails and opens the source to a write, and a vacuum ends, while A encodes", func(t *testing.T, r *run) {
			commit := r.vacuum()
			send := r.steps.before("A", "sweep")
			a := r.start("A")
			wait(t, "A to have encoded the volume", send.reached)
			mark := r.steps.before("B", "VolumeMarkReadonly")
			mark.err = errors.New("no connection")
			close(mark.resume)
			finish(t, r, "B", r.start("B"))
			require.ErrorIs(t, r.result["B"], mark.err)
			r.write()
			commit()
			close(send.resume)
			finish(t, r, "A", a)
			require.ErrorContains(t, r.result["A"], "holds 1 needles the EC volume lacks")
		}},
		{"A deletes the source between B's check and its clearing", func(t *testing.T, r *run) {
			del := r.steps.before("A", "VolumeDelete")
			clear := r.steps.before("B", "VolumeEcShardsUnmount")
			a := r.start("A")
			wait(t, "A to have verified its shards", del.reached)
			b := r.start("B")
			waitOrEnd(t, "B to have seen the source", clear.reached, b)
			close(del.resume)
			finish(t, r, "A", a)
			close(clear.resume)
			finish(t, r, "B", b)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster := framework.StartMultiVolumeCluster(t, matrix.P1(), 3)
			steps := &jobSteps{stops: map[string]*stop{}}
			dial := grpc.WithTransportCredentials(insecure.NewCredentials())
			// The jobs reuse the cached connections made here, and with them the
			// interceptor. An earlier cluster may have left one for the same address.
			for server := 0; server < 3; server++ {
				address := pb.ServerAddress(serverAddress(cluster, server))
				pb.InvalidateGrpcConnection(address.ToGrpcAddress())
				t.Cleanup(func() { pb.InvalidateGrpcConnection(address.ToGrpcAddress()) })
				require.NoError(t, operation.WithVolumeServerClientOptions(false, address,
					func(volume_server_pb.VolumeServerClient) error { return nil }, dial, grpc.WithChainUnaryInterceptor(steps.intercept)))
			}

			volumeID, collection := uint32(9700+i), "ec-two-jobs"
			conn, client := framework.DialVolumeServer(t, cluster.VolumeGRPCAddress(0))
			defer conn.Close()
			framework.AllocateVolume(t, client, volumeID, collection)
			httpClient := framework.NewHTTPClient()
			files := map[string][]byte{}
			write := func() {
				n := len(files) + 1
				fid := framework.NewFileID(volumeID, uint64(n), 0x9700CA00+uint32(n))
				files[fid] = bytes.Repeat([]byte{byte(n)}, 4096)
				resp := framework.UploadBytes(t, httpClient, cluster.VolumeAdminURL(0), fid, files[fid])
				framework.ReadAllAndClose(t, resp)
				require.Equal(t, http.StatusCreated, resp.StatusCode)
			}
			for len(files) < 8 {
				write()
			}

			vacuum := func() (commit func()) {
				fid := framework.NewFileID(volumeID, 1000, 0x9700CAFF)
				resp := framework.UploadBytes(t, httpClient, cluster.VolumeAdminURL(0), fid, make([]byte, 4096))
				framework.ReadAllAndClose(t, resp)
				require.Equal(t, http.StatusCreated, resp.StatusCode)
				req, err := http.NewRequest(http.MethodDelete, cluster.VolumeAdminURL(0)+"/"+fid, nil)
				require.NoError(t, err)
				resp = framework.DoRequest(t, httpClient, req)
				framework.ReadAllAndClose(t, resp)
				require.Equal(t, http.StatusAccepted, resp.StatusCode)
				compact, err := client.VacuumVolumeCompact(context.Background(), &volume_server_pb.VacuumVolumeCompactRequest{VolumeId: volumeID})
				require.NoError(t, err)
				for err == nil {
					_, err = compact.Recv()
				}
				require.ErrorIs(t, err, io.EOF)
				return func() {
					_, err := client.VacuumVolumeCommit(context.Background(), &volume_server_pb.VacuumVolumeCommitRequest{VolumeId: volumeID})
					require.NoError(t, err)
				}
			}

			generation, dir := time.Now().UnixNano(), t.TempDir()
			cancels := map[string]context.CancelFunc{}
			start := func(job string, seen ...*worker_pb.TaskSource) *running {
				generation++
				params := &worker_pb.TaskParams{
					VolumeId: volumeID, Collection: collection,
					Sources: append([]*worker_pb.TaskSource{{Node: serverAddress(cluster, 0), VolumeId: volumeID}}, seen...),
					Targets: []*worker_pb.TaskTarget{
						{Node: serverAddress(cluster, 0), ShardIds: shardRange(0, 5)},
						{Node: serverAddress(cluster, 1), ShardIds: shardRange(5, 10)},
						{Node: serverAddress(cluster, 2), ShardIds: shardRange(10, 14)},
					},
					TaskParams: &worker_pb.TaskParams_ErasureCodingParams{ErasureCodingParams: &worker_pb.ErasureCodingTaskParams{
						DataShards: erasure_coding.DataShardsCount, ParityShards: erasure_coding.ParityShardsCount,
						WorkingDir: dir, MasterClient: cluster.MasterAddress(), EncodeTsNs: generation,
					}},
				}
				ctx, cancel := context.WithTimeout(context.WithValue(context.Background(), jobName{}, job), 120*time.Second)
				t.Cleanup(cancel)
				cancels[job] = cancel
				j := &running{ended: make(chan struct{})}
				task := NewErasureCodingTask(job, serverAddress(cluster, 0), volumeID, collection, dial)
				go func() {
					j.err = task.Execute(ctx, params)
					close(j.ended)
				}()
				return j
			}

			lose := func(server int, shards []uint32) {
				require.NoError(t, operation.WithVolumeServerClient(false, pb.ServerAddress(serverAddress(cluster, server)), dial,
					func(client volume_server_pb.VolumeServerClient) error {
						_, err := client.VolumeEcShardsUnmount(context.Background(), &volume_server_pb.VolumeEcShardsUnmountRequest{VolumeId: volumeID, ShardIds: shards})
						return err
					}))
			}
			r := &run{steps: steps, dir: dir, start: start, stop: func(job string) { cancels[job]() }, lose: lose, write: write, vacuum: vacuum,
				node: func(server int) string { return serverAddress(cluster, server) }, result: map[string]error{}}
			tc.play(t, r)
			t.Logf("job A: %v", r.result["A"])
			t.Logf("job B: %v", r.result["B"])
			t.Logf("left on the disks: %v", dataFiles(t, cluster.BaseDir(), collection))

			lost := map[string]bool{}
			for fid := range files {
				lost[fid] = true
			}
			// The master needs a heartbeat to learn where the shards are.
			for deadline := time.Now().Add(20 * time.Second); len(lost) > 0 && time.Now().Before(deadline); time.Sleep(500 * time.Millisecond) {
				for fid := range lost {
					for server := 0; server < 3; server++ {
						resp, err := httpClient.Get(cluster.VolumeAdminURL(server) + "/" + fid)
						if err != nil {
							continue
						}
						body, _ := io.ReadAll(resp.Body)
						resp.Body.Close()
						if resp.StatusCode == http.StatusOK && bytes.Equal(body, files[fid]) {
							delete(lost, fid)
							break
						}
					}
				}
			}
			require.Empty(t, lost, "%d of %d files can no longer be read from any server", len(lost), len(files))
		})
	}
}

// dataFiles lists the .dat and shard files of a collection's volumes.
func dataFiles(t *testing.T, dir, collection string) (names []string) {
	t.Helper()
	data := regexp.MustCompile(`^` + regexp.QuoteMeta(collection) + `_\d+\.(dat|ec\d\d)$`)
	require.NoError(t, filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err == nil && data.MatchString(d.Name()) {
			names = append(names, d.Name())
		}
		return nil
	}))
	return names
}
