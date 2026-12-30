package weed_server

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/raft"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/sequence"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/topology"
)

// leaderRaftServer answers State() and takes the file id ceiling an assignment
// records; the embedded nil interface panics if any other method is called.
type leaderRaftServer struct {
	raft.Server
}

func (leaderRaftServer) State() string { return raft.Leader }

func (leaderRaftServer) Do(command raft.Command) (interface{}, error) {
	if c, ok := command.(*topology.MaxVolumeIdCommand); !ok || c.FileIdCeiling == 0 {
		panic("an assignment submitted a raft command other than its file id ceiling")
	}
	return nil, nil
}

func newLeaderMaster() *MasterServer {
	topo := topology.NewTopology("test", sequence.NewMemorySequencer(), 1<<20, 5, false)
	topo.RaftServer = leaderRaftServer{}
	return &MasterServer{
		Topo:                    topo,
		option:                  &MasterOption{},
		guard:                   security.NewGuard(nil, "", 0, "", 0, "", ""),
		volumeGrowthRequestChan: make(chan *topology.VolumeGrowRequest, 1<<6),
	}
}

// followerRaftServer is a raft follower that knows no leader yet, as during an
// election.
type followerRaftServer struct {
	raft.Server
}

func (followerRaftServer) State() string  { return raft.Follower }
func (followerRaftServer) Leader() string { return "" }
func (followerRaftServer) Name() string   { return "127.0.0.1:9333" }

func TestAssignOnFollowerIsUnavailable(t *testing.T) {
	ms := newLeaderMaster()
	ms.Topo.RaftServer = followerRaftServer{}

	_, err := ms.Assign(context.Background(), &master_pb.AssignRequest{Count: 1})
	st, ok := status.FromError(err)
	require.True(t, ok, "want a gRPC status, got %v", err)
	assert.Equal(t, codes.Unavailable, st.Code())
	assert.Equal(t, raft.NotLeaderError.Error(), st.Message())
	require.Len(t, st.Details(), 1)
	info, ok := st.Details()[0].(*errdetails.ErrorInfo)
	require.True(t, ok, "want an ErrorInfo detail, got %T", st.Details()[0])
	assert.Equal(t, "NOT_LEADER", info.GetReason())
}

// markGrowthInFlight flags growth on the same VolumeLayout the handler resolves,
// by mirroring its exact lookup.
func markGrowthInFlight(t *testing.T, topo *topology.Topology, req *master_pb.AssignRequest) {
	t.Helper()
	rp, err := super_block.NewReplicaPlacementFromString(req.Replication)
	require.NoError(t, err)
	ttl, err := needle.ReadTTL(req.Ttl)
	require.NoError(t, err)
	topo.GetVolumeLayout(req.Collection, rp, ttl, types.ToDiskType(req.DiskType)).AddGrowRequestIfAbsent()
}

// With free space but no writable volume and growth already in flight, Assign
// sheds with a retryable ResourceExhausted immediately instead of spinning to
// timeout. ResourceExhausted (not Unavailable) so the shed isn't mistaken for a
// dead channel and doesn't tear down the shared master connection.
func TestAssignShedsLoadWhenGrowthInFlight(t *testing.T) {
	ms := newLeaderMaster()
	// Free volume slots but no writable volume yet, so growth is the remedy.
	ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, 18080, "127.0.0.1", "dn1", map[string]uint32{"": 100})

	req := &master_pb.AssignRequest{Count: 1, Replication: "000"}
	markGrowthInFlight(t, ms.Topo, req)

	start := time.Now()
	resp, err := ms.Assign(context.Background(), req)
	elapsed := time.Since(start)

	require.Error(t, err)
	require.Nil(t, resp)
	st, ok := status.FromError(err)
	require.True(t, ok)
	assert.Equal(t, codes.ResourceExhausted, st.Code())
	// Shed immediately rather than spinning out the 10s retry budget.
	assert.Less(t, elapsed, 2*time.Second)
	// Growth was already pending, so we must not enqueue another grow request.
	assert.Len(t, ms.volumeGrowthRequestChan, 0)
}

// The assign that triggers growth must not shed itself: on a cold cluster there
// is no other request to pick up the volume, so it waits for the growth it
// started and returns the fresh volume once it lands.
func TestAssignInitiatorWaitsForItsOwnGrowth(t *testing.T) {
	ms := newLeaderMaster()
	dn := ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, 18080, "127.0.0.1", "dn1", map[string]uint32{"": 100})

	req := &master_pb.AssignRequest{Count: 1, Replication: "000"}
	rp, err := super_block.NewReplicaPlacementFromString(req.Replication)
	require.NoError(t, err)

	// Simulate growth landing shortly after it is requested by registering a
	// writable volume, then draining the request the initiator enqueued.
	go func() {
		req := <-ms.volumeGrowthRequestChan
		v := storage.VolumeInfo{
			Id:               needle.VolumeId(1),
			Version:          needle.GetCurrentVersion(),
			ReplicaPlacement: rp,
			Ttl:              needle.EMPTY_TTL,
		}
		dn.UpdateVolumes([]storage.VolumeInfo{v})
		ms.Topo.RegisterVolumeLayout(v, dn)
		ms.Topo.GetVolumeLayout(req.Option.Collection, rp, needle.EMPTY_TTL, types.ToDiskType("")).DoneGrowRequest()
	}()

	start := time.Now()
	resp, err := ms.Assign(context.Background(), req)
	elapsed := time.Since(start)

	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.NotEmpty(t, resp.Fid)
	// It waited for growth rather than shedding, but well inside the retry budget.
	assert.Less(t, elapsed, 5*time.Second)
}

// An initiator whose growth concludes without yielding a writable volume
// (failed or discarded growth) sheds retryably instead of re-triggering
// growth for the rest of its budget.
func TestAssignInitiatorShedsWhenGrowthConcludesUnfulfilled(t *testing.T) {
	ms := newLeaderMaster()
	ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, 18080, "127.0.0.1", "dn1", map[string]uint32{"": 100})

	req := &master_pb.AssignRequest{Count: 1, Replication: "000"}
	rp, err := super_block.NewReplicaPlacementFromString(req.Replication)
	require.NoError(t, err)
	vl := ms.Topo.GetVolumeLayout("", rp, needle.EMPTY_TTL, types.ToDiskType(""))

	// Growth consumer that fails: clears the flag without registering volumes.
	go func() {
		<-ms.volumeGrowthRequestChan
		vl.DoneGrowRequest()
	}()

	start := time.Now()
	resp, err := ms.Assign(context.Background(), req)
	elapsed := time.Since(start)

	require.Error(t, err)
	require.Nil(t, resp)
	st, ok := status.FromError(err)
	require.True(t, ok)
	assert.Equal(t, codes.ResourceExhausted, st.Code())
	assert.Less(t, elapsed, 2*time.Second)
	// Growth was triggered exactly once, not re-enqueued after the failure.
	assert.Len(t, ms.volumeGrowthRequestChan, 0)
}

// A location-constrained assign whose location still has room waits for the
// growth it triggered, like an unconstrained one, instead of failing the first
// pick outright.
func TestAssignConstrainedInitiatorWaitsForGrowth(t *testing.T) {
	ms := newLeaderMaster()
	dn := ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, 18080, "127.0.0.1", "dn1", map[string]uint32{"": 100})

	req := &master_pb.AssignRequest{Count: 1, Replication: "000", DataCenter: "dc1"}
	rp, err := super_block.NewReplicaPlacementFromString(req.Replication)
	require.NoError(t, err)

	go func() {
		req := <-ms.volumeGrowthRequestChan
		v := storage.VolumeInfo{
			Id:               needle.VolumeId(1),
			Version:          needle.GetCurrentVersion(),
			ReplicaPlacement: rp,
			Ttl:              needle.EMPTY_TTL,
		}
		dn.UpdateVolumes([]storage.VolumeInfo{v})
		ms.Topo.RegisterVolumeLayout(v, dn)
		ms.Topo.GetVolumeLayout(req.Option.Collection, rp, needle.EMPTY_TTL, types.ToDiskType("")).DoneGrowRequest()
	}()

	start := time.Now()
	resp, err := ms.Assign(context.Background(), req)
	elapsed := time.Since(start)

	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.NotEmpty(t, resp.Fid)
	assert.Less(t, elapsed, 5*time.Second)
}

// A constrained assign joining a growth already in flight sheds retryably so
// the client retry picks up the fresh volume, instead of failing outright.
func TestAssignConstrainedShedsWhileGrowthPending(t *testing.T) {
	ms := newLeaderMaster()
	ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, 18080, "127.0.0.1", "dn1", map[string]uint32{"": 100})

	req := &master_pb.AssignRequest{Count: 1, Replication: "000", DataCenter: "dc1"}
	markGrowthInFlight(t, ms.Topo, req)

	start := time.Now()
	resp, err := ms.Assign(context.Background(), req)
	elapsed := time.Since(start)

	require.Error(t, err)
	require.Nil(t, resp)
	st, ok := status.FromError(err)
	require.True(t, ok)
	assert.Equal(t, codes.ResourceExhausted, st.Code())
	assert.Less(t, elapsed, 2*time.Second)
	assert.Len(t, ms.volumeGrowthRequestChan, 0)
}

// A constrained initiator whose growth concludes without yielding a writable
// volume sheds retryably so its client's retry can re-trigger growth, instead
// of returning the plain pick error that would stop the retries.
func TestAssignConstrainedShedsWhenGrowthConcludesUnfulfilled(t *testing.T) {
	ms := newLeaderMaster()
	ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, 18080, "127.0.0.1", "dn1", map[string]uint32{"": 100})

	req := &master_pb.AssignRequest{Count: 1, Replication: "000", DataCenter: "dc1"}
	rp, err := super_block.NewReplicaPlacementFromString(req.Replication)
	require.NoError(t, err)
	vl := ms.Topo.GetVolumeLayout("", rp, needle.EMPTY_TTL, types.ToDiskType(""))

	go func() {
		<-ms.volumeGrowthRequestChan
		vl.DoneGrowRequest()
	}()

	start := time.Now()
	resp, err := ms.Assign(context.Background(), req)
	elapsed := time.Since(start)

	require.Error(t, err)
	require.Nil(t, resp)
	st, ok := status.FromError(err)
	require.True(t, ok)
	assert.Equal(t, codes.ResourceExhausted, st.Code())
	assert.Less(t, elapsed, 2*time.Second)
	assert.Len(t, ms.volumeGrowthRequestChan, 0)
}

// A constrained assign fails fast only when no growth can satisfy the
// constraint: the named location is full (even though another data center has
// room), or volume growth is disabled outright.
func TestAssignConstrainedFailsFastWithoutRoom(t *testing.T) {
	tests := []struct {
		name  string
		setup func(t *testing.T, ms *MasterServer, req *master_pb.AssignRequest)
	}{
		{"location full", func(t *testing.T, ms *MasterServer, req *master_pb.AssignRequest) {
			ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
				GetOrCreateDataNode("127.0.0.1", 8080, 18080, "127.0.0.1", "dn1", map[string]uint32{"": 100})
			dn2 := ms.Topo.GetOrCreateDataCenter("dc2").GetOrCreateRack("rack2").
				GetOrCreateDataNode("127.0.0.2", 8080, 18080, "127.0.0.2", "dn2", map[string]uint32{"": 1})
			rp, err := super_block.NewReplicaPlacementFromString(req.Replication)
			require.NoError(t, err)
			v := storage.VolumeInfo{
				Id:               needle.VolumeId(1),
				Version:          needle.GetCurrentVersion(),
				ReplicaPlacement: rp,
				Ttl:              needle.EMPTY_TTL,
			}
			dn2.UpdateVolumes([]storage.VolumeInfo{v})
			ms.Topo.RegisterVolumeLayout(v, dn2)
		}},
		{"growth disabled", func(t *testing.T, ms *MasterServer, req *master_pb.AssignRequest) {
			ms.Topo.GetOrCreateDataCenter("dc2").GetOrCreateRack("rack2").
				GetOrCreateDataNode("127.0.0.2", 8080, 18080, "127.0.0.2", "dn2", map[string]uint32{"": 100})
			ms.option.VolumeGrowthDisabled = true
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ms := newLeaderMaster()
			req := &master_pb.AssignRequest{Count: 1, Replication: "000", Collection: "fresh", DataCenter: "dc2"}
			tc.setup(t, ms, req)

			start := time.Now()
			resp, err := ms.Assign(context.Background(), req)
			elapsed := time.Since(start)

			require.Error(t, err)
			require.Nil(t, resp)
			if st, ok := status.FromError(err); ok {
				assert.NotEqual(t, codes.Unavailable, st.Code())
				assert.NotEqual(t, codes.ResourceExhausted, st.Code())
			}
			assert.Contains(t, err.Error(), topology.NoWritableVolumes)
			assert.Less(t, elapsed, 2*time.Second)
		})
	}
}

// A cancelled request stops waiting instead of sleeping out the 10s budget.
func TestAssignAbortsOnCancel(t *testing.T) {
	ms := newLeaderMaster()
	ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, 18080, "127.0.0.1", "dn1", map[string]uint32{"": 100})

	// Initiator with its growth never concluding: nobody drains the chan.
	req := &master_pb.AssignRequest{Count: 1, Replication: "000"}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(300 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	_, err := ms.Assign(ctx, req)
	elapsed := time.Since(start)

	require.ErrorIs(t, err, context.Canceled)
	assert.Less(t, elapsed, 2*time.Second)
}

// Out of space, Assign fails fast with the real error rather than masking it as
// a retryable "growth in progress".
func TestAssignFailsFastWhenOutOfSpace(t *testing.T) {
	ms := newLeaderMaster()
	// One slot, already taken by another collection's volume: capacity is
	// registered but genuinely exhausted.
	dn := ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, 18080, "127.0.0.1", "dn1", map[string]uint32{"": 1})
	rp, err := super_block.NewReplicaPlacementFromString("000")
	require.NoError(t, err)
	v := storage.VolumeInfo{
		Id:               needle.VolumeId(1),
		Collection:       "other",
		Version:          needle.GetCurrentVersion(),
		ReplicaPlacement: rp,
		Ttl:              needle.EMPTY_TTL,
	}
	dn.UpdateVolumes([]storage.VolumeInfo{v})
	ms.Topo.RegisterVolumeLayout(v, dn)

	req := &master_pb.AssignRequest{Count: 1, Replication: "000", Collection: "fresh"}

	start := time.Now()
	resp, err := ms.Assign(context.Background(), req)
	elapsed := time.Since(start)

	require.Error(t, err)
	require.Nil(t, resp)
	if st, ok := status.FromError(err); ok {
		assert.NotEqual(t, codes.Unavailable, st.Code())
		assert.NotEqual(t, codes.ResourceExhausted, st.Code())
	}
	assert.Contains(t, err.Error(), "no free volumes left")
	assert.Less(t, elapsed, 2*time.Second)
}

// fullSlotCluster is a leader master over two racks with one volume server
// each, whose "010" volumes take every volume slot: no volume can grow.
type fullSlotCluster struct {
	ms      *MasterServer
	nodes   [2]*topology.DataNode
	volumes []*master_pb.VolumeInformationMessage
}

func newFullSlotCluster(t *testing.T, volumes ...*master_pb.VolumeInformationMessage) *fullSlotCluster {
	t.Helper()
	rp, err := super_block.NewReplicaPlacementFromString("010")
	require.NoError(t, err)
	for _, v := range volumes {
		v.Collection, v.ReplicaPlacement, v.Version = "c", uint32(rp.Byte()), uint32(needle.GetCurrentVersion())
	}
	c := &fullSlotCluster{ms: newLeaderMaster(), volumes: volumes}
	// Room for the per-assign size estimate, as in newAssignTestCluster.
	c.ms.Topo = topology.NewTopology("test", sequence.NewMemorySequencer(), assignTestVolumeSizeLimit, 5, false)
	c.ms.Topo.RaftServer = leaderRaftServer{}
	for rack := range c.nodes {
		c.heartbeat(rack)
	}
	require.Zero(t, c.ms.Topo.AvailableSpaceFor(&topology.VolumeGrowOption{}), "every slot must be taken")
	return c
}

// heartbeat registers the volume server of a rack with its copy of every
// volume, as the first heartbeat of a started server does.
func (c *fullSlotCluster) heartbeat(rack int) {
	c.nodes[rack] = c.ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack(fmt.Sprintf("rack%d", rack)).
		GetOrCreateDataNode("127.0.0.1", 8080+rack, 18080+rack, "127.0.0.1", fmt.Sprintf("dn%d", rack), map[string]uint32{"": uint32(len(c.volumes))})
	c.ms.Topo.SyncDataNodeRegistration(c.volumes, c.nodes[rack])
}

// stop drops the volume server of a rack, as its broken heartbeat stream does.
func (c *fullSlotCluster) stop(rack int) {
	c.ms.Topo.UnRegisterDataNode(c.nodes[rack])
}

func (c *fullSlotCluster) assign(dataCenter, rack string) (*master_pb.AssignResponse, time.Duration, error) {
	start := time.Now()
	resp, err := c.ms.Assign(context.Background(), &master_pb.AssignRequest{
		Count: 1, Collection: "c", Replication: "010", DataCenter: dataCenter, Rack: rack,
	})
	return resp, time.Since(start), err
}

// A volume server that stops takes one copy of every "010" volume with it. On
// a cluster with every slot used nothing can grow either, but that is not a
// full cluster: the volumes are writable again with the server's next
// heartbeat. Assign must shed retryably until then, as it does while a volume
// grows, instead of failing the write with "no free volumes left", which a
// mount reports as ENOSPC.
func TestAssignShedsRetryablyWhileVolumesWaitForACopy(t *testing.T) {
	c := newFullSlotCluster(t,
		&master_pb.VolumeInformationMessage{Id: 1, Size: 1 << 20},
		&master_pb.VolumeInformationMessage{Id: 2, Size: 1 << 20},
		&master_pb.VolumeInformationMessage{Id: 3, Size: 1 << 20},
	)
	resp, _, err := c.assign("", "")
	require.NoError(t, err)
	require.NotEmpty(t, resp.Fid)

	c.stop(1)

	// The first assign starts a growth that cannot place a volume, the later
	// ones find it in flight; a data center or a rack does not change what the
	// volumes wait for.
	for _, tc := range []struct{ name, dataCenter, rack string }{
		{name: "growth initiator"},
		{name: "growth in flight"},
		{name: "data center", dataCenter: "dc1"},
		{name: "rack", rack: "rack0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, elapsed, err := c.assign(tc.dataCenter, tc.rack)
			require.Error(t, err)
			require.Nil(t, resp)
			st, ok := status.FromError(err)
			require.True(t, ok, "want a gRPC status, got %v", err)
			assert.Equal(t, codes.ResourceExhausted, st.Code())
			assert.Contains(t, st.Message(), "3 volumes are waiting for a missing copy")
			assert.NotContains(t, st.Message(), "no free volumes")
			assert.Less(t, elapsed, 2*time.Second)
		})
	}
	t.Run("http", func(t *testing.T) {
		w := httptest.NewRecorder()
		c.ms.dirAssignHandler(w, httptest.NewRequest(http.MethodGet, "/dir/assign?collection=c&replication=010", nil))
		assert.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
		assert.Equal(t, "1", w.Header().Get("Retry-After"))
		assert.Contains(t, w.Body.String(), "3 volumes are waiting for a missing copy")
	})

	// The server is back: its heartbeat alone makes the volumes writable.
	c.heartbeat(1)
	for _, tc := range []struct{ dataCenter, rack string }{{}, {dataCenter: "dc1"}, {rack: "rack1"}} {
		resp, _, err := c.assign(tc.dataCenter, tc.rack)
		require.NoError(t, err)
		assert.NotEmpty(t, resp.Fid)
	}
}

// A cluster that is really full still fails fast with the real error: every
// slot is taken and every volume is at the size limit or read-only, so the
// copies a stopped server took with it are not what the volumes wait for.
func TestAssignFailsFastWhenFullVolumesMissACopy(t *testing.T) {
	for _, tc := range []struct {
		name  string
		leave bool
	}{
		{name: "all copies registered"},
		{name: "a volume server is gone", leave: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newFullSlotCluster(t,
				&master_pb.VolumeInformationMessage{Id: 1, Size: assignTestVolumeSizeLimit},
				&master_pb.VolumeInformationMessage{Id: 2, Size: 1 << 20, ReadOnly: true},
				&master_pb.VolumeInformationMessage{Id: 3, Size: assignTestVolumeSizeLimit + 1},
			)
			if tc.leave {
				c.stop(1)
			}
			for _, constraint := range []struct{ dataCenter, rack string }{{}, {dataCenter: "dc1"}, {rack: "rack0"}} {
				resp, elapsed, err := c.assign(constraint.dataCenter, constraint.rack)
				require.Error(t, err)
				require.Nil(t, resp)
				if st, ok := status.FromError(err); ok {
					assert.NotEqual(t, codes.Unavailable, st.Code())
					assert.NotEqual(t, codes.ResourceExhausted, st.Code())
				}
				assert.Contains(t, err.Error(), topology.NoWritableVolumes)
				if constraint.dataCenter == "" && constraint.rack == "" {
					// the first assign, which starts the growth
					assert.Contains(t, err.Error(), "no free volumes left")
				}
				assert.Less(t, elapsed, 2*time.Second)
			}
			w := httptest.NewRecorder()
			c.ms.dirAssignHandler(w, httptest.NewRequest(http.MethodGet, "/dir/assign?collection=c&replication=010", nil))
			assert.Equal(t, http.StatusNotAcceptable, w.Code, w.Body.String())
		})
	}
}

func (c *fullSlotCluster) option(t *testing.T) *topology.VolumeGrowOption {
	rp, err := super_block.NewReplicaPlacementFromString("010")
	require.NoError(t, err)
	return &topology.VolumeGrowOption{Collection: "c", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}
}

// failGrowth ends every growth that is requested without a volume, as one does
// that finds no place.
func (c *fullSlotCluster) failGrowth(t *testing.T) *topology.VolumeLayout {
	vl := c.ms.Topo.GetVolumeLayout("c", c.option(t).ReplicaPlacement, needle.EMPTY_TTL, types.ToDiskType(""))
	go func() {
		for range c.ms.volumeGrowthRequestChan {
			vl.DoneGrowRequest()
		}
	}()
	t.Cleanup(func() { close(c.ms.volumeGrowthRequestChan) })
	return vl
}

func (c *fullSlotCluster) httpAssign(params string) (int, string) {
	w := httptest.NewRecorder()
	c.ms.dirAssignHandler(w, httptest.NewRequest(http.MethodGet, "/dir/assign?collection=c&replication=010"+params, nil))
	return w.Code, w.Body.String()
}

// assertRetryable expects gRPC and HTTP to ask for a retry, with message.
func (c *fullSlotCluster) assertRetryable(t *testing.T, message string) {
	t.Helper()
	_, elapsed, err := c.assign("", "")
	assert.Equal(t, codes.ResourceExhausted, status.Code(err), err)
	assert.ErrorContains(t, err, message)
	assert.Less(t, elapsed, 2*time.Second)
	code, body := c.httpAssign("")
	assert.Equal(t, http.StatusServiceUnavailable, code, body)
	assert.Contains(t, body, message)
}

// Free slots are no room where the copies of a volume may not go: with all of
// them on one rack a "010" volume, whose copies go to two, finds no place. That
// is a full cluster, and Assign says so. Asked to retry for a growth that
// cannot succeed, a client held its write until its own deadline.
func TestAssignFailsFastWhenFreeSlotsCannotHoldTheCopies(t *testing.T) {
	c := newFullSlotCluster(t,
		&master_pb.VolumeInformationMessage{Id: 1, Size: assignTestVolumeSizeLimit},
		&master_pb.VolumeInformationMessage{Id: 2, Size: 1 << 20, ReadOnly: true},
	)
	vl := c.failGrowth(t)
	c.nodes[0].AdjustMaxVolumeCounts(map[string]uint32{"": 10})
	require.Positive(t, c.ms.Topo.AvailableSpaceFor(&topology.VolumeGrowOption{}))

	resp, elapsed, err := c.assign("", "")
	require.Error(t, err)
	require.Nil(t, resp)
	assert.NotEqual(t, codes.ResourceExhausted, status.Code(err), err.Error())
	assert.True(t, operation.IsStorageFullError(err), err.Error())
	assert.Contains(t, err.Error(), "1 racks with room, needs 2")
	assert.Less(t, elapsed, 2*time.Second)
	httpCode, body := c.httpAssign("")
	assert.Equal(t, http.StatusNotAcceptable, httpCode, body)

	// The growth of another client may be about to deliver a volume.
	require.True(t, vl.AddGrowRequestIfAbsent())
	c.assertRetryable(t, "volume growth in progress")
	vl.DoneGrowRequest()

	// With room on a second rack the next growth may succeed.
	c.nodes[1].AdjustMaxVolumeCounts(map[string]uint32{"": 10})
	c.assertRetryable(t, "volume growth in progress")
}

// Free slots where the copies may not go, while a volume with room only lacks a
// copy: with it the volume takes writes again, so clients retry.
func TestAssignShedsRetryablyWhileAVolumeLacksACopyAndGrowthHasNoPlace(t *testing.T) {
	c := newFullSlotCluster(t,
		&master_pb.VolumeInformationMessage{Id: 1, Size: 1 << 20},
		&master_pb.VolumeInformationMessage{Id: 2, Size: assignTestVolumeSizeLimit},
	)
	c.failGrowth(t)
	c.nodes[0].AdjustMaxVolumeCounts(map[string]uint32{"": 10})
	other := proto.Clone(c.volumes[1]).(*master_pb.VolumeInformationMessage)
	other.Id = 3
	c.ms.Topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{c.volumes[1], other}, c.nodes[1])
	require.Error(t, c.ms.Topo.GrowthBlocker(c.option(t)))

	c.assertRetryable(t, "volume growth in progress")

	c.ms.Topo.SyncDataNodeRegistration(c.volumes, c.nodes[1])
	resp, _, err := c.assign("", "")
	require.NoError(t, err)
	assert.NotEmpty(t, resp.Fid)
}

// Free slots where the copies may not go, shortly after a volume server left
// that had free slots elsewhere: it may be restarting, so clients retry.
func TestAssignShedsRetryablyWhileAServerMayBeRestarting(t *testing.T) {
	c := newFullSlotCluster(t, &master_pb.VolumeInformationMessage{Id: 1, Size: assignTestVolumeSizeLimit})
	c.failGrowth(t)
	c.nodes[0].AdjustMaxVolumeCounts(map[string]uint32{"": 10})
	c.ms.Topo.UnRegisterDataNode(c.ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8082, 18082, "127.0.0.1", "dn2", map[string]uint32{"": 10}))
	require.Error(t, c.ms.Topo.GrowthBlocker(c.option(t)))

	c.assertRetryable(t, "volume growth in progress")
}

// Two racks never hold three copies on three of them, but a volume grows there
// with two: a growth that failed may succeed the next time.
func TestAssignIsNotFullWhileAVolumeCanGrowWithFewerCopies(t *testing.T) {
	c := newFullSlotCluster(t, &master_pb.VolumeInformationMessage{Id: 1, Size: assignTestVolumeSizeLimit})
	option := c.option(t)
	option.ReplicaPlacement = &super_block.ReplicaPlacement{DiffRackCount: 2}
	vl := c.ms.Topo.GetVolumeLayout("c", option.ReplicaPlacement, needle.EMPTY_TTL, types.ToDiskType(""))
	require.Error(t, c.ms.fullDespiteFreeSlots(vl, option))
	for _, node := range c.nodes {
		node.AdjustMaxVolumeCounts(map[string]uint32{"": 10})
	}
	require.Error(t, c.ms.Topo.GrowthBlocker(option))
	require.NoError(t, c.ms.fullDespiteFreeSlots(vl, option))
}

// Bound to a data center, an assign waits for a volume that grows with fewer
// copies as well, however long the volume servers take to make it.
func TestAssignBoundToALocationWaitsForAVolumeWithFewerCopies(t *testing.T) {
	c := newFullSlotCluster(t, &master_pb.VolumeInformationMessage{Id: 1, Size: assignTestVolumeSizeLimit})
	for _, node := range c.nodes {
		node.AdjustMaxVolumeCounts(map[string]uint32{"": 10})
	}
	placement := &super_block.ReplicaPlacement{DiffRackCount: 2}
	vl := c.ms.Topo.GetVolumeLayout("c", placement, needle.EMPTY_TTL, types.ToDiskType(""))
	go func() {
		for range c.ms.volumeGrowthRequestChan {
			time.Sleep(600 * time.Millisecond)
			vl.DoneGrowRequest()
		}
	}()
	t.Cleanup(func() { close(c.ms.volumeGrowthRequestChan) })

	start := time.Now()
	_, err := c.ms.Assign(context.Background(), &master_pb.AssignRequest{
		Count: 1, Collection: "c", Replication: "020", DataCenter: "dc1",
	})
	assert.Equal(t, codes.ResourceExhausted, status.Code(err), err)
	assert.ErrorContains(t, err, "volume growth in progress")
	assert.GreaterOrEqual(t, time.Since(start), 600*time.Millisecond)
}

// A filer's default data center comes with a fallback request without it,
// and both share one retry budget. While another data center can take the
// write, the volumes waiting for a copy in the preferred one must not turn
// its refusal retryable: the retries would use up the budget of the fallback.
func TestAssignFailsFastForALocationWhileAnotherCanServe(t *testing.T) {
	for _, tc := range []struct {
		name    string
		volumes []*master_pb.VolumeInformationMessage
		slots   uint32
	}{
		{name: "writable volume", volumes: []*master_pb.VolumeInformationMessage{{Id: 4, Size: 1 << 20}}, slots: 1},
		{name: "free slots", slots: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newFullSlotCluster(t,
				&master_pb.VolumeInformationMessage{Id: 1, Size: 1 << 20},
				&master_pb.VolumeInformationMessage{Id: 2, Size: 1 << 20},
			)
			rp, err := super_block.NewReplicaPlacementFromString("010")
			require.NoError(t, err)
			for _, v := range tc.volumes {
				v.Collection, v.ReplicaPlacement, v.Version = "c", uint32(rp.Byte()), uint32(needle.GetCurrentVersion())
			}
			for rack := 0; rack < 2; rack++ {
				dn := c.ms.Topo.GetOrCreateDataCenter("dc2").GetOrCreateRack(fmt.Sprintf("rack%d", rack)).
					GetOrCreateDataNode("127.0.0.2", 8080+rack, 18080+rack, "127.0.0.2", fmt.Sprintf("dc2dn%d", rack), map[string]uint32{"": tc.slots})
				c.ms.Topo.SyncDataNodeRegistration(tc.volumes, dn)
			}
			c.stop(1)

			resp, elapsed, err := c.assign("dc1", "")
			require.Error(t, err)
			require.Nil(t, resp)
			if st, ok := status.FromError(err); ok {
				assert.NotEqual(t, codes.ResourceExhausted, st.Code(), st.Message())
			}
			assert.Less(t, elapsed, 2*time.Second)
		})
	}
}

// A topology with no registered capacity is a cluster whose volume servers have
// not heartbeated yet, not one that is full: the first write to a fresh bucket
// races the volume server registration at startup, so Assign must shed with a
// retryable code instead of failing the write outright.
func TestAssignShedsRetryablyBeforeCapacityRegisters(t *testing.T) {
	ms := newLeaderMaster() // no data nodes: nothing has heartbeated yet

	req := &master_pb.AssignRequest{Count: 1, Replication: "000"}

	start := time.Now()
	resp, err := ms.Assign(context.Background(), req)
	elapsed := time.Since(start)

	require.Error(t, err)
	require.Nil(t, resp)
	st, ok := status.FromError(err)
	require.True(t, ok)
	assert.Equal(t, codes.ResourceExhausted, st.Code())
	assert.Less(t, elapsed, 2*time.Second)
}

// A cluster serving only other media is not one still starting up: capacity for
// the requested disk type will never register, so the startup shed would loop
// until the client's deadline. Assign must fail fast with the real error and
// name the unserved medium — for the growth initiator, for a follower whose
// growth is already in flight, and when growth is disabled outright.
func TestAssignFailsFastWhenDiskTypeUnserved(t *testing.T) {
	tests := []struct {
		name  string
		setup func(t *testing.T, ms *MasterServer, req *master_pb.AssignRequest)
	}{
		{"initiator", func(t *testing.T, ms *MasterServer, req *master_pb.AssignRequest) {}},
		{"follower joins growth in flight", func(t *testing.T, ms *MasterServer, req *master_pb.AssignRequest) {
			markGrowthInFlight(t, ms.Topo, req)
		}},
		{"growth disabled", func(t *testing.T, ms *MasterServer, req *master_pb.AssignRequest) {
			ms.option.VolumeGrowthDisabled = true
		}},
		{"data center constraint", func(t *testing.T, ms *MasterServer, req *master_pb.AssignRequest) {
			req.DataCenter = "dc1"
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ms := newLeaderMaster()
			// ssd capacity registered, but the request asks for the default (hdd).
			ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
				GetOrCreateDataNode("127.0.0.1", 8080, 18080, "127.0.0.1", "dn1", map[string]uint32{"ssd": 1})

			req := &master_pb.AssignRequest{Count: 1, Replication: "000", Collection: "fresh"}
			tc.setup(t, ms, req)

			start := time.Now()
			resp, err := ms.Assign(context.Background(), req)
			elapsed := time.Since(start)

			require.Error(t, err)
			require.Nil(t, resp)
			if st, ok := status.FromError(err); ok {
				assert.NotEqual(t, codes.Unavailable, st.Code())
				assert.NotEqual(t, codes.ResourceExhausted, st.Code())
			}
			assert.Contains(t, err.Error(), topology.NoWritableVolumes)
			assert.Contains(t, err.Error(), `no volume server carries the default (unlabeled) disk layout`)
			assert.Contains(t, err.Error(), `filer -disk, fs.configure -disk`)
			assert.Less(t, elapsed, 2*time.Second)
		})
	}
}

// An explicit disk=hdd request is not the unlabeled default: the error must
// name "hdd" so an operator reading it connects it to their hdd configuration.
// ToDiskType folds both "" and "hdd" into HardDriveType, so the formatter must
// look at the original request string, not the canonicalized option.DiskType.
func TestAssignFailsFastNamesExplicitHdd(t *testing.T) {
	ms := newLeaderMaster()
	// ssd capacity registered, but the request explicitly asks for hdd.
	ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, 18080, "127.0.0.1", "dn1", map[string]uint32{"ssd": 1})

	req := &master_pb.AssignRequest{Count: 1, Replication: "000", Collection: "fresh", DiskType: "hdd"}

	start := time.Now()
	resp, err := ms.Assign(context.Background(), req)
	elapsed := time.Since(start)

	require.Error(t, err)
	require.Nil(t, resp)
	assert.Contains(t, err.Error(), topology.NoWritableVolumes)
	assert.Contains(t, err.Error(), `no volume server carries the "hdd" disk layout`)
	assert.NotContains(t, err.Error(), "default (unlabeled)")
	assert.NotContains(t, err.Error(), "fs.configure")
	assert.Less(t, elapsed, 2*time.Second)
}

func TestUnservedLayoutWarningBoundedAndExpiring(t *testing.T) {
	w := &unservedLayoutWarning{
		now:  func() time.Time { return time.Unix(0, 0) },
		last: make(map[string]time.Time),
	}

	// Dedupes within the interval.
	w.Do("opt", fmt.Errorf("e1"))
	w.Do("opt", fmt.Errorf("e2"))
	if len(w.last) != 1 {
		t.Fatalf("same option logged twice: %v", w.last)
	}

	// Re-warns after the interval expires.
	base := time.Unix(0, 0)
	w.now = func() time.Time { return base.Add(unservedLayoutWarnInterval) }
	w.Do("opt", fmt.Errorf("e3"))
	if len(w.last) != 1 || !w.last["opt"].Equal(base.Add(unservedLayoutWarnInterval)) {
		t.Fatalf("expected refreshed timestamp after interval, got %v", w.last)
	}

	// Hard cap: a client-driven key flood cannot grow the map without bound.
	w.now = func() time.Time { return base.Add(2 * unservedLayoutWarnInterval) }
	flood := &unservedLayoutWarning{
		now:  w.now,
		last: make(map[string]time.Time),
	}
	for i := 0; i < unservedLayoutWarnMaxKeys; i++ {
		flood.Do(fmt.Sprintf("opt-%d", i), fmt.Errorf("e"))
	}
	if len(flood.last) != unservedLayoutWarnMaxKeys {
		t.Fatalf("expected exactly cap entries, got %d", len(flood.last))
	}
	flood.Do("opt-flood", fmt.Errorf("e"))
	if len(flood.last) != 1 {
		t.Fatalf("expected full reset at cap, got %d entries", len(flood.last))
	}
}

// An assign naming a data center the topology does not have is refused at
// once, before it queues a volume growth that could never place a volume
// there.
func TestAssignRefusesADataCenterThatDoesNotExist(t *testing.T) {
	ms := newLeaderMaster()
	ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, 18080, "127.0.0.1", "node1", map[string]uint32{"": 10})

	_, err := ms.Assign(context.Background(), &master_pb.AssignRequest{Count: 1, DataCenter: "dc9"})
	if err == nil || !strings.Contains(err.Error(), "data center dc9 not found in topology") {
		t.Fatalf("assign to a data center that does not exist = %v, want it not found", err)
	}
	if n := len(ms.volumeGrowthRequestChan); n != 0 {
		t.Fatalf("assign to a data center that does not exist queued %d volume growths", n)
	}
}

// The assign that crowds the last volume asks for growth with its file id in
// hand, so a full growth queue must not hold up its answer, nor keep the
// layout's claim that later assigns need to ask again.
func TestAssignDoesNotWaitOnAFullGrowthQueue(t *testing.T) {
	ms := newLeaderMaster()
	ms.volumeGrowthRequestChan = make(chan *topology.VolumeGrowRequest)
	dn := ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, 18080, "127.0.0.1", "dn1", map[string]uint32{"": 100})
	rp, err := super_block.NewReplicaPlacementFromString("000")
	require.NoError(t, err)
	v := storage.VolumeInfo{
		Id:               needle.VolumeId(1),
		Size:             900 << 10,
		Version:          needle.GetCurrentVersion(),
		ReplicaPlacement: rp,
		Ttl:              needle.EMPTY_TTL,
	}
	dn.UpdateVolumes([]storage.VolumeInfo{v})
	ms.Topo.RegisterVolumeLayout(v, dn)

	done := make(chan error, 1)
	go func() {
		_, err := ms.Assign(context.Background(), &master_pb.AssignRequest{Count: 1, Replication: "000", ExpectedDataSize: 100 << 10})
		done <- err
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("an assign with its file id waited on the full growth queue")
	}
	vl := ms.Topo.GetVolumeLayout("", rp, needle.EMPTY_TTL, types.HardDriveType)
	assert.False(t, vl.HasGrowRequest(), "the growth claim outlived the request the queue had no room for")
}

// volume.grow waits for the growth it asks for, so a grow that growth refused
// must reach the caller instead of reporting success with no volume.
func TestVolumeGrowReportsARefusedGrow(t *testing.T) {
	ms := newLeaderMaster()
	ms.vg = topology.NewDefaultVolumeGrowth()
	ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, 18080, "127.0.0.1", "dn1", map[string]uint32{"": 100})
	_, finish, found := ms.Topo.FenceGrowth("c1")
	require.True(t, found)
	defer finish(false)

	_, err := ms.VolumeGrow(context.Background(), &master_pb.VolumeGrowRequest{Collection: "c1", Replication: "000", WritableVolumeCount: 1})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "being deleted")
}
