package weed_server

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/raft"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

// namedLeaderRaftServer leads and names itself, which KeepConnected tells
// each client it registers.
type namedLeaderRaftServer struct {
	leaderRaftServer
}

func (namedLeaderRaftServer) Leader() string { return "127.0.0.1:9333" }

// pulseRecordingStream registers one filer, keeps its stream open until ctx
// ends, and counts the empty responses it is sent.
type pulseRecordingStream struct {
	grpc.ServerStream
	ctx        context.Context
	registered bool

	mu       sync.Mutex
	pulses   int
	warmedUp int
}

func (s *pulseRecordingStream) Context() context.Context { return s.ctx }

func (s *pulseRecordingStream) Recv() (*master_pb.KeepConnectedRequest, error) {
	if !s.registered {
		s.registered = true
		return &master_pb.KeepConnectedRequest{ClientType: cluster.FilerType, ClientAddress: "10.0.0.9:8888"}, nil
	}
	<-s.ctx.Done()
	return nil, s.ctx.Err()
}

func (s *pulseRecordingStream) Send(resp *master_pb.KeepConnectedResponse) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if resp.WarmedUp {
		s.warmedUp++
	} else if resp.VolumeLocation == nil && resp.ClusterNodeUpdate == nil && resp.LockRingUpdate == nil {
		s.pulses++
	}
	return nil
}

func (s *pulseRecordingStream) pulseCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pulses
}

// stalledClientStream registers a filer, and stops reading at the first
// volume location broadcast until release is closed.
type stalledClientStream struct {
	grpc.ServerStream
	ctx        context.Context
	release    chan struct{}
	registered bool
}

func (s *stalledClientStream) Context() context.Context { return s.ctx }

func (s *stalledClientStream) Recv() (*master_pb.KeepConnectedRequest, error) {
	if !s.registered {
		s.registered = true
		return &master_pb.KeepConnectedRequest{ClientType: cluster.FilerType, ClientAddress: "10.0.0.9:8888"}, nil
	}
	<-s.ctx.Done()
	return nil, s.ctx.Err()
}

func (s *stalledClientStream) Send(resp *master_pb.KeepConnectedResponse) error {
	if len(resp.GetVolumeLocation().GetNewVids()) > 0 {
		<-s.release
	}
	return nil
}

// A client whose channel is full misses the update a broadcast drops, while
// the pulses that follow would still let it read its view as whole: its
// stream ends, so that it reconnects and starts over from a full snapshot.
func TestKeepConnectedEndsTheStreamOfAClientThatMissedAnUpdate(t *testing.T) {
	ms := newLeaderMaster()
	ms.Topo.RaftServer = namedLeaderRaftServer{}
	ms.Cluster = cluster.NewCluster()
	ms.LockRingManager = cluster.NewLockRingManager(nil)
	ms.clientChans = make(map[string]chan *master_pb.KeepConnectedResponse)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream := &stalledClientStream{ctx: ctx, release: make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- ms.KeepConnected(stream) }()
	require.Eventually(t, func() bool {
		ms.clientChansLock.RLock()
		defer ms.clientChansLock.RUnlock()
		return len(ms.clientChans) == 1
	}, 5*time.Second, 10*time.Millisecond, "test setup: the client did not register")

	// One taken by the stalled send, a channel full, and one dropped.
	for vid := uint32(1); vid <= 10002; vid++ {
		ms.broadcastToClients(&master_pb.KeepConnectedResponse{VolumeLocation: &master_pb.VolumeLocation{
			Url: "10.0.0.1:8080", PublicUrl: "10.0.0.1:8080", NewVids: []uint32{vid},
		}})
	}
	close(stream.release)
	select {
	case err := <-done:
		require.Equal(t, codes.ResourceExhausted, status.Code(err), "KeepConnected ended with %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("the stream of a client that missed an update went on")
	}
}

// switchingRaftServer leads, naming itself, until follow is set; then it
// follows the leader it names.
type switchingRaftServer struct {
	namedLeaderRaftServer
	follow atomic.Bool
}

func (s *switchingRaftServer) State() string {
	if s.follow.Load() {
		return raft.Follower
	}
	return raft.Leader
}

func (s *switchingRaftServer) Leader() string {
	if s.follow.Load() {
		return "127.0.0.1:9334"
	}
	return "127.0.0.1:9333"
}

func (s *switchingRaftServer) Name() string { return "127.0.0.1:9333" }

// A client that missed an update is told so even when this master stops
// leading meanwhile: the redirect it would get instead leaves it the view
// that misses the update.
func TestKeepConnectedTellsAClientItMissedAnUpdateAheadOfARedirect(t *testing.T) {
	saved := masterPulsePeriod
	masterPulsePeriod = time.Millisecond
	defer func() { masterPulsePeriod = saved }()

	// The update dropped and the pulse due are both ready when the stalled
	// send returns; over the rounds the select takes each first.
	for round := 0; round < 30; round++ {
		raftServer := &switchingRaftServer{}
		ms := newLeaderMaster()
		ms.Topo.RaftServer = raftServer
		ms.Cluster = cluster.NewCluster()
		ms.LockRingManager = cluster.NewLockRingManager(nil)
		ms.clientChans = make(map[string]chan *master_pb.KeepConnectedResponse)

		ctx, cancel := context.WithCancel(context.Background())
		stream := &stalledClientStream{ctx: ctx, release: make(chan struct{})}
		done := make(chan error, 1)
		go func() { done <- ms.KeepConnected(stream) }()
		var messages chan *master_pb.KeepConnectedResponse
		require.Eventually(t, func() bool {
			ms.clientChansLock.RLock()
			defer ms.clientChansLock.RUnlock()
			for _, ch := range ms.clientChans {
				messages = ch
			}
			return messages != nil
		}, 5*time.Second, time.Millisecond, "test setup: the client did not register")

		ms.broadcastToClients(&master_pb.KeepConnectedResponse{VolumeLocation: &master_pb.VolumeLocation{
			Url: "10.0.0.1:8080", PublicUrl: "10.0.0.1:8080", NewVids: []uint32{1},
		}})
		require.Eventually(t, func() bool { return len(messages) == 0 },
			5*time.Second, time.Millisecond, "test setup: the update was not taken")
		raftServer.follow.Store(true)
		overflow, _ := ms.clientOverflows.Load(messages)
		overflow.(*clientOverflow).drop()
		time.Sleep(10 * time.Millisecond)
		close(stream.release)

		select {
		case err := <-done:
			require.Equal(t, codes.ResourceExhausted, status.Code(err), "round %d: KeepConnected ended with %v", round, err)
		case <-time.After(5 * time.Second):
			t.Fatalf("round %d: KeepConnected went on", round)
		}
		cancel()
	}
}

// While it leads, a master pulses each client stream with an empty response,
// so a client can tell a quiet leader from one that stopped answering.
func TestKeepConnectedPulsesWhileLeading(t *testing.T) {
	for _, tc := range []struct {
		name   string
		period time.Duration
		pulses int
	}{
		{name: "every period", period: 20 * time.Millisecond, pulses: 3},
		// A client times the stream out only once it has seen a pulse, so the
		// first one cannot wait for the ticker.
		{name: "once right after the answer", period: time.Hour, pulses: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testKeepConnectedPulses(t, tc.period, tc.pulses)
		})
	}
}

func testKeepConnectedPulses(t *testing.T, period time.Duration, pulses int) {
	saved := masterPulsePeriod
	masterPulsePeriod = period
	defer func() { masterPulsePeriod = saved }()

	ms := newLeaderMaster()
	ms.Topo.RaftServer = namedLeaderRaftServer{}
	ms.Cluster = cluster.NewCluster()
	ms.LockRingManager = cluster.NewLockRingManager(nil)
	ms.clientChans = make(map[string]chan *master_pb.KeepConnectedResponse)

	ctx, cancel := context.WithCancel(context.Background())
	stream := &pulseRecordingStream{ctx: ctx}
	done := make(chan error, 1)
	go func() { done <- ms.KeepConnected(stream) }()

	require.Eventually(t, func() bool { return stream.pulseCount() >= pulses },
		5*time.Second, 10*time.Millisecond, "a leading master sent fewer than %d pulses", pulses)
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("KeepConnected did not end with its stream")
	}
}

// heartbeatPulseStream hands SendHeartbeat the heartbeats sent on its channel,
// ends the stream once the channel is closed, and records the responses.
type heartbeatPulseStream struct {
	grpc.ServerStream
	heartbeats chan *master_pb.Heartbeat

	mu   sync.Mutex
	sent []*master_pb.HeartbeatResponse
}

func (s *heartbeatPulseStream) Recv() (*master_pb.Heartbeat, error) {
	heartbeat, ok := <-s.heartbeats
	if !ok {
		return nil, io.EOF
	}
	return heartbeat, nil
}

func (s *heartbeatPulseStream) Send(resp *master_pb.HeartbeatResponse) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, resp)
	return nil
}

func (s *heartbeatPulseStream) responses() []*master_pb.HeartbeatResponse {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*master_pb.HeartbeatResponse(nil), s.sent...)
}

// While it leads, a master pulses each volume server stream, also while it is
// still applying a heartbeat: after a takeover, the heartbeats of many volume
// servers registering at once can wait on topology locks for longer than a
// volume server waits for a pulse, and it would then take the busy leader for
// a stopped one.
func TestSendHeartbeatPulsesWhileApplyingAHeartbeat(t *testing.T) {
	const period = 20 * time.Millisecond
	saved := masterPulsePeriod
	masterPulsePeriod = period
	defer func() { masterPulsePeriod = saved }()

	ms := newLeaderMaster()
	ms.Topo.RaftServer = admitTestRaftServer{}
	ms.option.VolumeSizeLimitMB = 30
	client := make(chan *master_pb.KeepConnectedResponse, 4)
	ms.clientChans = map[string]chan *master_pb.KeepConnectedResponse{"filer@10.0.0.9:8888": client}

	stream := &heartbeatPulseStream{heartbeats: make(chan *master_pb.Heartbeat)}
	done := make(chan error, 1)
	go func() { done <- ms.SendHeartbeat(stream) }()
	stream.heartbeats <- &master_pb.Heartbeat{Ip: "10.0.0.1", Port: 8080, MaxVolumeCounts: map[string]uint32{"": 10}}
	require.Eventually(t, func() bool { return len(stream.responses()) > 0 },
		5*time.Second, time.Millisecond, "the registration was not answered")
	assert.EqualValues(t, period/time.Millisecond, stream.responses()[0].PulsePeriodMs,
		"the answer to the registration says how often the master pulses")

	// Hold the next heartbeat up where it tells clients about its new volume.
	ms.clientChansLock.Lock()
	stream.heartbeats <- &master_pb.Heartbeat{NewVolumes: []*master_pb.VolumeShortInformationMessage{{Id: 5}}}
	before := len(stream.responses())
	require.Eventually(t, func() bool { return len(stream.responses()) >= before+3 },
		5*time.Second, time.Millisecond, "the master stopped pulsing while it applied a heartbeat")
	select {
	case <-client:
		t.Fatal("test setup: the heartbeat was applied while the client lock was held")
	default:
	}
	ms.clientChansLock.Unlock()
	select {
	case <-client:
	case <-time.After(5 * time.Second):
		t.Fatal("test setup: the held heartbeat did not announce its new volume")
	}
	for i, resp := range stream.responses() {
		assert.Equal(t, uint64(30<<20), resp.VolumeSizeLimit, "response %d carries the volume options", i)
		assert.EqualValues(t, period/time.Millisecond, resp.PulsePeriodMs, "response %d", i)
	}

	close(stream.heartbeats)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("SendHeartbeat did not end with its stream")
	}
	sent := len(stream.responses())
	time.Sleep(5 * period)
	assert.Equal(t, sent, len(stream.responses()), "the master pulsed a stream after SendHeartbeat returned")
}

// flowControlledStream answers the registration, then holds every later send
// until release is closed and fails it, as gRPC flow control holds a send to
// a volume server that stopped reading until the stream ends.
type flowControlledStream struct {
	heartbeatPulseStream
	release chan struct{}
	held    chan struct{}
	once    sync.Once
}

func (s *flowControlledStream) Send(resp *master_pb.HeartbeatResponse) error {
	if len(s.responses()) == 0 {
		return s.heartbeatPulseStream.Send(resp)
	}
	s.once.Do(func() { close(s.held) })
	<-s.release
	return io.EOF
}

// A pulse held by flow control fails only once the stream ends, and the stream
// ends only when SendHeartbeat returns: SendHeartbeat returns once the
// heartbeats end without waiting for that pulse, so the volume server is
// unregistered.
func TestSendHeartbeatReturnsPastAPulseHeldByFlowControl(t *testing.T) {
	savedPeriod, savedWait := masterPulsePeriod, heartbeatSenderCloseWait
	masterPulsePeriod, heartbeatSenderCloseWait = 20*time.Millisecond, 100*time.Millisecond
	defer func() { masterPulsePeriod, heartbeatSenderCloseWait = savedPeriod, savedWait }()

	ms := newLeaderMaster()
	ms.Topo.RaftServer = admitTestRaftServer{}
	stream := &flowControlledStream{
		heartbeatPulseStream: heartbeatPulseStream{heartbeats: make(chan *master_pb.Heartbeat)},
		release:              make(chan struct{}),
		held:                 make(chan struct{}),
	}
	defer close(stream.release)
	done := make(chan error, 1)
	go func() { done <- ms.SendHeartbeat(stream) }()
	stream.heartbeats <- &master_pb.Heartbeat{Ip: "10.0.0.1", Port: 8080, MaxVolumeCounts: map[string]uint32{"": 10}}
	select {
	case <-stream.held:
	case <-time.After(5 * time.Second):
		t.Fatal("test setup: no pulse was sent")
	}

	close(stream.heartbeats)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("SendHeartbeat waited on a pulse that flow control held")
	}
	assert.Nil(t, ms.Topo.LookupDataNodeByAddress("10.0.0.1:8080"), "the volume server was not unregistered")
}
