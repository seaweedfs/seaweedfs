package wdclient

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

// A live fake master pulses every testPulse, and a client that should stay on
// it waits testSilence: ten pulses, so a stalled CI runner does not make it
// leave.
const (
	testPulse   = 100 * time.Millisecond
	testSilence = time.Second
)

// setMasterSilenceTimeout shrinks the silence timeout for one test. Tests that
// call it must not run in parallel.
func setMasterSilenceTimeout(t *testing.T, d time.Duration) {
	orig := masterSilenceTimeout
	masterSilenceTimeout = d
	t.Cleanup(func() { masterSilenceTimeout = orig })
}

// pulsingMaster answers a registration as the leader, then pulses (sends an
// empty response) every period: pulses times, or for as long as the stream
// lasts when pulses is negative. After that it stays silent without closing
// the stream, as a stopped process does. withholdAnswer leaves the
// registration unanswered; failAfterAnswer ends the stream with an error
// right after the answer. peerUpdate follows the answer with a pulse and a
// filer joining the cluster.
type pulsingMaster struct {
	master_pb.UnimplementedSeaweedServer
	period          time.Duration
	pulses          int
	withholdAnswer  bool
	failAfterAnswer bool
	peerUpdate      bool
	streams         atomic.Int32
}

func (m *pulsingMaster) KeepConnected(stream master_pb.Seaweed_KeepConnectedServer) error {
	m.streams.Add(1)
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if m.withholdAnswer {
		<-stream.Context().Done()
		return nil
	}
	if err := stream.Send(&master_pb.KeepConnectedResponse{VolumeLocation: &master_pb.VolumeLocation{}}); err != nil {
		return err
	}
	if m.failAfterAnswer {
		return status.Error(codes.Unavailable, "stream broke")
	}
	if m.peerUpdate {
		if err := stream.Send(&master_pb.KeepConnectedResponse{}); err != nil {
			return err
		}
		if err := stream.Send(&master_pb.KeepConnectedResponse{ClusterNodeUpdate: &master_pb.ClusterNodeUpdate{NodeType: "filer", Address: "10.0.0.9:8888", IsAdd: true}}); err != nil {
			return err
		}
	}
	for sent := 0; m.pulses < 0 || sent < m.pulses; sent++ {
		select {
		case <-time.After(m.period):
		case <-stream.Context().Done():
			return nil
		}
		if err := stream.Send(&master_pb.KeepConnectedResponse{}); err != nil {
			return err
		}
	}
	<-stream.Context().Done()
	return nil
}

// redirectingMaster answers each registration as a follower naming leader,
// after delay.
type redirectingMaster struct {
	master_pb.UnimplementedSeaweedServer
	leader pb.ServerAddress
	delay  time.Duration
}

func (m *redirectingMaster) KeepConnected(stream master_pb.Seaweed_KeepConnectedServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	time.Sleep(m.delay)
	return stream.Send(&master_pb.KeepConnectedResponse{VolumeLocation: &master_pb.VolumeLocation{Leader: string(m.leader)}})
}

// withHttpPort gives a fake master's "127.0.0.1:0.<grpc port>" address an
// http port of its own: masters compare by their http address.
func withHttpPort(addr pb.ServerAddress, httpPort int) pb.ServerAddress {
	return pb.ServerAddress(strings.Replace(string(addr), ":0.", fmt.Sprintf(":%d.", httpPort), 1))
}

func newTestMasterClient(masters ...pb.ServerAddress) *MasterClient {
	var list []string
	for _, m := range masters {
		list = append(list, string(m))
	}
	return NewMasterClient(grpc.WithTransportCredentials(insecure.NewCredentials()), "", "filer", "", "", "",
		*pb.ServerAddresses(strings.Join(list, ",")).ToServiceDiscovery())
}

// keepConnected runs the client until the test ends, and waits for it to stop
// before the cleanups registered earlier restore what it reads.
func keepConnected(t *testing.T, mc *MasterClient) {
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		mc.KeepConnectedToMaster(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			t.Error("the master client did not stop")
		}
	})
}

func waitForMaster(t *testing.T, mc *MasterClient, want pb.ServerAddress, within time.Duration, why string) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if mc.getCurrentMaster() == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("%s: current master %q after %v, want %q", why, mc.getCurrentMaster(), within, want)
}

// A leader that stops answering without closing the connection (a stopped
// process, a hung host) is left once it has missed its pulses. The client used
// to stay on it until gRPC keepalive gave up on the connection, more than a
// minute later, and every write that needed a volume assigned failed.
func TestMasterClientLeavesALeaderThatStopsPulsing(t *testing.T) {
	setMasterSilenceTimeout(t, testSilence)
	stopped := &pulsingMaster{period: testPulse, pulses: 8}
	live := &pulsingMaster{period: testPulse, pulses: -1}
	stoppedAddr := withHttpPort(startFakeMasterServer(t, stopped), 1)
	liveAddr := withHttpPort(startFakeMasterServer(t, live), 2)
	mc := newTestMasterClient(stoppedAddr, liveAddr)
	keepConnected(t, mc)

	waitForMaster(t, mc, stoppedAddr, 5*time.Second, "the first master in the list leads")
	waitForMaster(t, mc, liveAddr, 5*time.Second, "the client stayed on a leader that stopped pulsing")
}

// A master that does not pulse is not timed out past its first answer: a quiet
// stream from it says nothing about whether it is alive.
func TestMasterClientKeepsAMasterThatDoesNotPulse(t *testing.T) {
	setMasterSilenceTimeout(t, 100*time.Millisecond)
	quiet := &pulsingMaster{pulses: 0}
	addr := startFakeMasterServer(t, quiet)
	mc := newTestMasterClient(addr)
	keepConnected(t, mc)

	waitForMaster(t, mc, addr, 5*time.Second, "the master leads")
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if m := mc.getCurrentMaster(); m != addr {
			t.Fatalf("the client left a master that does not pulse: current master %q", m)
		}
	}
	if n := quiet.streams.Load(); n != 1 {
		t.Fatalf("the client opened %d streams to a master that does not pulse, want 1", n)
	}
}

// Handling a message is not silence: a client that takes longer than the
// silence timeout over one message stays with a master that pulses.
func TestMasterClientIsNotTimedOutWhileHandlingAMessage(t *testing.T) {
	setMasterSilenceTimeout(t, testSilence)
	m := &pulsingMaster{period: testPulse, pulses: -1, peerUpdate: true}
	addr := startFakeMasterServer(t, m)
	mc := newTestMasterClient(addr)
	handled := make(chan struct{})
	mc.SetOnPeerUpdateFn(func(*master_pb.ClusterNodeUpdate, time.Time) {
		time.Sleep(2 * testSilence)
		close(handled)
	})
	keepConnected(t, mc)

	waitForMaster(t, mc, addr, 5*time.Second, "the master leads")
	select {
	case <-handled:
	case <-time.After(5 * time.Second):
		t.Fatal("test setup: the peer update was not handled")
	}
	for deadline := time.Now().Add(500 * time.Millisecond); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if cur := mc.getCurrentMaster(); cur != addr {
			t.Fatalf("the client left the master over a slow handler: current master %q", cur)
		}
	}
	if n := m.streams.Load(); n != 1 {
		t.Fatalf("the client opened %d streams, want 1", n)
	}
}

// A master that takes the registration and never answers it, one stopped just
// after the connection came up, is left once the silence timeout passes: any
// master answers a registration at once.
func TestMasterClientLeavesAMasterThatNeverAnswers(t *testing.T) {
	setMasterSilenceTimeout(t, testSilence)
	mute := &pulsingMaster{withholdAnswer: true}
	live := &pulsingMaster{period: testPulse, pulses: -1}
	muteAddr := withHttpPort(startFakeMasterServer(t, mute), 1)
	liveAddr := withHttpPort(startFakeMasterServer(t, live), 2)
	mc := newTestMasterClient(muteAddr, liveAddr)
	keepConnected(t, mc)

	waitForMaster(t, mc, liveAddr, 5*time.Second, "the client waited on a master that never answered")
	if mute.streams.Load() == 0 {
		t.Fatal("test setup: the client never tried the master that does not answer")
	}
}

// A leader hint names the grpc port as well, the configured list may not, and
// both name the same master: one that just failed is not dialled again in the
// same cycle under its other name.
func TestTryAllMastersSkipsAFailedMasterUnderItsOtherName(t *testing.T) {
	leader := &pulsingMaster{failAfterAnswer: true}
	_, port, _ := net.SplitHostPort(startFakeMasterServer(t, leader).ToGrpcAddress())
	grpcPort, _ := strconv.Atoi(port)
	// The grpc port is the default one, the http port + 10000.
	listed := pb.ServerAddress(fmt.Sprintf("127.0.0.1:%d", grpcPort-10000))
	hinted := pb.ServerAddress(fmt.Sprintf("127.0.0.1:%d.%d", grpcPort-10000, grpcPort))
	followerAddr := withHttpPort(startFakeMasterServer(t, &redirectingMaster{leader: hinted}), 1)

	newTestMasterClient(followerAddr, listed).tryAllMasters(context.Background())

	if n := leader.streams.Load(); n != 1 {
		t.Fatalf("the leader that failed was dialled %d times in one cycle, want once", n)
	}
}

// A follower that has not seen the election yet still names the leader that
// just failed: the client does not follow that hint back to it in the same
// cycle.
func TestTryAllMastersDoesNotFollowAStaleHintBackToAFailedMaster(t *testing.T) {
	leader := &pulsingMaster{failAfterAnswer: true}
	leaderAddr := withHttpPort(startFakeMasterServer(t, leader), 1)
	followerAddr := withHttpPort(startFakeMasterServer(t, &redirectingMaster{leader: leaderAddr}), 2)

	newTestMasterClient(leaderAddr, followerAddr).tryAllMasters(context.Background())

	if n := leader.streams.Load(); n != 1 {
		t.Fatalf("the leader that failed was dialled %d times in one cycle, want once", n)
	}
}

// setSilentMasterSkip shrinks how long a master that went silent is left out,
// for one test. Tests that call it must not run in parallel.
func setSilentMasterSkip(t *testing.T, d time.Duration) {
	orig := silentMasterSkip
	silentMasterSkip = d
	t.Cleanup(func() { silentMasterSkip = orig })
}

// electingFollower answers each registration as a follower naming leader until
// elected is set, and from then on as the leader, pulsing every period.
type electingFollower struct {
	master_pb.UnimplementedSeaweedServer
	period  time.Duration
	leader  pb.ServerAddress
	elected atomic.Bool
	streams atomic.Int32
}

func (m *electingFollower) KeepConnected(stream master_pb.Seaweed_KeepConnectedServer) error {
	m.streams.Add(1)
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if !m.elected.Load() {
		return stream.Send(&master_pb.KeepConnectedResponse{VolumeLocation: &master_pb.VolumeLocation{Leader: string(m.leader)}})
	}
	if err := stream.Send(&master_pb.KeepConnectedResponse{VolumeLocation: &master_pb.VolumeLocation{}}); err != nil {
		return err
	}
	for {
		select {
		case <-time.After(m.period):
		case <-stream.Context().Done():
			return nil
		}
		if err := stream.Send(&master_pb.KeepConnectedResponse{}); err != nil {
			return err
		}
	}
}

func waitForStreams(t *testing.T, streams *atomic.Int32, want int32, within time.Duration, why string) {
	t.Helper()
	deadline := time.Now().Add(within)
	for streams.Load() < want {
		if time.Now().After(deadline) {
			t.Fatalf("%s: %d streams after %v, want %d", why, streams.Load(), within, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A follower that has not seen the election yet still names the master the
// client just left because it stopped answering, and dialing that master
// again would only wait out another timeout: the client leaves it out of
// later cycles until the skip is over, and goes to the follower once it is
// elected.
func TestTryAllMastersLeavesOutAMasterThatJustWentSilent(t *testing.T) {
	setMasterSilenceTimeout(t, testSilence)
	setSilentMasterSkip(t, 8*time.Second)
	stopped := &pulsingMaster{period: testPulse, pulses: 3}
	stoppedAddr := withHttpPort(startFakeMasterServer(t, stopped), 1)
	follower := &electingFollower{period: testPulse, leader: stoppedAddr}
	followerAddr := withHttpPort(startFakeMasterServer(t, follower), 2)
	mc := newTestMasterClient(stoppedAddr, followerAddr)
	keepConnected(t, mc)

	waitForMaster(t, mc, stoppedAddr, 5*time.Second, "the first master in the list leads")
	waitForStreams(t, &follower.streams, 3, 10*time.Second, "the client did not keep asking the follower")
	if n := stopped.streams.Load(); n != 1 {
		t.Fatalf("the master that went silent was dialed %d times while the follower still named it, want once", n)
	}

	follower.elected.Store(true)
	waitForMaster(t, mc, followerAddr, 5*time.Second, "the client did not go to the elected follower")
	if n := stopped.streams.Load(); n != 1 {
		t.Fatalf("the master that went silent was dialed %d times, want once", n)
	}
}

// With no other master to try, a master that went silent is dialed again.
func TestTryAllMastersRedialsAnOnlyMasterThatWentSilent(t *testing.T) {
	setMasterSilenceTimeout(t, testSilence)
	setSilentMasterSkip(t, time.Hour)
	only := &pulsingMaster{period: testPulse, pulses: 3}
	mc := newTestMasterClient(startFakeMasterServer(t, only))
	keepConnected(t, mc)

	waitForStreams(t, &only.streams, 2, 10*time.Second, "the only master was not dialed again after it went silent")
}

// A listed master whose default grpc port refuses, while the master serves on
// another, is still reached through a hint that names that port.
func TestTryAllMastersFollowsAHintToAnotherGrpcPortOfAFailedMaster(t *testing.T) {
	leader := &pulsingMaster{failAfterAnswer: true}
	_, port, _ := net.SplitHostPort(startFakeMasterServer(t, leader).ToGrpcAddress())
	grpcPort, _ := strconv.Atoi(port)
	closed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer closed.Close()
	closedPort := closed.Addr().(*net.TCPAddr).Port
	if closedPort <= 10000 {
		t.Skipf("test setup: port %d leaves no http port 10000 below it", closedPort)
	}
	// The default grpc port of listed is the closed one.
	listed := pb.ServerAddress(fmt.Sprintf("127.0.0.1:%d", closedPort-10000))
	hinted := pb.ServerAddress(fmt.Sprintf("127.0.0.1:%d.%d", closedPort-10000, grpcPort))
	followerAddr := withHttpPort(startFakeMasterServer(t, &redirectingMaster{leader: hinted}), 1)
	// Closed only now, or the follower could be given the same port.
	closed.Close()

	newTestMasterClient(listed, followerAddr).tryAllMasters(context.Background())

	if n := leader.streams.Load(); n != 1 {
		t.Fatalf("the leader behind the hint was dialled %d times, want once", n)
	}
}

// Each master left for silence keeps its own skip: one more going silent does
// not end the skip of an earlier one, and with every master left for silence
// none is left out.
func TestMasterClientSkipsEachSilentMasterUntilItsOwnSkipIsOver(t *testing.T) {
	masters := []pb.ServerAddress{"a.example.com:9333", "b.example.com:9333", "c.example.com:9333"}
	mc := newTestMasterClient(masters...)

	mc.leftSilentMaster(masters[0])
	mc.leftSilentMaster(masters[1])
	if !mc.skipsSilentMaster(masters[0], masters) || !mc.skipsSilentMaster(masters[1], masters) {
		t.Fatal("a master left for silence is no longer left out once another one went silent")
	}
	if mc.skipsSilentMaster(masters[2], masters) {
		t.Fatal("a master that did not go silent is left out")
	}

	mc.leftSilentMaster(masters[2])
	for _, m := range masters {
		if mc.skipsSilentMaster(m, masters) {
			t.Fatalf("with every master left for silence, %s is still left out", m)
		}
	}
}

// A skip that runs out during a cycle does not keep the client from the master
// any longer: a hint to it later in the same cycle is followed.
func TestTryAllMastersFollowsAHintToASilentMasterOnceItsSkipIsOver(t *testing.T) {
	silent := &pulsingMaster{failAfterAnswer: true}
	silentAddr := withHttpPort(startFakeMasterServer(t, silent), 1)
	follower := &redirectingMaster{leader: silentAddr, delay: 500 * time.Millisecond}
	followerAddr := withHttpPort(startFakeMasterServer(t, follower), 2)
	mc := newTestMasterClient(silentAddr, followerAddr)
	mc.silentMasters = map[string]time.Time{silentAddr.ToHttpAddress(): time.Now().Add(200 * time.Millisecond)}

	mc.tryAllMasters(context.Background())

	if n := silent.streams.Load(); n != 1 {
		t.Fatalf("the master whose skip ran out was dialled %d times, want once through the hint", n)
	}
}
