package filer

import (
	"bytes"
	"context"
	"math"
	"net"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

func TestOffsetOfMost(t *testing.T) {
	const s = time.Second
	for _, tc := range []struct {
		name  string
		ahead []time.Duration
		asked int
		want  time.Duration
		known bool
	}{
		{"nobody answers", nil, 5, 0, false},
		{"one other, about the same", []time.Duration{s / 10}, 1, s / 10, true},
		{"one other, far off", []time.Duration{140 * s}, 1, 0, false},
		{"two others that agree", []time.Duration{140 * s, 140*s + s/10}, 2, 140 * s, true},
		{"this one is far ahead", []time.Duration{-140 * s, -140 * s, -140*s - s/10}, 3, -140 * s, true},
		{"two others that do not agree", []time.Duration{140 * s, 70 * s}, 2, 0, false},
		{"one other far off", []time.Duration{140 * s, 0}, 2, 0, true},
		{"four of six", []time.Duration{0, 140 * s, 140 * s, 140 * s, 140 * s}, 5, 140 * s, true},
		{"three of six", []time.Duration{0, 0, 140 * s, 140 * s, 140 * s}, 5, 0, false},
		{"two of six, the others do not answer", []time.Duration{0}, 5, 0, false},
		{"four of six, the others do not answer", []time.Duration{0, 0, 0}, 5, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, known := offsetOfMost(tc.ahead, tc.asked)
			if known != tc.known || known && got != tc.want {
				t.Fatalf("offset = %v (known: %v), want %v (%v)", got, known, tc.want, tc.known)
			}
		})
	}
}

// The clock of the host is set. In the test, it is the last reading that is off.
func TestWhenTheHostsClockIsSet(t *testing.T) {
	const s = time.Second
	for _, tc := range []struct {
		name         string
		offset, step time.Duration
		others       []time.Duration // after it
		want         time.Duration
	}{
		{"wrong", 0, -140 * s, []time.Duration{140 * s, 140 * s, 140 * s}, 140 * s},
		{"wrong, and nobody answers", 0, -140 * s, nil, 140 * s},
		{"wrong, and the others do not agree", 0, 140 * s, []time.Duration{-140 * s, 70 * s, 20 * s}, -140 * s},
		{"right", 140 * s, 140 * s, []time.Duration{0, 0, 0}, 0},
		{"right, and nobody answers", 140 * s, 140 * s, nil, 0},
		{"like the clocks of the others", 0, -140 * s, []time.Duration{0, 0, 0}, 0},
		{"by next to nothing", 0, -s / 10, nil, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host := readHostClock()
			last := clockReading{at: host.at.Add(-tc.step), running: host.running}
			ask := func() ([]time.Duration, int) { return tc.others, 3 }
			clock := logClock{ask: ask, offset: tc.offset, last: last}
			clock.confirmed = time.Now()
			for _, when := range []string{"first", "next"} {
				if ahead := clock.now().Sub(time.Now()); (ahead - tc.want).Abs() > s {
					t.Fatalf("the %s stamp is %v ahead of the host's clock, want %v", when, ahead, tc.want)
				}
			}
			if set := tc.step.Abs() > s; clock.due() != set {
				t.Fatalf("it asks again soon: %v, want %v", !set, set)
			}
		})
	}
}

// What the others say of a clock that is set while they are asked is about the time
// it had before.
func TestTheHostsClockIsSetDuringACheck(t *testing.T) {
	const step = 140 * time.Second
	read := readHostClock
	t.Cleanup(func() { readHostClock = read })
	var clock logClock
	clock.check(func() ([]time.Duration, int) { return []time.Duration{0, 0, 0}, 3 })
	if clock.check(func() ([]time.Duration, int) {
		readHostClock = func() clockReading {
			set := read()
			set.at = set.at.Add(-step)
			return set
		}
		return []time.Duration{0, 0, 0}, 3
	}) {
		t.Fatal("it goes by that")
	}
	clock.ask = func() ([]time.Duration, int) { return []time.Duration{step, step, step}, 3 }
	if ahead := clock.now().Sub(readHostClock().at); (ahead - step).Abs() > time.Second {
		t.Fatalf("the next stamp is %v ahead of the host's clock, want %v", ahead, step)
	}
}

// Small differences between two checks do not move the clock.
func TestOffsetDoesNotGoBackAndForth(t *testing.T) {
	const ms = time.Millisecond
	var clock logClock
	for i, tc := range []struct{ measured, want time.Duration }{
		{400 * ms, 0}, {499 * ms, 0}, {501 * ms, 501 * ms}, {499 * ms, 501 * ms}, {700 * ms, 501 * ms}, {800 * ms, 800 * ms},
		{600 * ms, 800 * ms}, {400 * ms, 0}, {-600 * ms, -600 * ms}, {-300 * ms, 0}, {140000 * ms, 140000 * ms}, {140001 * ms, 140000 * ms}, {0, 0},
	} {
		if clock.setOffset(tc.measured); clock.offset != tc.want {
			t.Fatalf("offset = %v after %v was measured (%d), want %v", clock.offset, tc.measured, i, tc.want)
		}
	}
}

// setHostClockWrong makes the clock of f's host be off by ahead, as the others see it.
func setHostClockWrong(f *Filer, ahead time.Duration) {
	f.metaLogInflight.clock.ask = func() ([]time.Duration, int) { return nil, 3 }
	f.metaLogInflight.clock.offset = -ahead
}

// The readers of the log skip a chunk whose time is long before what they look for. How
// long its file is kept goes by the clock of the host, as it does for all files.
func TestLogChunkIsNotOlderThanItsStamps(t *testing.T) {
	const off = 140 * time.Second
	for _, tc := range []struct {
		name          string
		before, after time.Duration // how far the host is known to be ahead when stamping, and when writing
	}{
		{"host behind", -off, -off},
		{"host ahead", off, off},
		{"host found to be behind after stamping", 0, -off},
		{"host found to be ahead after stamping", 0, off},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			f, _, _ := newMetaLogUploadFiler(t)
			if err := f.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: SystemLogDir + "/", Ttl: "1m"}); err != nil {
				t.Fatal(err)
			}
			setHostClockWrong(f, tc.before)
			stamp := f.metaLogInflight.stamp()
			setHostClockWrong(f, tc.after)
			if err := f.appendToFile(ctx, string(appendTestLog), []byte("an event"), stamp); err != nil {
				t.Fatalf("append to a log that is kept for a minute: %v", err)
			}
			entry, err := f.FindEntry(ctx, appendTestLog)
			if err != nil {
				t.Fatalf("find the log after that: %v", err)
			}
			if kept := time.Until(entry.Crtime.Add(time.Minute)); kept < 50*time.Second || kept > time.Minute {
				t.Errorf("the log is kept for %v, want a minute", kept)
			}
			latest := max(stamp, f.Now().UnixNano()) + int64(time.Second)
			if chunk := entry.GetChunks()[0]; chunk.ModifiedTsNs < stamp || chunk.ModifiedTsNs > latest {
				t.Errorf("the chunk is %v later than the stamp in it", time.Duration(chunk.ModifiedTsNs-stamp))
			}
		})
	}
}

func TestClockLead(t *testing.T) {
	const ms = int64(time.Millisecond)
	start := time.Now()
	type claim struct {
		at     time.Duration
		leadMs int64
	}
	for _, tc := range []struct {
		name   string
		claims []claim
		at     time.Duration
		want   int64
	}{
		{"no peer ahead", []claim{{0, -5}, {0, -1}}, 0, 0},
		{"the fastest peer counts", []claim{{0, 3}, {0, 5}, {0, -7}}, 0, 5},
		{"a late claim takes nothing back", []claim{{0, 5}, {time.Second, -300}}, time.Second, 5},
		{"nor does one in the next window", []claim{{0, 5}, {61 * time.Second, -300}}, 61 * time.Second, 5},
		{"a clock set back is followed two windows on", []claim{{0, 5}, {61 * time.Second, 1}, {121 * time.Second, 1}}, 121 * time.Second, 1},
		{"a peer that says nothing still counts", []claim{{0, 5}}, 119 * time.Second, 5},
		{"but not for more than two windows", []claim{{0, 5}}, 120 * time.Second, 0},
		{"a clock far off is not followed", []claim{{0, 501}, {0, 5}}, 0, 5},
		{"nor does the lead last longer when this clock is set back", []claim{{time.Hour, 5}, {0, 1}, {61 * time.Second, 1}}, 121 * time.Second, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var inflight metaLogInflight
			peer := peerClock{peer: "peer:8888", inflight: &inflight}
			for _, c := range tc.claims {
				now := start.Add(c.at)
				peer.claim(now.UnixNano()+c.leadMs*ms, now)
			}
			if got := inflight.lead.ns(start.Add(tc.at)); got != tc.want*ms {
				t.Fatalf("lead = %v, want %dms", time.Duration(got), tc.want)
			}
		})
	}
}

// While a peer's stream is behind, it brings events but no claims.
func TestClockLeadWhileAPeerIsBehind(t *testing.T) {
	var inflight metaLogInflight
	fast := peerClock{peer: "fast:8888", inflight: &inflight}
	other := peerClock{peer: "other:8888", inflight: &inflight}
	at := time.Now()
	claim := func(p *peerClock, lead time.Duration) { p.claim(at.Add(lead).UnixNano(), at) }
	everySecondFor := func(d time.Duration, do func()) {
		for end := at.Add(d); at.Before(end); at = at.Add(time.Second) {
			do()
		}
	}
	expect := func(want time.Duration, when string) {
		t.Helper()
		if got := time.Duration(inflight.lead.ns(at)); got != want {
			t.Fatalf("lead = %v %s, want %v", got, when, want)
		}
	}

	// The window is well under way when the fast peer sends its last claims.
	everySecondFor(45*time.Second, func() { claim(&other, -3*time.Millisecond) })
	claim(&fast, 5*time.Millisecond)
	claim(&fast, -time.Second) // was held up on the way
	everySecondFor(10*time.Minute, func() {
		fast.event(at)
		claim(&other, -3*time.Millisecond)
		expect(5*time.Millisecond, "while the fast peer is behind")
	})
	everySecondFor(time.Minute, func() {
		fast.event(at)
		claim(&fast, 5*time.Millisecond)
	})
	everySecondFor(2*clockLeadWindow, func() {
		fast.event(at)
		claim(&fast, time.Millisecond)
	})
	everySecondFor(10*time.Minute, func() {
		fast.event(at)
		expect(time.Millisecond, "while it is behind again, two windows after its clock was set back")
	})
	everySecondFor(2*clockLeadWindow, func() { claim(&fast, time.Second) })
	everySecondFor(10*time.Minute, func() {
		fast.event(at)
		expect(0, "while it is behind, two windows after its clock went too far ahead")
	})
	claim(&fast, 5*time.Millisecond)
	expect(5*time.Millisecond, "after its clock was set right")
	at = at.Add(-time.Hour)
	everySecondFor(10*time.Minute, func() {
		fast.event(at)
		expect(5*time.Millisecond, "while it is behind, after this clock was set back")
	})
	everySecondFor(2*clockLeadWindow, func() { other.event(at) })
	expect(0, "two windows after the fast peer is gone")
}

// storeWithDeleteHook runs during while an entry is being deleted.
type storeWithDeleteHook struct {
	*stubFilerStore
	during func()
}

func (s *storeWithDeleteHook) DeleteEntry(ctx context.Context, p util.FullPath) error {
	s.during()
	return s.stubFilerStore.DeleteEntry(ctx, p)
}

// The deletion of a file under a remote mount is noted before it is stamped. It
// must be newer than the create before it, whose event can still arrive, or a
// read would bring the file back from the remote.
func TestRemoteDeletionIsNewerThanTheCreateBeforeIt(t *testing.T) {
	f, store := newMountedTestFiler(t, "stub_tomb_clock", nil, 0)
	now := time.Now()
	f.metaLogInflight.followClock(int64(300*time.Millisecond), now)

	file := &Entry{FullPath: "/buckets/mybucket/a.txt"}
	f.releaseEntryCommitTsNs(f.stampEntryCommitTsNs(file))
	noted := false
	f.Store = NewFilerStoreWrapper(&storeWithDeleteHook{store, func() {
		f.onMetadataChangeEvent(&filer_pb.SubscribeMetadataResponse{Directory: "/buckets/mybucket", TsNs: file.CommitTsNs, EventNotification: &filer_pb.EventNotification{NewEntry: file.ToProtoEntry()}})
		noted = f.isRemoteDeletionPending(context.Background(), file.FullPath, "/buckets/mybucket")
	}})
	if err := f.doDeleteEntryMetaAndData(context.Background(), file, false, false, nil); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if !noted {
		t.Fatal("the event of the create before it lifted the deletion")
	}
}

// fastPeer is a filer with a store of its own whose clock is ahead. It has just
// written a file, claims its time, and ends the subscription. One whose stream is
// behind claims its time first, and then brings older writes of the file, on and on.
type fastPeer struct {
	filer_pb.UnimplementedSeaweedFilerServer
	lead      time.Duration
	most      time.Duration // the lead of the masters, if there are any
	batched   bool
	behind    time.Duration
	writtenAt int64
}

func (p *fastPeer) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{Signature: 7}, nil
}

func (p *fastPeer) TraverseBfsMetadata(*filer_pb.TraverseBfsMetadataRequest, filer_pb.SeaweedFiler_TraverseBfsMetadataServer) error {
	return nil
}

func (p *fastPeer) SubscribeLocalMetadata(_ *filer_pb.SubscribeMetadataRequest, stream filer_pb.SeaweedFiler_SubscribeLocalMetadataServer) error {
	if p.behind > 0 {
		if err := stream.Send(&filer_pb.SubscribeMetadataResponse{TsNs: time.Now().Add(p.lead).UnixNano()}); err != nil {
			return err
		}
		for ; ; time.Sleep(time.Millisecond) {
			if err := stream.Send(overwriteEvent("/dir", "file", time.Now().Add(p.lead-p.behind).UnixNano(), "written on the fast filer")); err != nil {
				return err
			}
		}
	}
	p.writtenAt = time.Now().Add(p.lead).UnixNano()
	write := overwriteEvent("/dir", "file", p.writtenAt, "written on the fast filer")
	claim := &filer_pb.SubscribeMetadataResponse{TsNs: time.Now().Add(p.lead).UnixNano()}
	if p.batched {
		claim = &filer_pb.SubscribeMetadataResponse{Events: []*filer_pb.SubscribeMetadataResponse{claim}}
	}
	for _, resp := range []*filer_pb.SubscribeMetadataResponse{write, claim} {
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
	return status.Error(codes.Unavailable, "the test peer stops here")
}

func serveTestPeer(t *testing.T, peer filer_pb.SeaweedFilerServer) pb.ServerAddress {
	return serveForTest(t, func(server *grpc.Server) { filer_pb.RegisterSeaweedFilerServer(server, peer) })
}

func serveForTest(t *testing.T, register func(*grpc.Server)) pb.ServerAddress {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := grpc.NewServer()
	register(server)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	return pb.NewServerAddressWithGrpcPort("127.0.0.1:1", listener.Addr().(*net.TCPAddr).Port)
}

// askedClock is the clock of a master or a filer that is asked for the time: how far
// it is ahead, or noAnswer.
type askedClock struct {
	atomic.Int64
	silent atomic.Int32 // how often it does not answer at first
}

const noAnswer = math.MinInt64

func (c *askedClock) tell() (tsNs int64, err error) {
	if c.silent.Add(-1) >= 0 || c.Load() == noAnswer {
		return 0, status.Error(codes.Unavailable, "no answer")
	}
	return time.Now().UnixNano() + c.Load(), nil
}

type clockTestMaster struct {
	master_pb.UnimplementedSeaweedServer
	askedClock
}

func (m *clockTestMaster) Ping(context.Context, *master_pb.PingRequest) (*master_pb.PingResponse, error) {
	tsNs, err := m.tell()
	return &master_pb.PingResponse{StartTimeNs: tsNs}, err
}

type clockTestFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	askedClock
	token string // what it wants to see, if not empty
}

func (p *clockTestFiler) Ping(ctx context.Context, _ *filer_pb.PingRequest) (*filer_pb.PingResponse, error) {
	if md, _ := metadata.FromIncomingContext(ctx); p.token != "" && !slices.Equal(md.Get("authorization"), []string{p.token}) {
		return nil, status.Error(codes.Unauthenticated, "the token has expired")
	}
	tsNs, err := p.tell()
	return &filer_pb.PingResponse{StartTimeNs: tsNs}, err
}

// serveTestMasters starts masters to ask for the time.
func serveTestMasters(t *testing.T, count int) (discovery pb.ServerDiscovery, clocks []*askedClock) {
	masters := make(map[string]pb.ServerAddress)
	for range count {
		master := &clockTestMaster{}
		address := serveForTest(t, func(server *grpc.Server) { master_pb.RegisterSeaweedServer(server, master) })
		masters[string(address)] = address
		clocks = append(clocks, &master.askedClock)
	}
	return *pb.NewServiceDiscoveryFromMap(masters), clocks
}

// addTestMasters gives f, which NewFiler did not make, masters to ask for the time.
func addTestMasters(t *testing.T, f *Filer, count int) (clocks []*askedClock) {
	masters, clocks := serveTestMasters(t, count)
	f.GrpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	f.MasterClient = wdclient.NewMasterClient(f.GrpcDialOption, "", cluster.FilerType, "self:8888", "", "", masters)
	return clocks
}

// newFilerOfMost returns a filer with three masters whose clocks are ahead of the host's.
func newFilerOfMost(t *testing.T, ahead time.Duration) *Filer {
	masters, clocks := serveTestMasters(t, 3)
	for _, clock := range clocks {
		clock.Store(int64(ahead))
	}
	dialOptions := &DialOptions{Filer: grpc.WithTransportCredentials(insecure.NewCredentials())}
	return NewFiler(masters, dialOptions, "10.0.0.1:8888", "", "", "", "", 255, nil)
}

// A filer whose host's clock is far off stamps by the time of the masters and the
// other filers, from its first change on.
func TestAFilerFarOffGoesByTheTimeOfMost(t *testing.T) {
	const farOff = 140 * time.Second
	f := newReplayTestFiler(newStubFilerStore())
	clocks := addTestMasters(t, f, 2)
	var filers []pb.ServerAddress
	nodes := []*master_pb.ClusterNodeUpdate{{Address: "self:8888"}}
	for range 2 {
		peer := &clockTestFiler{token: "for a ping"}
		clocks = append(clocks, &peer.askedClock)
		filers = append(filers, serveTestPeer(t, peer))
		nodes = append(nodes, &master_pb.ClusterNodeUpdate{Address: string(filers[len(filers)-1])})
	}
	// The peers find the token expired that goes by the clock of the host.
	withToken := func(token string) func(context.Context) context.Context {
		return func(ctx context.Context) context.Context {
			return metadata.AppendToOutgoingContext(ctx, "authorization", token)
		}
	}
	f.PeerContext, f.PeerPingContext = withToken("for ten seconds"), withToken("for a ping")
	set := func(clocks []*askedClock, ahead time.Duration) {
		for _, clock := range clocks {
			clock.Store(int64(ahead))
		}
	}
	check := func() {
		t.Helper()
		for range 10 { // an answer can be late on a busy machine
			if f.checkClock(filers) {
				return
			}
		}
		t.Fatal("most answer, and it does not take their time")
	}
	expect := func(want time.Duration, when string) {
		t.Helper()
		if ahead := f.Now().Sub(time.Now()); (ahead - want).Abs() > time.Second {
			t.Fatalf("%s, its time is %v ahead of the host's clock, want %v", when, ahead, want)
		}
	}

	started := time.Now()
	f.startedTsNs = started.UnixNano()
	set(clocks[1:], farOff) // of five, one has the same wrong time
	clocks[1].silent.Store(1)
	f.StartClock("self:8888", nodes)
	expect(farOff, "after the start")
	if !f.metaLogInflight.clock.due() {
		t.Fatal("it does not ask again soon, although the clock of the host is wrong")
	}
	if ahead := time.Unix(0, f.startedTsNs).Sub(started); ahead < farOff-time.Second {
		t.Fatalf("it says that it started %v after the host's clock did, want %v", ahead, farOff)
	}
	first := &Entry{FullPath: "/dir/file"}
	f.releaseEntryCommitTsNs(f.stampEntryCommitTsNs(first))
	if ahead := time.Unix(0, first.CommitTsNs).Sub(started); ahead < farOff-time.Second {
		t.Fatalf("its first change is stamped %v ahead, want %v", ahead, farOff)
	}

	set(clocks[1:], noAnswer)
	f.checkClock(filers)
	expect(farOff, "while only the one with the same wrong time answers")
	set(clocks[:2], 0)
	check()
	expect(0, "once most have the time of the host")
	if f.metaLogInflight.clock.due() {
		t.Fatal("it asks all the time, although the clock of the host is right")
	}
	set(clocks[1:2], noAnswer)
	set(clocks[2:], farOff)
	f.checkClock(filers)
	expect(0, "while as many have another time")
}

// What a filer saves of its log's clock, and what it goes on from when it starts
// again, are by the time of most, too.
func TestTheKeptClockGoesByTheTimeOfMost(t *testing.T) {
	for name, most := range map[string]time.Duration{"ahead": 140 * time.Second, "behind": -140 * time.Second} {
		t.Run(name, func(t *testing.T) {
			store := newStubFilerStore()
			for _, run := range []string{"first", "second"} {
				f := newFilerOfMost(t, most)
				t.Cleanup(func() { close(f.deletionQuit) })
				f.SetStore(store)
				f.StartClock("10.0.0.1:8888", nil)
				for what, tsNs := range map[string]int64{"start": f.startedTsNs, "stamp": f.LogFenceTsNs()} {
					if ahead := time.Until(time.Unix(0, tsNs)); (ahead - most).Abs() > 5*time.Second {
						t.Errorf("%s run: its %s is %v ahead of the host's clock, want %v", run, what, ahead, most)
					}
				}
				f.keepMetaLogClock(0)
			}
		})
	}
}

// A start can wait for the masters for longer than the log buffer waits to flush. The
// log that the last shutdown kept is not to be stamped by the host's clock then.
func TestTheRestoredLogIsFlushedByTheTimeOfMost(t *testing.T) {
	const most = -140 * time.Second
	store := newStubFilerStore()
	kept := time.Now().Add(-time.Hour).UnixNano()
	last := &Filer{Store: NewFilerStoreWrapper(store)}
	if err := last.keepUnflushedMetaLog(encodeLogRecord(t, &filer_pb.LogEntry{TsNs: kept, Data: []byte("event")})); err != nil {
		t.Fatal(err)
	}

	f := newFilerOfMost(t, most)
	f.LocalMetaLogBuffer.ShutdownLogBuffer()
	const logFile = SystemLogDir + "/2026-01-01/00-00.00000001"
	f.LocalMetaLogBuffer = log_buffer.NewLogBuffer("local", time.Hour, func(_ *log_buffer.LogBuffer, _, stopTime time.Time, _ []byte, _, _ int64) {
		if err := f.commitAppendedChunk(context.Background(), logFile, &filer_pb.FileChunk{FileId: "1,01"}, 0, stopTime.UnixNano()); err != nil {
			t.Error(err)
		}
	}, nil, nil)
	t.Cleanup(func() {
		close(f.deletionQuit)
		f.LocalMetaLogBuffer.ShutdownLogBuffer()
	})
	f.SetStore(store)
	f.LocalMetaLogBuffer.ForceFlush()
	f.StartClock("10.0.0.1:8888", nil)
	f.LocalMetaLogBuffer.ForceFlush()

	entry, err := f.FindEntry(context.Background(), logFile)
	if err != nil {
		t.Fatalf("the restored log is not flushed: %v", err)
	}
	for what, tsNs := range map[string]int64{"flushed chunk": entry.GetChunks()[0].ModifiedTsNs, "next stamp": f.LogFenceTsNs()} {
		if ahead := time.Until(time.Unix(0, tsNs)); (ahead - most).Abs() > 5*time.Second {
			t.Errorf("the %s is %v ahead of the host's clock, want %v", what, ahead, most)
		}
	}
}

// follow returns a filer with a store of its own, and its subscription to p.
func (p *fastPeer) follow(t *testing.T) (f *Filer, subscribe func(stop chan struct{}) error) {
	address := serveTestPeer(t, p)
	f = newReplayTestFiler(newStubFilerStore())
	if p.most != 0 {
		for _, clock := range addTestMasters(t, f, 3) {
			clock.Store(int64(p.most))
		}
		f.StartClock("self:8888", nil)
	}
	ma := newTestAggregator()
	ma.filer = f
	ma.grpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	ma.MetaLogBuffer = log_buffer.NewLogBuffer("aggregated", time.Minute, nil, nil, nil)
	t.Cleanup(ma.MetaLogBuffer.ShutdownLogBuffer)
	return f, func(stop chan struct{}) error {
		_, err := ma.doSubscribeToOneFiler(f, "self:8888", address, 0, stop)
		return err
	}
}

// A file is written on a filer whose clock is ahead, and then on this one. The
// peer keeps the version with the higher stamp, so this one's must be higher.
func TestChangeAfterAFasterFilersIsTheNewerOne(t *testing.T) {
	for name, peer := range map[string]*fastPeer{
		"single claim":                   {lead: 300 * time.Millisecond},
		"claim in a batch":               {lead: 300 * time.Millisecond, batched: true},
		"far ahead, but not of most":     {lead: 140*time.Second + 300*time.Millisecond, most: 140 * time.Second},
		"the same with claim in a batch": {lead: 140*time.Second + 300*time.Millisecond, most: 140 * time.Second, batched: true},
	} {
		t.Run(name, func(t *testing.T) {
			f, subscribe := peer.follow(t)
			if err := subscribe(make(chan struct{})); err == nil {
				t.Fatal("the subscription did not end")
			}
			path := util.FullPath("/dir/file")
			replicated, err := f.Store.FindEntry(context.Background(), path)
			if err != nil || replicated.CommitTsNs != peer.writtenAt {
				t.Fatalf("the peer's file is not here: %+v, %v", replicated, err)
			}

			next := &Entry{FullPath: path, Content: []byte("written here next")}
			f.releaseEntryCommitTsNs(f.stampEntryCommitTsNs(next))
			fast := newReplayTestFiler(newStubFilerStore())
			if err := fast.Store.InsertEntry(context.Background(), replicated); err != nil {
				t.Fatalf("insert: %v", err)
			}
			if err := fast.Replay(overwriteEvent("/dir", "file", next.CommitTsNs, string(next.Content))); err != nil {
				t.Fatalf("replay: %v", err)
			}
			if kept, err := fast.Store.FindEntry(context.Background(), path); err != nil || string(kept.Content) != string(next.Content) {
				t.Fatalf("the fast filer keeps %q (%v), stamped %v after the write here", kept.Content, err, time.Duration(peer.writtenAt-next.CommitTsNs))
			}
		})
	}
}

// The same with a peer whose stream is behind, for longer than a claim counts.
func TestChangeAfterAFasterFilersThatIsBehindIsTheNewerOne(t *testing.T) {
	window := clockLeadWindow
	clockLeadWindow = 50 * time.Millisecond
	f, subscribe := (&fastPeer{lead: 400 * time.Millisecond, behind: 200 * time.Millisecond}).follow(t)
	stop, ended := make(chan struct{}), make(chan error, 1)
	go func() { ended <- subscribe(stop) }()
	defer func() {
		close(stop)
		<-ended
		clockLeadWindow = window
	}()

	path := util.FullPath("/dir/file")
	deadline := time.Now().Add(10 * time.Second)
	for claimed := false; ; time.Sleep(3 * clockLeadWindow) {
		replicated, err := f.Store.FindEntry(context.Background(), path)
		next := &Entry{FullPath: path}
		f.releaseEntryCommitTsNs(f.stampEntryCommitTsNs(next))
		if claimed && err == nil && next.CommitTsNs > replicated.CommitTsNs {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("a change made here never is the newer one: the peer's is %+v, %v", replicated, err)
		}
		// The file came after the claim, which by the next round is out of date.
		claimed = claimed || err == nil
	}
}

// localStubStore is a store that only this filer can use.
type localStubStore struct{ *stubFilerStore }

func (localStubStore) GetName() string { return "leveldb2" }

// The clock cannot be set back here. Instead the first run reports through a time
// that is still to come, so the clock is behind that when the next run starts.
func TestFilerThatStartsWithItsClockBehindStampsAboveWhatItReported(t *testing.T) {
	var store FilerStore = newStubFilerStore()
	start := func(host pb.ServerAddress) *Filer {
		f := NewFiler(pb.ServerDiscovery{}, nil, host, "", "", "", "", 255, nil)
		f.SetStore(store)
		f.StartClock(host, nil)
		followSelf(f, host)
		return f
	}
	stop := func(f *Filer) {
		f.flushCancel() // there is no master to flush the log to
		f.Shutdown()
	}
	wantJustAbove := func(when string, stamp, reached int64) {
		t.Helper()
		if ahead := time.Duration(stamp - reached); ahead <= 0 || ahead > time.Second {
			t.Fatalf("%s: the stamp is %v above what was reported", when, ahead)
		}
	}

	first := start("10.0.0.1:8888")
	// what a filer stamps right after its start is covered already
	if _, err := store.KvGet(context.Background(), []byte(first.metaLogClockKey())); err != nil {
		t.Fatalf("nothing is saved yet when the clock is started: %v", err)
	}
	reported := first.LocalDeliveredThroughTsNs(time.Now().Add(5 * time.Minute).UnixNano())
	stop(first)

	second := start("10.0.0.2:8888") // a pod has another address
	stamp := second.LogFenceTsNs()
	wantJustAbove("restarted", stamp, reported)
	if second.startedTsNs <= reported {
		t.Fatal("log files of the first run count as written since the start of the second")
	}
	stop(second)

	third := start("10.0.0.3:8888")
	t.Cleanup(func() { close(third.deletionQuit) })
	saved := third.LogFenceTsNs()
	wantJustAbove("restarted again", saved, stamp)
	third.keepMetaLogClock(LogFlushInterval)
	third.LogFenceTsNs() // is lost with the crash that follows

	fourth := start("10.0.0.4:8888")
	wantJustAbove("restarted after a crash", fourth.LogFenceTsNs(), saved+int64(time.Second))
	fourth.keepMetaLogClock(LogFlushInterval)
	t.Cleanup(func() { close(fourth.deletionQuit) })
	fifth := start("10.0.0.5:8888")
	wantJustAbove("restarted after another crash", fifth.LogFenceTsNs(), saved+int64(2*time.Second))
	stop(fifth)
	kept, _ := store.KvGet(context.Background(), []byte(fifth.metaLogClockKey()))
	fifth.keepMetaLogClock(LogFlushInterval) // the loop can still be at it
	if late, _ := store.KvGet(context.Background(), []byte(fifth.metaLogClockKey())); !bytes.Equal(late, kept) {
		t.Fatal("a save after the last one of a run replaces it")
	}

	// A local store is this filer's whatever its host is called now, here as the
	// port is part of that. In another store it can be another filer's.
	for _, c := range []struct {
		store FilerStore
		own   bool
	}{{localStubStore{newStubFilerStore()}, true}, {newStubFilerStore(), false}} {
		store = c.store
		before := start("10.0.0.7:8888")
		reported := before.LocalDeliveredThroughTsNs(time.Now().Add(5 * time.Minute).UnixNano())
		stop(before)
		renamed := start("10.0.0.7:8889")
		if above := renamed.LogFenceTsNs() > reported; above != c.own {
			t.Fatalf("a filer with another name in store %s goes on after what the last one reported: %v", store.GetName(), above)
		}
		stop(renamed)
	}

	// with the right clock a crash does not put the stamps ahead of it
	store = newStubFilerStore()
	sixth := start("10.0.0.6:8888")
	t.Cleanup(func() { close(sixth.deletionQuit) })
	sixth.LogFenceTsNs()
	sixth.keepMetaLogClock(LogFlushInterval)
	seventh := start("10.0.0.8:8888")
	if ahead := time.Duration(seventh.LogFenceTsNs() - time.Now().UnixNano()); ahead > 0 {
		t.Fatalf("the stamps start %v ahead of a clock that is right", ahead)
	}
	stop(seventh)
}
