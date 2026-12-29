package filer

import (
	"bytes"
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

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
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, peer)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	return pb.NewServerAddressWithGrpcPort("127.0.0.1:1", listener.Addr().(*net.TCPAddr).Port)
}

// follow returns a filer with a store of its own, and its subscription to p.
func (p *fastPeer) follow(t *testing.T) (f *Filer, subscribe func(stop chan struct{}) error) {
	address := serveTestPeer(t, p)
	f = newReplayTestFiler(newStubFilerStore())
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
	for name, batched := range map[string]bool{"single claim": false, "claim in a batch": true} {
		t.Run(name, func(t *testing.T) {
			peer := &fastPeer{lead: 300 * time.Millisecond, batched: batched}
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
	// what a filer stamps right after it got its store is covered already
	if _, err := store.KvGet(context.Background(), []byte(first.metaLogClockKey())); err != nil {
		t.Fatalf("nothing is saved yet when the store is set: %v", err)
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
