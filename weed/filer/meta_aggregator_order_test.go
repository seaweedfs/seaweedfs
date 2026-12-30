package filer

import (
	"bytes"
	"context"
	"math/rand"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

// backlogPeer is a filer on the same store. It brings what it logged, claims to
// have delivered everything through a time, and ends the subscription.
type backlogPeer struct {
	filer_pb.UnimplementedSeaweedFilerServer
	backlog []*filer_pb.SubscribeMetadataResponse
	through int64
}

func (p *backlogPeer) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{}, nil
}

func (p *backlogPeer) SubscribeLocalMetadata(_ *filer_pb.SubscribeMetadataRequest, stream filer_pb.SeaweedFiler_SubscribeLocalMetadataServer) error {
	for _, event := range p.backlog {
		if err := stream.Send(event); err != nil {
			return err
		}
	}
	return stream.Send(&filer_pb.SubscribeMetadataResponse{TsNs: p.through})
}

func newOrderTestAggregator(t *testing.T, peers ...pb.ServerAddress) *MetaAggregator {
	ma := newTestAggregator()
	ma.grpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	ma.MetaLogBuffer = log_buffer.NewLogBuffer("aggregated", time.Minute, nil, nil, nil)
	t.Cleanup(ma.MetaLogBuffer.ShutdownLogBuffer)
	for _, peer := range peers {
		ma.initPeerWatermark(peer)
	}
	return ma
}

// appended returns the positions of the events in the aggregated log.
func appended(t *testing.T, ma *MetaAggregator) (positions []int64) {
	t.Helper()
	_, _, err := ma.MetaLogBuffer.LoopProcessLogData("test", log_buffer.NewMessagePosition(1, log_buffer.EvictionGatedOffset), 0,
		func() bool { return false }, func(logEntry *filer_pb.LogEntry) (bool, error) {
			positions = append(positions, logEntry.TsNs)
			return false, nil
		})
	if err != nil {
		t.Fatalf("read the aggregated log: %v", err)
	}
	return positions
}

func expectAppended(t *testing.T, ma *MetaAggregator, when string, want ...int64) {
	t.Helper()
	if got := appended(t, ma); !slices.Equal(got, want) {
		t.Fatalf("the aggregated log has %v %s, want %v", got, when, want)
	}
}

// expectAppendedWhileWaiting is expectAppended for as long as the event of
// waitingTsNs is younger than waitingEventsMaxAge: once it is not, the release
// timer may have appended it.
func expectAppendedWhileWaiting(t *testing.T, ma *MetaAggregator, waitingTsNs int64, want ...int64) {
	t.Helper()
	got := appended(t, ma)
	if ma.filer.Now().Before(time.Unix(0, waitingTsNs).Add(waitingEventsMaxAge)) && !slices.Equal(got, want) {
		t.Fatalf("the aggregated log has %v while the event of %d waits, want %v", got, waitingTsNs, want)
	}
}

// deliver does what the stream of a peer does with an event.
func deliver(t *testing.T, ma *MetaAggregator, peer pb.ServerAddress, tsNs int64) int64 {
	t.Helper()
	position, err := ma.addPeerEvent(deleteEvent("/dir", "file", tsNs), nil)
	if err != nil {
		t.Fatalf("add the event: %v", err)
	}
	ma.advancePeerWatermark(peer, tsNs)
	return position
}

// A file is deleted through one filer and then made again through another. The
// subscribers need the delete first, whichever filer's backlog comes first.
func TestAggregatedLogIsInTheOrderOfTime(t *testing.T) {
	now := time.Now()
	deletedAt, madeAt := now.Add(-20*time.Second).UnixNano(), now.Add(-10*time.Second).UnixNano()
	deleted := &backlogPeer{backlog: []*filer_pb.SubscribeMetadataResponse{deleteEvent("/dir", "file", deletedAt)}, through: now.UnixNano()}
	made := &backlogPeer{backlog: []*filer_pb.SubscribeMetadataResponse{overwriteEvent("/dir", "file", madeAt, "again")}, through: now.UnixNano()}
	for name, order := range map[string][]*backlogPeer{"the delete comes first": {deleted, made}, "the create comes first": {made, deleted}} {
		t.Run(name, func(t *testing.T) {
			var peers []pb.ServerAddress
			for _, peer := range order {
				peers = append(peers, serveTestPeer(t, peer))
			}
			ma := newOrderTestAggregator(t, peers...)
			ma.filer = newReplayTestFiler(newStubFilerStore())
			for _, peer := range peers {
				if _, err := ma.doSubscribeToOneFiler(ma.filer, "self:8888", peer, now.Add(-time.Minute).UnixNano(), make(chan struct{})); err != nil {
					t.Fatalf("subscribe: %v", err)
				}
			}
			expectAppended(t, ma, "after both backlogs", deletedAt, madeAt)
		})
	}
}

// A peer on another store starts from its own offset, not from the resume point
// it was given. Past that point, what it logged before the offset is only on
// disk, so the ring serves no cursor below the offset.
func TestPeerStartingPastItsResumePointIsANewStart(t *testing.T) {
	now := time.Now()
	resumeAt := now.Add(-time.Minute).UnixNano()
	for name, offsetAt := range map[string]int64{
		"offset past the resume point":   now.Add(-30 * time.Second).UnixNano(),
		"offset before the resume point": now.Add(-90 * time.Second).UnixNano(),
	} {
		t.Run(name, func(t *testing.T) {
			peer := serveTestPeer(t, &backlogPeer{through: now.UnixNano()})
			ma := newOrderTestAggregator(t, peer)
			ma.filer = newReplayTestFiler(newStubFilerStore())
			ma.filer.Signature = 1
			if err := ma.updateOffset(ma.filer, peer, 0, offsetAt); err != nil {
				t.Fatalf("save the offset: %v", err)
			}
			if _, err := ma.doSubscribeToOneFiler(ma.filer, "self:8888", peer, resumeAt, make(chan struct{})); err != nil {
				t.Fatalf("subscribe: %v", err)
			}
			want := int64(0)
			if offsetAt > resumeAt {
				want = offsetAt
			}
			if got := ma.NewPeerStartTsNs(); got != want {
				t.Errorf("new peer start %d, want %d", got, want)
			}
		})
	}
}

func TestPeerEventWaitsForThePeersBehind(t *testing.T) {
	a, b := pb.ServerAddress("a:8888"), pb.ServerAddress("b:8888")
	ma := newOrderTestAggregator(t, a, b)
	at := time.Now().UnixNano()

	deliver(t, ma, a, at)
	expectAppended(t, ma, "while one peer has said nothing")
	ma.advancePeerWatermark(b, at-1)
	expectAppended(t, ma, "while that peer can still bring an earlier event")
	if waiting, through := ma.FirstWaitingEventTsNs(), ma.PeerLowWatermarkTsNs(); waiting != at || through != at-1 {
		t.Fatalf("the first waiting event is of %d and the log complete through %d, want %d and %d", waiting, through, at, at-1)
	}
	advanced := ma.DeliveryWatermarkAdvancedChan()
	ma.advancePeerWatermark(b, at)
	expectAppended(t, ma, "after the peer got there", at)
	if waiting, through := ma.FirstWaitingEventTsNs(), ma.PeerLowWatermarkTsNs(); waiting != 0 || through != at || !closed(advanced) {
		t.Fatalf("the first waiting event is of %d, the log complete through %d, its readers woken: %v", waiting, through, closed(advanced))
	}
}

// A peer that is silent holds the events of the others back no longer than it
// holds back the subscribers.
func TestPeerEventWaitsNoLongerThanTheSubscribers(t *testing.T) {
	a, silent := pb.ServerAddress("a:8888"), pb.ServerAddress("silent:8888")
	ma := newOrderTestAggregator(t, a, silent)
	old := time.Now().Add(-waitingEventsMaxAge - time.Second).UnixNano()
	aging := time.Now().Add(-waitingEventsMaxAge + time.Second).UnixNano()

	deliver(t, ma, a, old)
	deliver(t, ma, a, aging)
	expectAppendedWhileWaiting(t, ma, aging, old)
	time.Sleep(time.Until(time.Unix(0, aging).Add(waitingEventsMaxAge + time.Millisecond)))
	ma.advancePeerWatermark(a, aging) // says nothing new
	expectAppended(t, ma, "when the other one is as old", old, aging)
}

// An event that waited long enough is appended also when no peer reports
// anything after it came.
func TestAgedPeerEventIsAppendedWithoutAPeerReport(t *testing.T) {
	a, silent := pb.ServerAddress("a:8888"), pb.ServerAddress("silent:8888")
	ma := newOrderTestAggregator(t, a, silent)
	aging := time.Now().Add(-waitingEventsMaxAge + time.Second).UnixNano()

	deliver(t, ma, a, aging)
	expectAppendedWhileWaiting(t, ma, aging)
	for deadline := time.Now().Add(10 * time.Second); len(appended(t, ma)) == 0 && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
	}
	expectAppended(t, ma, "once it waited long enough", aging)
}

// How long an event waited is told by the clock that its stamp is on.
func TestAgeOfAPeerEventWhenTheHostsClockIsWrong(t *testing.T) {
	a, silent := pb.ServerAddress("a:8888"), pb.ServerAddress("silent:8888")
	for _, ahead := range []time.Duration{-140 * time.Second, 140 * time.Second} {
		t.Run(ahead.String(), func(t *testing.T) {
			ma := newOrderTestAggregator(t, a, silent)
			ma.filer = &Filer{}
			setHostClockWrong(ma.filer, ahead)
			old := ma.filer.Now().Add(-waitingEventsMaxAge).UnixNano()
			aging := ma.filer.Now().Add(-waitingEventsMaxAge + time.Second).UnixNano()

			deliver(t, ma, a, old)
			deliver(t, ma, a, aging)
			expectAppendedWhileWaiting(t, ma, aging, old)
			for deadline := time.Now().Add(10 * time.Second); len(appended(t, ma)) < 2 && time.Now().Before(deadline); {
				time.Sleep(10 * time.Millisecond)
			}
			expectAppended(t, ma, "once the other one waited long enough", old, aging)
		})
	}
}

// The shutdown leaves no release timer behind.
func TestShutdownStopsTheWaitingRelease(t *testing.T) {
	a, silent := pb.ServerAddress("a:8888"), pb.ServerAddress("silent:8888")
	ma := newOrderTestAggregator(t, a, silent)
	deliver(t, ma, a, time.Now().UnixNano())
	ma.Shutdown()
	if ma.waitingReleaseTimer.Stop() {
		t.Fatal("the release timer is still set after the shutdown")
	}
}

// The events that wait take only so much memory. Past that, the earliest wait no
// longer.
func TestWaitingEventsTakeLimitedMemory(t *testing.T) {
	a, silent := pb.ServerAddress("a:8888"), pb.ServerAddress("silent:8888")
	ma := newOrderTestAggregator(t, a, silent)
	const others = waitingEventsMaxBytes - 10
	ma.waitingBytes = others
	at := time.Now().UnixNano()
	for i, want := range [][]int64{nil, {at}, {at, at + 1}} {
		if _, err := ma.addPeerEvent(deleteEvent("/dir", "file", at+int64(i)), make([]byte, 10)); err != nil {
			t.Fatalf("add the event: %v", err)
		}
		ma.advancePeerWatermark(a, at+int64(i))
		expectAppended(t, ma, "while one peer is silent", want...)
	}
	if waiting, through := ma.FirstWaitingEventTsNs(), ma.PeerLowWatermarkTsNs(); waiting != at+2 || through != 0 {
		t.Fatalf("the first waiting event is of %d and the log complete through %d, want %d and 0", waiting, through, at+2)
	}
	ma.advancePeerWatermark(silent, at+2)
	expectAppended(t, ma, "after the peer got there", at, at+1, at+2)
	if ma.waitingBytes != others {
		t.Fatalf("%d bytes count as waiting, want %d", ma.waitingBytes, others)
	}
}

// An event that is late, because its peer was silent for too long, still comes to
// the subscribers.
func TestLatePeerEventIsAppendedAtTheEnd(t *testing.T) {
	a, b := pb.ServerAddress("a:8888"), pb.ServerAddress("b:8888")
	ma := newOrderTestAggregator(t, a, b)
	at := time.Now().UnixNano()
	ma.advancePeerWatermark(b, at)
	deliver(t, ma, a, at)
	if position := deliver(t, ma, b, at-1000); position != at+1 {
		t.Fatalf("the late event is at %d, want %d", position, at+1)
	}
	expectAppended(t, ma, "after the late event", at, at+1)
}

// A peer that comes back releases many events at once. Between two holds of the
// lock, the log must not count as complete beyond what is in it.
func TestWaitingEventsAreAppendedInBatches(t *testing.T) {
	a, b := pb.ServerAddress("a:8888"), pb.ServerAddress("b:8888")
	ma := newOrderTestAggregator(t, a, b)
	start := time.Now().UnixNano()
	const events = 2*waitingEventsBatch + 1
	for i := range int64(events) {
		deliver(t, ma, a, start+i)
	}
	ma.peerWatermarks[b] = start + events
	for _, batch := range []struct {
		appended int
		through  int64
		more     bool
	}{
		{waitingEventsBatch, start + waitingEventsBatch - 1, true},
		{2 * waitingEventsBatch, start + 2*waitingEventsBatch - 1, true},
		{events, start + events - 1, false},
	} {
		more := ma.appendWaitingEventsBatch()
		if got, through := len(appended(t, ma)), ma.PeerLowWatermarkTsNs(); more != batch.more || got != batch.appended || through != batch.through {
			t.Fatalf("%d events in the log, complete through start+%d, more: %v; want %d, start+%d, %v", got, through-start, more, batch.appended, batch.through-start, batch.more)
		}
	}
	if positions := appended(t, ma); !slices.IsSorted(positions) {
		t.Fatalf("not in the order of time: %v", positions)
	}
}

func TestAppendedMoveWakesTheSubscribersOfItsTarget(t *testing.T) {
	a := pb.ServerAddress("a:8888")
	ma := newOrderTestAggregator(t, a)
	ma.MetaLogBuffer.SetSubscriberWakeFilter("target", func(dir []byte) bool { return bytes.Equal(dir, []byte("/target")) })
	target := ma.MetaLogBuffer.RegisterSubscriber("target")
	defer ma.MetaLogBuffer.UnregisterSubscriber("target")

	at := time.Now().UnixNano()
	move := overwriteEvent("/dir", "file", at, "moved")
	move.EventNotification.NewParentPath = "/target"
	if _, err := ma.addPeerEvent(move, nil); err != nil {
		t.Fatalf("add the move: %v", err)
	}
	if len(target) != 0 {
		t.Fatal("woken before the move was in the log")
	}
	ma.advancePeerWatermark(a, at)
	if len(target) != 1 {
		t.Fatal("not woken by the move")
	}
}

// Whatever the peers deliver when, the log is in the order of time, and complete
// through the low watermark at any moment.
func TestAggregatedLogIsCompleteThroughTheLowWatermark(t *testing.T) {
	peers := []pb.ServerAddress{"a:8888", "b:8888", "c:8888"}
	ma := newOrderTestAggregator(t, peers...)
	const eventsPerPeer = 2000
	all := make([]int64, eventsPerPeer*len(peers))
	start := time.Now().UnixNano()
	for i := range all {
		all[i] = start + int64(i)
	}

	var streams sync.WaitGroup
	for p, peer := range peers {
		streams.Go(func() {
			for i := p; i < len(all); i += len(peers) {
				if _, err := ma.addPeerEvent(deleteEvent("/dir", "file", all[i]), nil); err != nil {
					t.Errorf("add the event: %v", err)
				}
				ma.advancePeerWatermark(peer, all[i])
				if rand.Intn(100) == 0 {
					time.Sleep(time.Millisecond)
				}
			}
			ma.advancePeerWatermark(peer, all[len(all)-1])
		})
	}
	defer streams.Wait()
	done := make(chan struct{})
	go func() {
		streams.Wait()
		close(done)
	}()
	for finished := false; !finished; {
		finished = closed(done)
		complete := int(max(ma.PeerLowWatermarkTsNs()-start+1, 0))
		got := appended(t, ma)
		if len(got) < complete || !slices.Equal(got, all[:len(got)]) || finished && len(got) != len(all) {
			t.Fatalf("complete through event %d of %d, but %d are in the log, in the order of time: %v", complete, len(all), len(got), slices.IsSorted(got))
		}
	}
}

// The buckets of a dead filer have new owners, which sent its last events again.
// Nothing waits for it, and what it brings later of these buckets is left out.
func TestNoEventWaitsForAReplacedPeer(t *testing.T) {
	now := time.Now()
	heardAt, at := now.Add(-20*time.Second).UnixNano(), now.Add(-10*time.Second).UnixNano()
	dead := &backlogPeer{through: now.Add(time.Minute).UnixNano(), backlog: []*filer_pb.SubscribeMetadataResponse{
		deleteEvent("/buckets/taken/dir", "file", heardAt+1),
		deleteEvent("/buckets/other", "file", heardAt+2),
		deleteEvent("/buckets/taken", "file", now.Add(time.Minute).UnixNano()),
	}}
	a, b := pb.ServerAddress("a:8888"), serveTestPeer(t, dead)
	ma := newOrderTestAggregator(t, a, b)
	ma.filer = newReplayTestFiler(newStubFilerStore())
	ma.filer.DirBucketsPath = "/buckets"
	stop := make(chan struct{})
	ma.peerChans[b] = stop
	ma.advancePeerWatermark(b, heardAt)
	deliver(t, ma, a, at)

	taken := map[string]bool{"taken": true}
	if ma.DropDeadPeer(b, taken) {
		t.Fatal("dropped a peer that answers")
	}
	expectAppended(t, ma, "while the peer answers")
	ma.notePeerUnreachable(b, stop, now.UnixNano())
	if !ma.DropDeadPeer(b, taken) {
		t.Fatal("still waits for a peer that is gone")
	}
	expectAppended(t, ma, "once the buckets have new owners", at)
	if through := ma.PeerLowWatermarkTsNs(); through != at {
		t.Fatalf("the log is complete through %d, want %d", through, at)
	}

	if _, err := ma.doSubscribeToOneFiler(ma.filer, "self:8888", b, heardAt, stop); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	ma.advancePeerWatermark(a, now.Add(2*time.Minute).UnixNano())
	got := appended(t, ma)
	if len(got) != 3 || got[0] != at || got[1] <= at || got[2] != now.Add(time.Minute).UnixNano() {
		t.Fatalf("the aggregated log has %v after the peer is back, want the late event of the other bucket and the new one behind %d", got, at)
	}
}

// The events that the new owners sent again are those up to now, by the clock that
// their stamps are on.
func TestReplacedPeerWhenTheHostsClockIsWrong(t *testing.T) {
	a, dead := pb.ServerAddress("a:8888"), pb.ServerAddress("dead:8888")
	for _, ahead := range []time.Duration{-140 * time.Second, 140 * time.Second} {
		t.Run(ahead.String(), func(t *testing.T) {
			ma := newOrderTestAggregator(t, a, dead)
			ma.filer = &Filer{DirBucketsPath: "/buckets"}
			setHostClockWrong(ma.filer, ahead)
			if !ma.DropDeadPeer(dead, map[string]bool{"taken": true}) {
				t.Fatal("still waits for a peer that is gone")
			}
			now := ma.filer.Now()
			if !ma.isSuperseded(dead, deleteEvent("/buckets/taken", "file", now.Add(-10*time.Second).UnixNano())) {
				t.Error("an event of before comes in again")
			}
			if ma.isSuperseded(dead, deleteEvent("/buckets/taken", "file", now.Add(10*time.Second).UnixNano())) {
				t.Error("a new event is left out")
			}
		})
	}
}

func TestEventsSinceHasTheWaitingOnes(t *testing.T) {
	now := time.Now().UnixNano()
	a, b := pb.ServerAddress("a:8888"), pb.ServerAddress("b:8888")
	ma := newOrderTestAggregator(t, a, b)
	for _, tsNs := range []int64{now - 30, now - 20, now - 10} {
		event := deleteEvent("/dir", "file", tsNs)
		data, _ := proto.Marshal(event)
		if _, err := ma.addPeerEvent(event, data); err != nil {
			t.Fatal(err)
		}
		ma.advancePeerWatermark(a, tsNs)
	}
	ma.advancePeerWatermark(b, now-20)
	expectAppended(t, ma, "as far as b is", now-30, now-20)
	var got []int64
	if err := ma.EventsSince(now-20, func(event *filer_pb.SubscribeMetadataResponse) { got = append(got, event.TsNs) }); err != nil {
		t.Fatal(err)
	}
	slices.Sort(got)
	if !slices.Equal(got, []int64{now - 20, now - 10}) {
		t.Fatalf("got the events %v of %d", got, now)
	}
}
