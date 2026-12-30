package weed_server

import (
	"context"

	"errors"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// sentRecord snapshots what a Send delivered at call time - the sender clears
// the envelope's Events after a batched Send, so asserting on the retained
// pointer would miss the nesting.
type sentRecord struct {
	hasNotification bool
	tsNs            int64
	flushedTsNs     int64
	nested          int
	nestedControl   int
}

// gatedRecordingStream blocks its first Send until the gate opens, letting a
// test queue several messages into the pipelined sender deterministically.
type gatedRecordingStream struct {
	gate     chan struct{}
	gateOnce sync.Once
	records  []sentRecord
}

func (s *gatedRecordingStream) Send(msg *filer_pb.SubscribeMetadataResponse) error {
	rec := sentRecord{
		hasNotification: msg.EventNotification != nil,
		tsNs:            msg.TsNs,
		flushedTsNs:     msg.FlushedTsNs,
		nested:          len(msg.Events),
	}
	for _, nested := range msg.Events {
		if nested.EventNotification == nil || nested.FlushedTsNs != 0 {
			rec.nestedControl++
		}
	}
	s.records = append(s.records, rec)
	s.gateOnce.Do(func() { <-s.gate })
	return nil
}

// TestPipelinedSenderControlMessagesNeverNested pins the batching rule flush
// reports rely on: a control message (nil EventNotification - a flush report
// or an idle heartbeat) must never ride in a batch's Events tail, where the
// peer aggregator's nil-guard would drop its watermark state. A starved flush
// watermark looks stalled, and the settled-horizon escape would then allow
// reads past it.
func TestPipelinedSenderControlMessagesNeverNested(t *testing.T) {
	stream := &gatedRecordingStream{gate: make(chan struct{})}
	sender := newPipelinedSender(context.Background(), stream, 16, true, "local")

	oldTs := time.Now().Add(-time.Hour).UnixNano()
	if err := sender.Send(makeEvent("/d", "e1", oldTs)); err != nil {
		t.Fatalf("send e1: %v", err)
	}
	// While the stream is blocked on e1, queue a batchable backlog event, a
	// flush report, and another event - the drain loop sees them together.
	if err := sender.Send(makeEvent("/d", "e2", oldTs+1)); err != nil {
		t.Fatalf("send e2: %v", err)
	}
	if err := sender.Send(&filer_pb.SubscribeMetadataResponse{FlushedTsNs: 123}); err != nil {
		t.Fatalf("send flush report: %v", err)
	}
	if err := sender.Send(makeEvent("/d", "e3", oldTs+2)); err != nil {
		t.Fatalf("send e3: %v", err)
	}
	close(stream.gate)
	if err := sender.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	events, flushReports := 0, 0
	for _, rec := range stream.records {
		if rec.nestedControl > 0 {
			t.Fatalf("control message nested in a batch: %+v", rec)
		}
		if rec.hasNotification {
			events += 1 + rec.nested
		}
		if rec.flushedTsNs != 0 {
			flushReports++
			if rec.hasNotification || rec.nested != 0 {
				t.Fatalf("flush report not sent solo: %+v", rec)
			}
			if rec.flushedTsNs != 123 {
				t.Fatalf("flush report watermark = %d, want 123", rec.flushedTsNs)
			}
		}
	}
	if events != 3 {
		t.Fatalf("delivered %d events, want 3", events)
	}
	if flushReports != 1 {
		t.Fatalf("delivered %d flush reports, want 1", flushReports)
	}
}

// TestIdleHeartbeatCappedByInflightStamp pins the delivery-claim cap: an idle
// heartbeat on the LOCAL stream is a delivery-completeness claim the peer
// aggregator turns into its delivery low-watermark, so it must not claim past
// an event that is stamped but not yet appended to the local buffer.
func TestIdleHeartbeatCappedByInflightStamp(t *testing.T) {
	lb := log_buffer.NewLogBuffer("hb-cap-test", time.Minute, nil, nil, nil)
	defer lb.ShutdownLogBuffer()
	f := &filer.Filer{LocalMetaLogBuffer: lb}
	fs := &FilerServer{filer: f}
	req := &filer_pb.SubscribeMetadataRequest{ClientSupportsIdleHeartbeat: true}

	// Caught up, nothing in flight: heartbeat carries a current timestamp.
	s := &collectingStream{}
	got := fs.maybeSendIdleHeartbeat(req, s, lb, 0, 0, 0)
	if len(s.messages) != 1 || s.messages[0].TsNs <= 0 {
		t.Fatalf("baseline heartbeat missing: msgs=%d", len(s.messages))
	}
	if got != s.messages[0].TsNs {
		// pacing returns the wall time it sent at; the claim may be lower
		// only when something is in flight, which it is not here
		t.Fatalf("baseline: returned %d, sent claim %d", got, s.messages[0].TsNs)
	}

	// An in-flight stamp caps the claim just below the stamp.
	stampTsNs := f.StampMetaLogInflightForTest()
	s = &collectingStream{}
	fs.maybeSendIdleHeartbeat(req, s, lb, 0, 0, 0)
	if len(s.messages) != 1 {
		t.Fatalf("capped heartbeat missing: msgs=%d", len(s.messages))
	}
	if s.messages[0].TsNs != stampTsNs-1 {
		t.Fatalf("heartbeat claim=%d, want in-flight floor %d", s.messages[0].TsNs, stampTsNs-1)
	}
	if s.messages[0].FlushedTsNs != stampTsNs-1 {
		t.Fatalf("flush claim=%d, want in-flight floor %d", s.messages[0].FlushedTsNs, stampTsNs-1)
	}
	f.DoneMetaLogInflightForTest(stampTsNs)
}

// aheadMaster has a clock that is this far ahead.
type aheadMaster struct {
	master_pb.UnimplementedSeaweedServer
	ahead time.Duration
}

func (m *aheadMaster) Ping(context.Context, *master_pb.PingRequest) (*master_pb.PingResponse, error) {
	return &master_pb.PingResponse{StartTimeNs: time.Now().Add(m.ahead).UnixNano()}, nil
}

// setTimeOfMost has the filer ask two masters for the time, whose clock is this far
// ahead of the host's.
func setTimeOfMost(t *testing.T, f *filer.Filer, ahead time.Duration) {
	masters := make(map[string]pb.ServerAddress)
	for range 2 {
		port := serveGrpc(t, func(s *grpc.Server) { master_pb.RegisterSeaweedServer(s, &aheadMaster{ahead: ahead}) })
		address := pb.NewServerAddressWithGrpcPort("127.0.0.1:1", port)
		masters[string(address)] = address
	}
	f.GrpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	f.MasterClient = wdclient.NewMasterClient(f.GrpcDialOption, "", cluster.FilerType, "self:8888", "", "", *pb.NewServiceDiscoveryFromMap(masters))
	f.StartClock("self:8888", nil)
}

// TestIdleHeartbeatGoesByTheTimeOfMost: the claims of a filer whose host's clock is
// far behind would hold back the changes of all filers.
func TestIdleHeartbeatGoesByTheTimeOfMost(t *testing.T) {
	const ahead = 140 * time.Second
	lb := log_buffer.NewLogBuffer("hb-clock-test", time.Minute, nil, nil, nil)
	defer lb.ShutdownLogBuffer()
	f := &filer.Filer{LocalMetaLogBuffer: lb, Store: filer.NewFilerStoreWrapper(newRenameTestStore())}
	setTimeOfMost(t, f, ahead)
	fs := &FilerServer{filer: f}
	req := &filer_pb.SubscribeMetadataRequest{ClientSupportsIdleHeartbeat: true}

	s := &collectingStream{}
	fs.maybeSendIdleHeartbeat(req, s, lb, 0, 0, 0)
	fs.maybeSendFlushReport(req, s, time.Now().Add(time.Hour).UnixNano()) // the last was sent before the clock was set back
	if len(s.messages) != 2 {
		t.Fatalf("sent %d messages, want a heartbeat and a flush report", len(s.messages))
	}
	for name, claim := range map[string]int64{
		"delivered":         s.messages[0].TsNs,
		"flushed":           s.messages[0].FlushedTsNs,
		"flushed, reported": s.messages[1].FlushedTsNs,
	} {
		if got := time.Until(time.Unix(0, claim)); (got - ahead).Abs() > time.Second {
			t.Errorf("%s through %v ahead of the host's clock, want %v", name, got, ahead)
		}
	}
}

// TestResolveAggReadHoldTsNs pins the aggregated delivery hold point: a
// subscriber may not read past the peers' delivery low-watermark (a source
// that is still catching up may merge older events in late), except that a
// watermark stalled beyond the settled horizon stops holding delivery back.
func TestResolveAggReadHoldTsNs(t *testing.T) {
	now := time.Date(2026, 7, 29, 12, 0, 0, 0, time.UTC).UnixNano()
	horizon := metadataGapSettledHorizon
	ago := func(d time.Duration) int64 { return now - int64(d) }

	cases := []struct {
		name        string
		watermarkNs int64
		wantHoldNs  int64
	}{
		{
			// Healthy: all peers signalled recently → deliver up to the watermark.
			name:        "healthy watermark ahead of horizon",
			watermarkNs: ago(2 * time.Second),
			wantHoldNs:  ago(2 * time.Second),
		},
		{
			// A peer stalled long ago: liveness escape takes over at the horizon.
			name:        "stalled watermark falls back to horizon",
			watermarkNs: ago(30 * time.Minute),
			wantHoldNs:  ago(horizon),
		},
		{
			// No signal from some peer yet (fresh cluster join): completeness
			// unknown → horizon bounds the hold.
			name:        "unknown watermark falls back to horizon",
			watermarkNs: 0,
			wantHoldNs:  ago(horizon),
		},
		{
			// Watermark exactly at the horizon: either bound gives the same
			// answer; pin the equality behavior.
			name:        "watermark exactly at horizon",
			watermarkNs: ago(horizon),
			wantHoldNs:  ago(horizon),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := resolveAggReadHoldTsNs(tc.watermarkNs, now, horizon)
			if got != tc.wantHoldNs {
				t.Fatalf("hold=%d want %d", got, tc.wantHoldNs)
			}
		})
	}
}

// TestLocalReaderLeavesStampsToTheTimeOfMost: stamps stay above what a reader of the
// local log was told is flushed, so it is told by the clock that gives the stamps.
func TestLocalReaderLeavesStampsToTheTimeOfMost(t *testing.T) {
	const ahead = -time.Hour
	h := newSubscribeHarness(t)
	setTimeOfMost(t, h.f, ahead)
	first := h.f.Now().UnixNano()
	r := h.subscribe(first-1, nil)
	h.append(first)
	waitForEvents(t, r, []int64{first}, 5*time.Second)

	stamp := h.f.StampMetaLogInflightForTest()
	h.f.DoneMetaLogInflightForTest(stamp)
	if got := time.Until(time.Unix(0, stamp)); (got - ahead).Abs() > time.Second {
		t.Errorf("a change is stamped %v ahead of the host's clock, want %v", got, ahead)
	}
}

// Asking for the hold takes a lock that all subscribers and all peer streams
// share, so it is not done for an entry that the last answer lets through. An
// entry is never held on an old answer.
func TestLastKnownHoldAsksOnlyForLaterEntries(t *testing.T) {
	watermark, joins, asked := int64(100), int64(0), 0
	hold := lastKnownHold(func() int64 { asked++; return watermark }, func() int64 { return joins })
	check := func(entryTsNs int64, wantHeld bool, wantAsked int) {
		t.Helper()
		if held := entryTsNs > hold(entryTsNs); held != wantHeld || asked != wantAsked {
			t.Fatalf("entry %d with the watermark at %d: held %v after asking %d times, want %v after %d", entryTsNs, watermark, held, asked, wantHeld, wantAsked)
		}
	}
	for entryTsNs := int64(1); entryTsNs <= 100; entryTsNs++ {
		check(entryTsNs, false, 1)
	}
	check(101, true, 2)
	check(101, true, 3)
	watermark = 200
	check(101, false, 4)
	check(200, false, 4)
	watermark, joins = 0, 1 // the peer may still bring an entry from before 150
	check(150, true, 5)
	watermark = 300
	check(150, false, 6)
	check(300, false, 6)
}

func TestPreviousMinuteEndTsNs(t *testing.T) {
	ts := time.Date(2026, 7, 29, 12, 34, 56, 789, time.UTC)
	want := time.Date(2026, 7, 29, 12, 33, 59, 999999999, time.UTC).UnixNano()
	if got := previousMinuteEndTsNs(ts.UnixNano()); got != want {
		t.Fatalf("got %d want %d", got, want)
	}
	// A timestamp exactly on a minute boundary bounds to the end of the
	// preceding minute.
	onBoundary := time.Date(2026, 7, 29, 12, 34, 0, 0, time.UTC)
	wantBoundary := time.Date(2026, 7, 29, 12, 33, 59, 999999999, time.UTC).UnixNano()
	if got := previousMinuteEndTsNs(onBoundary.UnixNano()); got != wantBoundary {
		t.Fatalf("boundary: got %d want %d", got, wantBoundary)
	}
}

// TestAggWatermarkHoldRewindRedelivers pins the rewind invariant SubscribeMetadata
// relies on: when a read is held at an entry (errHeldByPeerWatermark), resuming
// from heldAtTsNs-1 re-delivers exactly the held entry and nothing before it —
// positions are exclusive, so the -1 keeps the held entry ahead of the cursor.
func TestAggWatermarkHoldRewindRedelivers(t *testing.T) {
	lb := log_buffer.NewLogBuffer("agg-hold", 10*time.Minute,
		func(logBuffer *log_buffer.LogBuffer, startTime, stopTime time.Time, buf []byte, minOffset, maxOffset int64) {
		},
		func(startPosition log_buffer.MessagePosition, stopTsNs int64, eachLogEntryFn log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error) {
			return startPosition, false, nil
		},
		func() {})
	defer lb.ShutdownLogBuffer()

	base := time.Now().Add(-time.Second)
	ts1 := base.UnixNano()
	ts2 := base.Add(100 * time.Millisecond).UnixNano()
	for i, ts := range []int64{ts1, ts2} {
		if err := lb.AddLogEntryToBuffer(&filer_pb.LogEntry{TsNs: ts, Data: []byte{byte(i)}, Key: []byte("k"), Offset: int64(i)}); err != nil {
			t.Fatalf("add %d: %v", i, err)
		}
	}

	holdTsNs := ts1 // ts2 is beyond the hold point
	var heldAtTsNs int64
	var delivered []int64
	guarded := func(logEntry *filer_pb.LogEntry) (bool, error) {
		if logEntry.TsNs > holdTsNs {
			heldAtTsNs = logEntry.TsNs
			return false, errHeldByPeerWatermark
		}
		delivered = append(delivered, logEntry.TsNs)
		return false, nil
	}

	start := log_buffer.NewMessagePosition(ts1-1, -2)
	_, _, err := lb.LoopProcessLogData("hold-test", start, 0, func() bool { return false }, guarded)
	if !errors.Is(err, errHeldByPeerWatermark) {
		t.Fatalf("want held error, got %v", err)
	}
	if len(delivered) != 1 || delivered[0] != ts1 {
		t.Fatalf("before hold: delivered %v, want [%d]", delivered, ts1)
	}
	if heldAtTsNs != ts2 {
		t.Fatalf("heldAt=%d want %d", heldAtTsNs, ts2)
	}

	// Release the hold and resume from just below the held entry: it must be
	// re-delivered exactly once, without re-delivering ts1.
	holdTsNs = ts2
	delivered = nil
	resume := log_buffer.NewMessagePosition(heldAtTsNs-1, -2)
	_, _, err = lb.LoopProcessLogData("hold-test-resume", resume, 0, func() bool { return false }, guarded)
	if err != nil && !errors.Is(err, log_buffer.ResumeFromDiskError) {
		t.Fatalf("resume: %v", err)
	}
	if len(delivered) != 1 || delivered[0] != ts2 {
		t.Fatalf("after release: delivered %v, want [%d]", delivered, ts2)
	}
}

// TestAggMemoryHoldResumeSendsNothingTwice pins the memory-hold rewind of the
// aggregated loop: a ring read held at an entry resumes with the gated cursor
// at aggMemoryHoldResumeTsNs, and the resumed read delivers the held entry
// once and nothing delivered before it. The ring reads gated cursors
// inclusively, so resuming at the last delivered entry (as the loop did) sends
// it again; under writes an aggregated subscriber holds on almost every event,
// so almost every event was sent twice.
func TestAggMemoryHoldResumeSendsNothingTwice(t *testing.T) {
	lb := log_buffer.NewLogBuffer("agg-mem-hold", 10*time.Minute,
		func(logBuffer *log_buffer.LogBuffer, startTime, stopTime time.Time, buf []byte, minOffset, maxOffset int64) {
		},
		func(startPosition log_buffer.MessagePosition, stopTsNs int64, eachLogEntryFn log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error) {
			return startPosition, false, nil
		},
		func() {})
	defer lb.ShutdownLogBuffer()

	ts1 := time.Now().Add(-time.Second).UnixNano()
	ts2 := ts1 + 1000
	ts3 := ts1 + 2000
	for i, ts := range []int64{ts1, ts2, ts3} {
		if err := lb.AddLogEntryToBuffer(&filer_pb.LogEntry{TsNs: ts, Data: []byte{byte(i)}, Key: []byte("k"), Offset: int64(i)}); err != nil {
			t.Fatalf("add %d: %v", i, err)
		}
	}

	holdTsNs := ts1
	var heldAtTsNs, deliveredUpToTsNs int64
	var delivered []int64
	guarded := func(logEntry *filer_pb.LogEntry) (bool, error) {
		if logEntry.TsNs > holdTsNs {
			heldAtTsNs = logEntry.TsNs
			return false, errHeldByPeerWatermark
		}
		delivered = append(delivered, logEntry.TsNs)
		deliveredUpToTsNs = logEntry.TsNs
		return false, nil
	}
	read := func(name string, from int64) []int64 {
		t.Helper()
		delivered = nil
		_, _, err := lb.LoopProcessLogData(name, log_buffer.NewMessagePosition(from, gapResumeCursorOffset), 0, func() bool { return false }, guarded)
		if err != nil && !errors.Is(err, errHeldByPeerWatermark) && !errors.Is(err, log_buffer.ResumeFromDiskError) {
			t.Fatalf("%s: %v", name, err)
		}
		return delivered
	}

	if got := read("first", ts1-1); len(got) != 1 || got[0] != ts1 || heldAtTsNs != ts2 {
		t.Fatalf("first read: delivered %v held at %d, want [%d] held at %d", got, heldAtTsNs, ts1, ts2)
	}
	// Characterization: the gated cursor is inclusive, which is why resuming at
	// the last delivered entry re-sent it.
	holdTsNs = ts2
	if got := read("at-last-delivered", deliveredUpToTsNs); len(got) != 2 || got[0] != ts1 {
		t.Fatalf("a gated cursor at %d should re-read it: delivered %v", ts1, got)
	}

	// The loop's resume: the held entry once, then the next hold.
	deliveredUpToTsNs, heldAtTsNs = ts1, ts2 // the state the first read left
	holdTsNs = ts2
	if got := read("resume", aggMemoryHoldResumeTsNs(deliveredUpToTsNs, heldAtTsNs)); len(got) != 1 || got[0] != ts2 || heldAtTsNs != ts3 {
		t.Fatalf("resume: delivered %v held at %d, want [%d] held at %d", got, heldAtTsNs, ts2, ts3)
	}
	holdTsNs = ts3
	if got := read("resume-again", aggMemoryHoldResumeTsNs(deliveredUpToTsNs, heldAtTsNs)); len(got) != 1 || got[0] != ts3 {
		t.Fatalf("second resume: delivered %v, want [%d]", got, ts3)
	}
}

// TestAggMemoryHoldResumeAfterBumpedArrival: the ring stamps an out-of-order
// arrival one past its newest entry, so a hold on it resumes at the entry
// delivered just before. The resumed read must not send that entry again.
func TestAggMemoryHoldResumeAfterBumpedArrival(t *testing.T) {
	lb := log_buffer.NewLogBuffer("agg-mem-hold-bumped", 10*time.Minute, nil, nil, func() {})
	defer lb.ShutdownLogBuffer()

	ts1 := time.Now().Add(-time.Second).UnixNano()
	for i, ts := range []int64{ts1, ts1 - 500} {
		if err := lb.AddLogEntryToBuffer(&filer_pb.LogEntry{TsNs: ts, Data: []byte{byte(i)}, Key: []byte("k"), Offset: int64(i)}); err != nil {
			t.Fatalf("add %d: %v", i, err)
		}
	}

	holdTsNs := ts1
	var heldAtTsNs, deliveredUpToTsNs int64
	var delivered []int64
	each := skipRingRedelivery(func(logEntry *filer_pb.LogEntry) (bool, error) {
		if logEntry.TsNs > holdTsNs {
			heldAtTsNs = logEntry.TsNs
			return false, errHeldByPeerWatermark
		}
		delivered = append(delivered, logEntry.TsNs)
		deliveredUpToTsNs = logEntry.TsNs
		return false, nil
	})
	read := func(name string, from int64) []int64 {
		t.Helper()
		delivered = nil
		_, _, err := lb.LoopProcessLogData(name, log_buffer.NewMessagePosition(from, gapResumeCursorOffset), 0, func() bool { return false }, each)
		if err != nil && !errors.Is(err, errHeldByPeerWatermark) {
			t.Fatalf("%s: %v", name, err)
		}
		return delivered
	}

	if got := read("first", ts1-1); len(got) != 1 || got[0] != ts1 || heldAtTsNs != ts1+1 {
		t.Fatalf("first read: delivered %v held at %d, want [%d] held at %d", got, heldAtTsNs, ts1, ts1+1)
	}
	holdTsNs = ts1 + 1
	resumeTsNs := aggMemoryHoldResumeTsNs(deliveredUpToTsNs, heldAtTsNs)
	if resumeTsNs != ts1 {
		t.Fatalf("resume at %d, want the last delivered entry %d", resumeTsNs, ts1)
	}
	if got := read("resume", resumeTsNs); len(got) != 1 || got[0] != ts1+1 {
		t.Fatalf("resume: delivered %v, want [%d]", got, ts1+1)
	}
}

func TestAggMemoryHoldResumeTsNsNeverBelowSkips(t *testing.T) {
	for _, c := range []struct {
		name                  string
		delivered, held, want int64
	}{
		{"held entry after the last delivered one", 100, 105, 104},
		{"held entry adjacent to the last delivered one", 104, 105, 104},
		{"gap machinery skipped onto the held entry", 105, 105, 105},
		{"gap machinery skipped past the held entry's position", 110, 105, 110},
		{"nothing delivered yet", 0, 105, 104},
	} {
		if got := aggMemoryHoldResumeTsNs(c.delivered, c.held); got != c.want {
			t.Errorf("%s: aggMemoryHoldResumeTsNs(%d, %d) = %d, want %d", c.name, c.delivered, c.held, got, c.want)
		}
	}
}

// TestAggMemoryHoldResumeAcrossSealedWindow: the aggregator ring seals its
// window about once a minute, so the held entry, usually the newest one, is
// often the last entry of a window sealed during the hold. A gated cursor equal
// to a sealed window's last entry skips that window, so the resume must still
// deliver the held entry.
func TestAggMemoryHoldResumeAcrossSealedWindow(t *testing.T) {
	lb := log_buffer.NewLogBuffer("agg-mem-hold-sealed", 10*time.Minute, nil, nil, func() {})
	defer lb.ShutdownLogBuffer()

	ts1 := time.Now().Add(-time.Second).UnixNano()
	ts2 := ts1 + 1000
	ts3 := ts1 + 2000
	add := func(i int, ts int64) {
		if err := lb.AddLogEntryToBuffer(&filer_pb.LogEntry{TsNs: ts, Data: []byte{byte(i)}, Key: []byte("k"), Offset: int64(i)}); err != nil {
			t.Fatalf("add %d: %v", i, err)
		}
	}
	add(0, ts1)
	add(1, ts2)

	holdTsNs := ts1
	var heldAtTsNs, deliveredUpToTsNs int64
	var delivered []int64
	guarded := func(logEntry *filer_pb.LogEntry) (bool, error) {
		if logEntry.TsNs > holdTsNs {
			heldAtTsNs = logEntry.TsNs
			return false, errHeldByPeerWatermark
		}
		delivered = append(delivered, logEntry.TsNs)
		deliveredUpToTsNs = logEntry.TsNs
		return false, nil
	}
	read := func(name string, from int64) []int64 {
		t.Helper()
		delivered = nil
		_, _, err := lb.LoopProcessLogData(name, log_buffer.NewMessagePosition(from, gapResumeCursorOffset), 0, func() bool { return false }, guarded)
		if err != nil && !errors.Is(err, errHeldByPeerWatermark) {
			t.Fatalf("%s: %v", name, err)
		}
		return delivered
	}

	if got := read("first", ts1-1); len(got) != 1 || got[0] != ts1 || heldAtTsNs != ts2 {
		t.Fatalf("first read: delivered %v held at %d, want [%d] held at %d", got, heldAtTsNs, ts1, ts2)
	}
	lb.ForceFlush()
	add(2, ts3)

	holdTsNs = ts3
	if got := read("resume", aggMemoryHoldResumeTsNs(deliveredUpToTsNs, heldAtTsNs)); len(got) != 2 || got[0] != ts2 || got[1] != ts3 {
		t.Fatalf("resume: delivered %v, want [%d %d]", got, ts2, ts3)
	}
}
