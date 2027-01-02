package weed_server

// End-to-end tests for the aggregated (SubscribeMetadata) loop's peer
// watermark holds. Peers report their progress at their own pace, so on a
// cluster that keeps writing there is almost always an entry newer than the
// low-watermark: a hold is the normal state, and has to be quiet and paced
// rather than logged and retried per arriving event.

import (
	"context"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

const (
	testSelfAddress = pb.ServerAddress("self:8888")
	testPeerAddress = pb.ServerAddress("peer:8888")
)

// startAggregator gives the harness a meta aggregator with one remote peer, so
// SubscribeMetadata takes the aggregated path instead of delegating to
// SubscribeLocalMetadata.
func (h *subscribeHarness) startAggregator() *filer.MetaAggregator {
	ma := filer.NewMetaAggregator(h.f, testSelfAddress, nil)
	ma.TrackPeerForTesting(testSelfAddress)
	trackPeerOnStore(ma, testPeerAddress)
	h.f.MetaAggregator = ma
	h.t.Cleanup(ma.MetaLogBuffer.ShutdownLogBuffer)
	return ma
}

// trackPeerOnStore tracks a peer on the harness's store: no peer server runs
// to list log files from, so the peer must not count as keeping its own.
func trackPeerOnStore(ma *filer.MetaAggregator, peer pb.ServerAddress) {
	ma.TrackPeerForTesting(peer)
	ma.NotePeerStoreForTesting(peer, true)
}

// reportPeers stands in for both peers' streams reporting through tsNs.
func reportPeers(ma *filer.MetaAggregator, tsNs int64) {
	reportPeersAt(ma, tsNs, tsNs)
}

// reportPeersAt is reportPeers with the two watermarks apart: a peer streams
// an event well before it flushes it, so they advance independently.
func reportPeersAt(ma *filer.MetaAggregator, deliveredTsNs, flushedTsNs int64) {
	ma.ReportPeerWatermarksForTesting(testSelfAddress, deliveredTsNs, flushedTsNs)
	ma.ReportPeerWatermarksForTesting(testPeerAddress, deliveredTsNs, flushedTsNs)
}

func (h *subscribeHarness) appendAggregated(tsNs int64) {
	if err := h.f.MetaAggregator.MetaLogBuffer.AddLogEntryToBuffer(testEvent(tsNs, fmt.Sprintf("a-%d", tsNs))); err != nil {
		h.t.Fatalf("append aggregated: %v", err)
	}
}

func (h *subscribeHarness) subscribeAggregated(sinceNs int64, mutate ...func(*filer_pb.SubscribeMetadataRequest)) *runningSubscribe {
	// A peer in the context keeps findClientAddress quiet, so an ERROR count
	// across the run sees only what the subscribe loop itself writes.
	ctx, cancel := context.WithCancel(peer.NewContext(context.Background(),
		&peer.Peer{Addr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 12345}}))
	stream := &fakeSubscribeStream{ctx: ctx}
	req := &filer_pb.SubscribeMetadataRequest{
		ClientName:  "agg-loop-test",
		ClientId:    11,
		ClientEpoch: 1,
		SinceNs:     sinceNs,
	}
	for _, m := range mutate {
		m(req)
	}
	r := &runningSubscribe{stream: stream, cancel: cancel, done: make(chan error, 1), finished: make(chan struct{})}
	go func() {
		r.done <- h.fs.SubscribeMetadata(req, stream)
		close(r.finished)
	}()
	h.t.Cleanup(func() {
		cancel()
		select {
		case <-r.finished:
		case <-time.After(5 * time.Second):
			h.t.Error("aggregated subscribe loop did not exit on cancel")
		}
	})
	return r
}

// heldSubscriber starts a subscriber whose peers reported a moment ago and
// then went quiet - the hold sits just behind live writes, exactly where a
// quiet peer's idle heartbeat leaves it - and returns it with the write
// timestamp the peers last reported.
func (h *subscribeHarness) heldSubscriber() (*filer.MetaAggregator, *runningSubscribe, int64) {
	ma := h.startAggregator()
	frozen := time.Now().Add(-500 * time.Millisecond).UnixNano()
	reportPeers(ma, frozen)
	return ma, h.subscribeAggregated(frozen), frozen
}

// writeFor appends an entry every 2ms for d, reporting the peers through the
// PREVIOUS entry each time when report is set: the live-cluster shape, where
// the low-watermark keeps moving but always trails the newest entry, so every
// read ends held.
func (h *subscribeHarness) writeFor(ma *filer.MetaAggregator, d time.Duration, report bool) (written []int64, elapsed time.Duration) {
	start := time.Now()
	for stop := time.After(d); ; {
		select {
		case <-stop:
			if report && len(written) > 0 {
				reportPeers(ma, written[len(written)-1])
			}
			return written, time.Since(start)
		default:
		}
		ts := time.Now().UnixNano()
		h.appendAggregated(ts)
		if report && len(written) > 0 {
			reportPeers(ma, written[len(written)-1])
		}
		written = append(written, ts)
		time.Sleep(2 * time.Millisecond)
	}
}

// heldReads reads back the hold counter the loop keeps in place of the log
// line, which is also how an operator sees a held subscriber now.
func heldReads(scopes ...string) int {
	if len(scopes) == 0 {
		scopes = []string{"memory", "disk"}
	}
	var total int
	for _, scope := range scopes {
		total += int(testutil.ToFloat64(stats.FilerSubscribeWatermarkHolds.WithLabelValues(scope)))
	}
	return total
}

// waitForEventsAtLeastOnce asserts every want arrives, in order. The cursor a
// hold rewinds to is inclusive of the last delivered entry, so each cycle
// repeats it - at-least-once, which is the contract; a skip is not.
func waitForEventsAtLeastOnce(t *testing.T, r *runningSubscribe, want []int64, timeout time.Duration) {
	t.Helper()
	last := want[len(want)-1]
	deadline := time.Now().Add(timeout)
	var got []int64
	for time.Now().Before(deadline) {
		got = eventTimestamps(r.stream.snapshot())
		if len(got) > 0 && got[len(got)-1] >= last {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	seen := make(map[int64]bool, len(got))
	var prev int64
	for _, ts := range got {
		if ts < prev {
			t.Fatalf("delivered %v after %v: out of order", time.Unix(0, ts), time.Unix(0, prev))
		}
		prev, seen[ts] = ts, true
	}
	for i, ts := range want {
		if !seen[ts] {
			t.Fatalf("event %d of %d (%v) never delivered", i+1, len(want), time.Unix(0, ts))
		}
	}
}

// TestSubscribeLoop_AggregatedHoldIsQuiet: every held read used to log an
// ERROR, so a busy cluster wrote one line per arriving event.
func TestSubscribeLoop_AggregatedHoldIsQuiet(t *testing.T) {
	h := newSubscribeHarness(t)
	ma, r, _ := h.heldSubscriber()

	errorsBefore := glog.Stats.Error.Lines()
	written, elapsed := h.writeFor(ma, time.Second, false)
	errorLines := glog.Stats.Error.Lines() - errorsBefore

	t.Logf("%d writes over %v produced %d ERROR lines", len(written), elapsed, errorLines)
	if errorLines > 0 {
		t.Fatalf("a held read logged %d ERROR lines over %d writes; holds are control flow", errorLines, len(written))
	}
	if got := eventTimestamps(r.stream.snapshot()); len(got) > 0 {
		t.Fatalf("delivered %d events past the peers' watermark", len(got))
	}
}

// TestSubscribeLoop_AggregatedHoldIsPaced is the other half: a held read used
// to wait on the buffer's data channel, which the very next write signalled,
// so the loop re-ran a whole pass - a log file listing in it - per event.
// Arriving data cannot release a hold; only peer progress can.
func TestSubscribeLoop_AggregatedHoldIsPaced(t *testing.T) {
	h := newSubscribeHarness(t)
	// Long enough that a hold paced by the retry interval alone is far below
	// one hold per write, short enough to keep the test quick.
	prevRetry := unflushedGapRetryInterval
	unflushedGapRetryInterval = 200 * time.Millisecond
	t.Cleanup(func() { unflushedGapRetryInterval = prevRetry })
	ma, _, _ := h.heldSubscriber()

	holdsBefore := heldReads()
	written, elapsed := h.writeFor(ma, time.Second, false)
	holds := heldReads() - holdsBefore

	t.Logf("%d writes over %v produced %d holds", len(written), elapsed, holds)
	// The watermarks never moved, so the retry interval alone paces the holds.
	if maxHolds := int(elapsed/unflushedGapRetryInterval) + 2; holds > maxHolds {
		t.Fatalf("held %d times in %v, want at most %d: a hold must wait for peer progress, not for the next write",
			holds, elapsed, maxHolds)
	}
}

// TestSubscribeLoop_AggregatedHoldReleasesOnPeerProgress pins what pacing the
// hold may not cost: once the peers report through the held entry it must be
// delivered, without waiting out the retry interval.
func TestSubscribeLoop_AggregatedHoldReleasesOnPeerProgress(t *testing.T) {
	h := newSubscribeHarness(t)
	// Far longer than this test runs: only the watermark signal can deliver.
	prevRetry := unflushedGapRetryInterval
	unflushedGapRetryInterval = 30 * time.Second
	t.Cleanup(func() { unflushedGapRetryInterval = prevRetry })
	ma, r, _ := h.heldSubscriber()

	ts := time.Now().UnixNano()
	h.appendAggregated(ts)
	assertNoEventsFor(t, r, 200*time.Millisecond)

	reportPeers(ma, ts)
	waitForEvents(t, r, []int64{ts}, 3*time.Second)
}

// TestSubscribeLoop_AggregatedHoldCoalescesPeerProgress covers the rest of the
// cost: peers advance their watermark on every event they stream, so releasing
// a hold per advance is the same pass-per-event storm as releasing per write,
// just without the log lines.
func TestSubscribeLoop_AggregatedHoldCoalescesPeerProgress(t *testing.T) {
	h := newSubscribeHarness(t)
	ma, r, _ := h.heldSubscriber()

	holdsBefore := heldReads()
	written, elapsed := h.writeFor(ma, time.Second, true)
	holds := heldReads() - holdsBefore

	t.Logf("%d writes over %v produced %d holds", len(written), elapsed, holds)
	if maxHolds := int(elapsed/heldWakeFloor) + 2; holds > maxHolds {
		t.Fatalf("held %d times in %v, want at most %d: releases must coalesce", holds, elapsed, maxHolds)
	}
	// Coalescing may not lose anything the peers reported through.
	waitForEventsAtLeastOnce(t, r, written, 3*time.Second)
}

// TestPeerDeliveryClaimPacing pins what a filer with peers owes them: the idle
// heartbeat on its local stream is a delivery claim every aggregated
// subscriber in the cluster holds at, so it refreshes at the claim interval,
// not at the keepalive interval that used to park them ~5s behind live writes.
func TestPeerDeliveryClaimPacing(t *testing.T) {
	h := newSubscribeHarness(t)
	req := &filer_pb.SubscribeMetadataRequest{ClientSupportsIdleHeartbeat: true}
	lb := h.f.LocalMetaLogBuffer
	// Claimed a second ago: stale for a delivery claim, fresh for a keepalive.
	claimedAtNs := time.Now().Add(-time.Second).UnixNano()

	s := &collectingStream{}
	if got := h.fs.maybeSendIdleHeartbeat(req, s, lb, 0, 0, claimedAtNs); got != claimedAtNs || len(s.messages) != 0 {
		t.Fatalf("standalone filer sent %d heartbeats early", len(s.messages))
	}

	h.startAggregator()
	s = &collectingStream{}
	if got := h.fs.maybeSendIdleHeartbeat(req, s, lb, 0, 0, claimedAtNs); got == claimedAtNs || len(s.messages) != 1 {
		t.Fatalf("filer with peers sent %d delivery claims, want 1", len(s.messages))
	}
	if s.messages[0].TsNs <= claimedAtNs {
		t.Fatalf("claim ts %d did not advance past %d", s.messages[0].TsNs, claimedAtNs)
	}
}

// TestSubscribeLoop_AggregatedDiskHoldIgnoresDeliveryProgress pins that each
// hold parks on its own watermark. A persisted-log read is held by what the
// peers have FLUSHED, and peers advance their DELIVERY watermark on every
// event they stream, so waking it on delivery progress would re-list a day of
// log files per event and re-park on the same entry.
func TestSubscribeLoop_AggregatedDiskHoldIgnoresDeliveryProgress(t *testing.T) {
	h := newSubscribeHarness(t)
	prevRetry := unflushedGapRetryInterval
	unflushedGapRetryInterval = 500 * time.Millisecond
	t.Cleanup(func() { unflushedGapRetryInterval = prevRetry })

	// Recent enough that the settled horizon does not take the hold over.
	onDisk := time.Now().Add(-30 * time.Second).UnixNano()
	h.append(onDisk)
	h.f.LocalMetaLogBuffer.ForceFlush()
	waitForFlushedFiles(t, h, onDisk)

	ma := h.startAggregator()
	// Flushed below the entry on disk, delivered well past it: only the disk
	// pass is held.
	reportPeersAt(ma, time.Now().UnixNano(), onDisk-int64(time.Second))
	r := h.subscribeAggregated(onDisk - int64(5*time.Second))
	assertNoEventsFor(t, r, 200*time.Millisecond)

	holdsBefore := heldReads("disk")
	start := time.Now()
	for deadline := start.Add(time.Second); time.Now().Before(deadline); {
		reportPeersAt(ma, time.Now().UnixNano(), 0)
		time.Sleep(2 * time.Millisecond)
	}
	holds, elapsed := heldReads("disk")-holdsBefore, time.Since(start)

	t.Logf("%v of delivery-only progress produced %d disk holds", elapsed, holds)
	if maxHolds := int(elapsed/unflushedGapRetryInterval) + 2; holds > maxHolds {
		t.Fatalf("held on disk %d times in %v, want at most %d: delivery progress cannot release a flush hold",
			holds, elapsed, maxHolds)
	}

	// The flush watermark reaching the entry is what delivers it.
	reportPeersAt(ma, 0, onDisk)
	waitForEvents(t, r, []int64{onDisk}, 3*time.Second)
}

// TestSubscribeLoop_AggregatedRingServesPastDiskHold: peers flush on their own
// schedules, so the persisted logs hold files past the slowest peer's flush
// watermark, and a disk pass from a caught-up cursor holds on the first of
// them. Every cursor move used to start such a pass, so a subscriber that does
// not take metadata chunks stayed in that hold and got each change only once
// the slowest peer flushed it. The ring has everything after the cursor: read
// it there.
func TestSubscribeLoop_AggregatedRingServesPastDiskHold(t *testing.T) {
	h := newSubscribeHarness(t)
	// Far longer than this test runs: a disk hold cannot time out into the
	// ring here.
	prevRetry := unflushedGapRetryInterval
	unflushedGapRetryInterval = 30 * time.Second
	t.Cleanup(func() { unflushedGapRetryInterval = prevRetry })

	now := time.Now()
	onDisk := now.Add(-20 * time.Second).UnixNano()
	h.append(onDisk)
	h.f.LocalMetaLogBuffer.ForceFlush()
	waitForFlushedFiles(t, h, onDisk)

	ma := h.startAggregator()
	// The ring took the same entry, and was filling before the cursor.
	h.appendAggregated(now.Add(-30 * time.Second).UnixNano())
	h.appendAggregated(onDisk)
	live := now.Add(-10 * time.Second).UnixNano()
	h.appendAggregated(live)
	// Delivered through the newest entry, flushed only below the one on disk.
	reportPeersAt(ma, live, onDisk-int64(time.Second))

	r := h.subscribeAggregated(now.Add(-25 * time.Second).UnixNano())
	waitForEvents(t, r, []int64{onDisk, live}, 3*time.Second)
}

// TestSubscribeLoop_AggregatedNewPeerHistoryReadFromDisk: a peer first
// followed after the cursor streams into the ring only from its start, so what
// it logged before then is on disk alone and the ring cannot serve the cursor.
func TestSubscribeLoop_AggregatedNewPeerHistoryReadFromDisk(t *testing.T) {
	h := newSubscribeHarness(t)
	prevRetry := unflushedGapRetryInterval
	unflushedGapRetryInterval = 30 * time.Second
	t.Cleanup(func() { unflushedGapRetryInterval = prevRetry })

	now := time.Now()
	onDisk := now.Add(-20 * time.Second).UnixNano()
	h.append(onDisk)
	h.f.LocalMetaLogBuffer.ForceFlush()
	waitForFlushedFiles(t, h, onDisk)

	ma := h.startAggregator()
	newPeer := pb.ServerAddress("new-peer:8888")
	ma.StartPeerForTesting(newPeer, now.Add(-15*time.Second))
	ma.NotePeerStoreForTesting(newPeer, true)
	h.appendAggregated(now.Add(-30 * time.Second).UnixNano())
	live := now.Add(-10 * time.Second).UnixNano()
	h.appendAggregated(live)
	reportPeersAt(ma, live, live)
	ma.ReportPeerWatermarksForTesting(newPeer, live, live)

	r := h.subscribeAggregated(now.Add(-25 * time.Second).UnixNano())
	waitForEvents(t, r, []int64{onDisk, live}, 3*time.Second)
}

// appliedByChunkClient replays a stream the way a client that reads log files
// itself does: it collects references until another message comes, reads the
// files from its position on, and takes later events as they are. The last file
// may hold events past its minute, which the stream then sends again from
// memory: the client drops those, as a mount does.
func (h *subscribeHarness) appliedByChunkClient(sinceNs int64, msgs []*filer_pb.SubscribeMetadataResponse) (applied []int64) {
	h.t.Helper()
	last := sinceNs
	var refs []*filer_pb.LogFileChunkRef
	for _, m := range msgs {
		if len(m.LogFileRefs) > 0 {
			refs = append(refs, m.LogFileRefs...)
			continue
		}
		if len(refs) > 0 {
			_, err := pb.ReadLogFileRefs(h.t.Context(), refs,
				func(chunks []*filer_pb.FileChunk) (io.ReadCloser, error) {
					return &chunkStreamReader{vol: h.vol, chunks: chunks}, nil
				},
				last, 0, pb.PathFilter{},
				func(resp *filer_pb.SubscribeMetadataResponse) error {
					applied, last = append(applied, resp.TsNs), resp.TsNs
					return nil
				}, nil)
			if err != nil {
				h.t.Fatalf("client replay: %v", err)
			}
			refs = nil
		}
		if m.EventNotification != nil && m.EventNotification.NewEntry != nil && m.TsNs > last {
			applied, last = append(applied, m.TsNs), m.TsNs
		}
	}
	return applied
}

// TestSubscribeLoop_AggregatedChunkClientReachesMemory: a client that reads log
// files itself is sent them up to a whole minute some minutes back, and gets
// the rest from the aggregated log in memory. On a busy cluster a fixed number
// of windows reaches back a few seconds, so the client waited for the next
// minute's files, and the one after, and stayed minutes behind.
func TestSubscribeLoop_AggregatedChunkClientReachesMemory(t *testing.T) {
	for _, tc := range []struct {
		name    string
		reaches bool
	}{
		{"with the aggregator's memory", true},
		{"control: with the newest windows only", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newSubscribeHarness(t)
			ma := h.startAggregator()
			if !tc.reaches {
				ma.MetaLogBuffer = log_buffer.NewLogBuffer("aggr", filer.LogFlushInterval, nil, nil, nil)
				t.Cleanup(ma.MetaLogBuffer.ShutdownLogBuffer)
			}

			// Six minutes of events, one every two seconds. The filer's own log
			// goes to a file a minute; the aggregated one fills a window every
			// four seconds, as it does at 2 MB/s.
			now := time.Now()
			since := now.Add(-5 * time.Minute).UnixNano()
			var want []int64
			var newest int64
			for i, at := 0, now.Add(-6*time.Minute); at.Before(now); i, at = i+1, at.Add(2*time.Second) {
				newest = at.UnixNano()
				h.append(newest)
				h.appendAggregated(newest)
				if i%2 == 1 {
					ma.MetaLogBuffer.ForceFlush() // seals the window
				}
				if newest > since {
					want = append(want, newest)
				}
			}
			waitForFlushedFiles(t, h, now.Add(-90*time.Second).UnixNano())
			flushed := h.f.LocalMetaLogBuffer.GetLastFlushTsNs()
			reportPeersAt(ma, newest, flushed)

			r := h.subscribeAggregated(since, func(req *filer_pb.SubscribeMetadataRequest) { req.ClientSupportsMetadataChunks = true })
			wait := 5 * time.Second
			if !tc.reaches {
				wait = 500 * time.Millisecond
			}
			var got []int64
			for deadline := time.Now().Add(wait); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
				if got = h.appliedByChunkClient(since, r.stream.snapshot()); len(got) > 0 && got[len(got)-1] >= newest {
					break
				}
			}
			if len(got) == 0 {
				t.Fatal("the client got nothing")
			}
			if !tc.reaches {
				behind := now.Sub(time.Unix(0, got[len(got)-1]))
				if behind < time.Minute {
					t.Fatalf("control: the client is %v behind, want it stuck where the files end", behind)
				}
				return
			}
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("the client applied %d events through %v, want the %d since %v through %v", len(got),
					time.Unix(0, got[len(got)-1]), len(want), time.Unix(0, since), time.Unix(0, newest))
			}

			// It is live now: the next event comes at once.
			live := time.Now().UnixNano()
			h.appendAggregated(live)
			reportPeersAt(ma, live, flushed)
			waitForEventsAtLeastOnce(t, r, []int64{live}, 3*time.Second)
		})
	}
}

// appendAggregatedMarker files the empty event with which a peer ends its log
// files, as the aggregator does.
func (h *subscribeHarness) appendAggregatedMarker(tsNs int64) {
	h.t.Helper()
	data, err := proto.Marshal(&filer_pb.SubscribeMetadataResponse{EventNotification: &filer_pb.EventNotification{}, TsNs: tsNs})
	if err != nil {
		h.t.Fatal(err)
	}
	if err := h.f.MetaAggregator.MetaLogBuffer.AddDataToBuffer(nil, data, tsNs); err != nil {
		h.t.Fatalf("append aggregated marker: %v", err)
	}
}

// TestSubscribeLoop_AggregatedCrossesTheStartMark: a filer that starts reads
// its peers' logs from a minute before on, and marks the aggregated log as
// evicted up to there. A peer that has log files from around then ends them
// with an empty event at the position it was asked for, so that the first entry
// in memory is on the mark, or below it for a peer read from further back. A
// subscriber from before was sent right below that first entry, where memory
// refuses it, and tried again at once, for as long as no new log file came.
func TestSubscribeLoop_AggregatedCrossesTheStartMark(t *testing.T) {
	for _, tc := range []struct {
		name       string
		firstEntry time.Duration // from the mark
		readsFiles bool          // the client reads the log files itself
	}{
		{name: "first entry on the mark"},
		{name: "first entry on the mark, client reads log files", readsFiles: true},
		{name: "first entry below the mark", firstEntry: -30 * time.Second},
		{name: "first entry below the mark, client reads log files", firstEntry: -30 * time.Second, readsFiles: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newSubscribeHarness(t)
			ma := h.startAggregator()

			now := time.Now()
			mark := now.Add(-4 * time.Minute)
			ma.MetaLogBuffer.MarkEvictedThrough(mark.UnixNano())
			h.appendAggregatedMarker(mark.Add(tc.firstEntry).UnixNano())
			live := now.Add(-time.Second).UnixNano()
			h.appendAggregated(live)
			reportPeers(ma, now.UnixNano())

			r := h.subscribeAggregated(mark.Add(-time.Minute).UnixNano(), func(req *filer_pb.SubscribeMetadataRequest) {
				req.ClientSupportsMetadataChunks = tc.readsFiles
			})
			waitForEvents(t, r, []int64{live}, 3*time.Second)
		})
	}
}

// A peer with a store of its own was out of reach for a while. A client that
// starts to follow the changes after that did not read what was changed on the
// peer meanwhile, and gets it once the peer brings it.
func TestSubscribeLoop_AggregatedGetsALateChange(t *testing.T) {
	h := newSubscribeHarness(t)
	ma := h.startAggregator()
	start := time.Now()
	reportPeers(ma, start.UnixNano())
	r := h.subscribeAggregated(start.UnixNano())
	for deadline := time.Now().Add(5 * time.Second); !h.fs.hasClient(11, 1); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the subscription did not start")
		}
	}

	if err := ma.DeliverPeerEventForTesting("copied:8888", scopeTestEvent("/t", "late", start.Add(-time.Hour).UnixNano())); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	reportPeers(ma, time.Now().UnixNano())
	waitForEventNamed(t, r, "late")
}

// The same while this filer has not met any peer yet: the client follows the
// local log until one is there, and the late change can come before the client
// follows both.
func TestSubscribeLoop_GetsALateChangeOfThePeersFirstMet(t *testing.T) {
	h := newSubscribeHarness(t)
	ma := filer.NewMetaAggregator(h.f, testSelfAddress, nil)
	ma.TrackPeerForTesting(testSelfAddress)
	h.f.MetaAggregator = ma
	t.Cleanup(ma.MetaLogBuffer.ShutdownLogBuffer)
	start := time.Now()
	local := h.subscribeAggregated(start.UnixNano())
	for deadline := time.Now().Add(5 * time.Second); !h.fs.hasClient(-11, 1); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the subscription did not start")
		}
	}
	trackPeerOnStore(ma, testPeerAddress)
	<-local.finished

	if err := ma.DeliverPeerEventForTesting("copied:8888", scopeTestEvent("/t", "late", start.Add(-time.Hour).UnixNano())); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	r := h.subscribeAggregated(start.UnixNano())
	reportPeers(ma, time.Now().UnixNano())
	waitForEventNamed(t, r, "late")
}

func waitForEventNamed(t *testing.T, r *runningSubscribe, name string) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		for _, m := range r.stream.snapshot() {
			if m.GetEventNotification().GetNewEntry().GetName() == name {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("the change of %s was not sent", name)
		}
	}
}

// TestSubscribeLoop_AggregatedDiskHoldGoesOnInTheRing: a read from an old cursor
// starts on disk and is held there by the peer that flushed last. The ring has
// the rest, so nothing waits for that flush, which can be a minute away.
func TestSubscribeLoop_AggregatedDiskHoldGoesOnInTheRing(t *testing.T) {
	for _, tc := range []struct {
		name string
		// The peer that flushed last has flushed through flushedAfterFirst
		// after the first entry on disk.
		flushedAfterFirst time.Duration
	}{
		{"from the last entry that was read", 0},
		{"from the flush watermark", 15 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newSubscribeHarness(t)
			prevRetry := unflushedGapRetryInterval
			unflushedGapRetryInterval = 30 * time.Second // far longer than the test
			t.Cleanup(func() { unflushedGapRetryInterval = prevRetry })

			first := time.Now().Add(-40 * time.Second).UnixNano()
			inRing := first + int64(tc.flushedAfterFirst) // where the ring starts
			held := time.Now().Add(-20 * time.Second).UnixNano()
			h.append(first)
			h.append(held)
			h.f.LocalMetaLogBuffer.ForceFlush()
			waitForFlushedFiles(t, h, held)

			ma := h.startAggregator()
			h.appendAggregated(inRing)
			h.appendAggregated(held)
			live := time.Now().UnixNano()
			h.appendAggregated(live)
			reportPeersAt(ma, live, inRing)

			holdsBefore := heldReads("disk")
			r := h.subscribeAggregated(first-int64(5*time.Second), func(req *filer_pb.SubscribeMetadataRequest) { req.UntilNs = live })
			waitForEventsAtLeastOnce(t, r, []int64{first, held, live}, 3*time.Second)
			if holds := heldReads("disk") - holdsBefore; holds != 0 {
				t.Fatalf("waited %d times for a flush", holds)
			}
			select {
			case <-r.finished:
			case <-time.After(3 * time.Second):
				t.Fatal("a read with an end did not end")
			}
		})
	}
}

// TestSubscribeLoop_BoundedReadWaitsForEventsOnTheirWayToTheRing: a read with an
// end stops at the end of the ring, so it must not go on there before the ring
// has what is on disk already.
func TestSubscribeLoop_BoundedReadWaitsForEventsOnTheirWayToTheRing(t *testing.T) {
	h := newSubscribeHarness(t)
	first := time.Now().Add(-40 * time.Second).UnixNano()
	held := time.Now().Add(-20 * time.Second).UnixNano()
	h.append(first)
	h.append(held)
	h.f.LocalMetaLogBuffer.ForceFlush()
	waitForFlushedFiles(t, h, held)

	ma := h.startAggregator()
	h.appendAggregated(first)
	reportPeers(ma, first)

	holdsBefore := heldReads()
	r := h.subscribeAggregated(first-int64(5*time.Second), func(req *filer_pb.SubscribeMetadataRequest) { req.UntilNs = held })
	for heldReads() == holdsBefore {
		select {
		case <-r.finished:
			t.Fatalf("ended after %d events, without the one on its way", len(eventTimestamps(r.stream.snapshot())))
		case <-time.After(time.Millisecond):
		}
	}
	h.appendAggregated(held)
	reportPeersAt(ma, held, first)
	waitForEventsAtLeastOnce(t, r, []int64{first, held}, 3*time.Second)
	select {
	case <-r.finished:
	case <-time.After(3 * time.Second):
		t.Fatal("a read with an end did not end")
	}
}

// TestSubscribeLoop_BoundedReadWaitsForTheHeldEntry: a read with an end must not
// end before the entry that it was held on is in the ring, however late it comes
// there, and also if it is stamped after the disk pass started.
func TestSubscribeLoop_BoundedReadWaitsForTheHeldEntry(t *testing.T) {
	for _, tc := range []struct {
		name      string
		held      time.Duration // from now
		delivered time.Duration // from now, by the peers at first
	}{
		{"comes after many retries", -20 * time.Second, -40 * time.Second},
		{"stamped ahead", time.Minute, 59 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newSubscribeHarness(t)
			now := time.Now()
			first := now.Add(-40 * time.Second).UnixNano()
			held := now.Add(tc.held).UnixNano()
			h.append(first)
			h.append(held)
			h.f.LocalMetaLogBuffer.ForceFlush()
			waitForFlushedFiles(t, h, held)

			ma := h.startAggregator()
			h.appendAggregated(first)
			reportPeersAt(ma, now.Add(tc.delivered).UnixNano(), first)

			r := h.subscribeAggregated(first-int64(5*time.Second), func(req *filer_pb.SubscribeMetadataRequest) { req.UntilNs = held })
			select {
			case <-r.finished:
				t.Fatalf("ended without the held entry, after %v", eventTimestamps(r.stream.snapshot()))
			case <-time.After(10 * unflushedGapRetryInterval):
			}
			h.appendAggregated(held)
			reportPeersAt(ma, held, first)
			waitForEventsAtLeastOnce(t, r, []int64{first, held}, 3*time.Second)
			select {
			case <-r.finished:
			case <-time.After(3 * time.Second):
				t.Fatal("a read with an end did not end")
			}
		})
	}
}

// TestSubscribeLoop_AggregatedDiskHoldRereadsForAPeerThatJoined: the files of a
// peer that joined after the disk pass listed them are not in that pass, so the
// read must not go on in the ring past them.
func TestSubscribeLoop_AggregatedDiskHoldRereadsForAPeerThatJoined(t *testing.T) {
	h := newSubscribeHarness(t)
	prevRetry := unflushedGapRetryInterval
	unflushedGapRetryInterval = 30 * time.Second // only the reports below go on
	t.Cleanup(func() { unflushedGapRetryInterval = prevRetry })

	first := time.Now().Add(-40 * time.Second).UnixNano()
	ofNewPeer := first + int64(5*time.Second)
	flushed := first + int64(10*time.Second)
	held := first + int64(20*time.Second)
	h.append(first)
	h.append(held)
	h.f.LocalMetaLogBuffer.ForceFlush()
	waitForFlushedFiles(t, h, held)

	ma := h.startAggregator()
	h.appendAggregated(flushed)
	h.appendAggregated(held)
	reportPeers(ma, flushed)

	holdsBefore := heldReads()
	r := h.subscribeAggregated(first-int64(5*time.Second), func(req *filer_pb.SubscribeMetadataRequest) { req.UntilNs = held })
	for deadline := time.Now().Add(5 * time.Second); heldReads() == holdsBefore; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the read was not held")
		}
	}

	newPeer := pb.ServerAddress("new-peer:8888")
	ma.StartPeerForTesting(newPeer, time.Unix(0, held))
	ma.NotePeerStoreForTesting(newPeer, true)
	data, err := proto.Marshal(testEvent(ofNewPeer, "new-peer"))
	if err != nil {
		t.Fatal(err)
	}
	size := make([]byte, 4)
	util.Uint32toBytes(size, uint32(len(data)))
	h.appendLogFile(testPeerFilerIdSuffix, time.Unix(0, ofNewPeer), append(size, data...))
	reportPeers(ma, held)
	ma.ReportPeerWatermarksForTesting(newPeer, held, held)
	waitForEventsAtLeastOnce(t, r, []int64{first, ofNewPeer, held}, 3*time.Second)
}
