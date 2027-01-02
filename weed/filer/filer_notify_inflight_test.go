package filer

import (
	"context"
	"math/rand"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

// TestMetaLogInflightFloor pins the in-flight stamp bookkeeping backing
// Filer.LocalFlushedThroughTsNs: the floor is the oldest outstanding stamp, and
// a cleared registry reports zero.
func TestMetaLogInflightFloor(t *testing.T) {
	var inflight metaLogInflight
	if got := inflight.minTsNs(); got != 0 {
		t.Fatalf("empty registry: floor=%d want 0", got)
	}
	ts1 := inflight.stamp()
	ts2 := inflight.stamp()
	if ts2 < ts1 {
		t.Fatalf("stamps not monotonic: %d then %d", ts1, ts2)
	}
	if got := inflight.minTsNs(); got != ts1 {
		t.Fatalf("floor=%d want oldest stamp %d", got, ts1)
	}
	inflight.done(ts1)
	if got := inflight.minTsNs(); got != ts2 {
		t.Fatalf("after done(ts1): floor=%d want %d", got, ts2)
	}
	inflight.done(ts2)
	if got := inflight.minTsNs(); got != 0 {
		t.Fatalf("cleared registry: floor=%d want 0", got)
	}
}

// The oldest stamp in flight is the floor and caps every claim, in whatever
// order the events behind the stamps are appended or given up.
func TestMetaLogInflightOldestInAnyOrder(t *testing.T) {
	var inflight metaLogInflight
	rng := rand.New(rand.NewSource(1))
	var open []int64 // in flight, in no order
	for step := 0; step < 20000; step++ {
		switch op := rng.Intn(20); {
		case op < 9 || len(open) == 0:
			open = append(open, inflight.stamp())
		case op < 18:
			i := rng.Intn(len(open))
			tsNs := open[i]
			open[i] = open[len(open)-1]
			open = open[:len(open)-1]
			if op%2 == 0 {
				inflight.done(tsNs)
			} else {
				inflight.release(tsNs)
			}
			inflight.done(tsNs) // a second time changes nothing
			if inflight.inFlight(tsNs) {
				t.Fatalf("step %d: %d still in flight", step, tsNs)
			}
		case op == 18:
			inflight.delivered(inflight.fence() + rng.Int63n(int64(time.Second)))
		default:
			inflight.release(0)
			inflight.done(inflight.fence()) // never in flight
		}

		var oldest int64
		for _, tsNs := range open {
			if oldest == 0 || tsNs < oldest {
				oldest = tsNs
			}
		}
		if got := inflight.minTsNs(); got != oldest {
			t.Fatalf("step %d: floor=%d want %d of %d in flight", step, got, oldest, len(open))
		}
		now := time.Now().UnixNano()
		want := now
		if oldest != 0 && oldest-1 < now {
			want = oldest - 1
		}
		if got := inflight.claimThrough(now); got != want {
			t.Fatalf("step %d: claim=%d want %d", step, got, want)
		}
		if tsNs := inflight.fence(); tsNs <= want {
			t.Fatalf("step %d: fence %d not above the claim %d", step, tsNs, want)
		}
		if len(open) > 0 && !inflight.inFlight(open[rng.Intn(len(open))]) {
			t.Fatalf("step %d: a stamp was lost", step)
		}
	}
	for _, tsNs := range open {
		inflight.done(tsNs)
	}
	if got := inflight.minTsNs(); got != 0 || len(inflight.stamped) != 0 {
		t.Fatalf("registry not drained: floor=%d, %d stamps", got, len(inflight.stamped))
	}
}

// Every follower of the local stream claims several times a second, and every
// write waits for the same lock: with one stamp in flight for each entry of a
// directory being renamed, claims that walk them leave the writes no turn.
func TestMetaLogInflightClaimDoesNotWalkStamps(t *testing.T) {
	var inflight metaLogInflight
	for i := 0; i < 200000; i++ {
		inflight.stamp()
	}
	start := time.Now()
	for i := 0; i < 5000; i++ {
		inflight.claimThrough(time.Now().UnixNano())
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("5000 claims over 200000 stamps in flight took %v", took)
	}
}

// TestLocalFlushedThroughTsNsBoundsInflight pins the flush-watermark claim: a
// drained buffer claims "now", but an event stamped and not yet appended caps
// the claim just below its timestamp - a peer bounding disk reads by the
// claim must not advance past an event still on its way into the buffer.
func TestLocalFlushedThroughTsNsBoundsInflight(t *testing.T) {
	f := &Filer{
		LocalMetaLogBuffer: log_buffer.NewLogBuffer("inflight-test", time.Minute, nil, nil, nil),
	}
	defer f.LocalMetaLogBuffer.ShutdownLogBuffer()

	now := time.Now().UnixNano()
	if got := f.LocalFlushedThroughTsNs(now); got != now {
		t.Fatalf("drained, nothing in flight: claim=%d want now=%d", got, now)
	}

	ts := f.metaLogInflight.stamp()
	if got := f.LocalFlushedThroughTsNs(time.Now().UnixNano()); got != ts-1 {
		t.Fatalf("with in-flight stamp %d: claim=%d want %d", ts, got, ts-1)
	}

	f.metaLogInflight.done(ts)
	now = time.Now().UnixNano()
	if got := f.LocalFlushedThroughTsNs(now); got != now {
		t.Fatalf("stamp cleared: claim=%d want now=%d", got, now)
	}
}

// TestLocalDeliveredThroughTsNsBoundsInflight pins the delivery-freshness
// cap: an idle heartbeat must not claim delivery-completeness past an event
// that is stamped but not yet appended - the peer aggregator turns that claim
// into its delivery low-watermark.
func TestLocalDeliveredThroughTsNsBoundsInflight(t *testing.T) {
	f := &Filer{
		LocalMetaLogBuffer: log_buffer.NewLogBuffer("delivered-test", time.Minute, nil, nil, nil),
	}
	defer f.LocalMetaLogBuffer.ShutdownLogBuffer()

	now := time.Now().UnixNano()
	if got := f.LocalDeliveredThroughTsNs(now); got != now {
		t.Fatalf("nothing in flight: claim=%d want now=%d", got, now)
	}
	ts := f.metaLogInflight.stamp()
	if got := f.LocalDeliveredThroughTsNs(time.Now().UnixNano()); got != ts-1 {
		t.Fatalf("with in-flight stamp %d: claim=%d want %d", ts, got, ts-1)
	}
	f.metaLogInflight.done(ts)
}

// TestClaimFencesFutureStamps pins the claim fence: once a claim is issued, a
// wall-clock step backwards must not let a later stamp land at or below it -
// the peer has already advanced its watermark to the claim.
func TestClaimFencesFutureStamps(t *testing.T) {
	f := &Filer{
		LocalMetaLogBuffer: log_buffer.NewLogBuffer("claim-fence-test", time.Minute, nil, nil, nil),
	}
	defer f.LocalMetaLogBuffer.ShutdownLogBuffer()

	// Claim with a sampled clock one hour ahead: to a stamp taken at the real
	// wall clock this is exactly a backward step after the claim was issued.
	aheadNs := time.Now().Add(time.Hour).UnixNano()
	if got := f.LocalDeliveredThroughTsNs(aheadNs); got != aheadNs {
		t.Fatalf("nothing in flight: claim=%d want %d", got, aheadNs)
	}
	ts := f.metaLogInflight.stamp()
	if ts <= aheadNs {
		t.Fatalf("stamp %d not fenced above issued delivery claim %d", ts, aheadNs)
	}
	f.metaLogInflight.done(ts)

	// The flush claim fences the same way.
	aheadNs += int64(time.Hour)
	if got := f.LocalFlushedThroughTsNs(aheadNs); got != aheadNs {
		t.Fatalf("drained buffer: claim=%d want %d", got, aheadNs)
	}
	ts = f.metaLogInflight.stamp()
	if ts <= aheadNs {
		t.Fatalf("stamp %d not fenced above issued flush claim %d", ts, aheadNs)
	}
	f.metaLogInflight.done(ts)
}

// TestMetaLogInflightStampMonotonic pins the registry-local monotonicity: a
// wall clock stepping backwards must not let a new stamp slip under an
// already-sampled floor.
func TestMetaLogInflightStampMonotonic(t *testing.T) {
	var inflight metaLogInflight
	ts1 := inflight.stamp()
	// Simulate a wall-clock step backwards: force the registry's history
	// ahead of the clock; the next stamp must still move forward.
	inflight.Lock()
	inflight.lastStampNs = ts1 + int64(time.Hour)
	inflight.Unlock()
	ts2 := inflight.stamp()
	if ts2 <= ts1+int64(time.Hour) {
		t.Fatalf("stamp regressed: %d after forcing history to %d", ts2, ts1+int64(time.Hour))
	}
	inflight.done(ts1)
	inflight.done(ts2)
}

// A fence sits in the stamp sequence even after a wall-clock step backwards,
// and does not hold back claims since no event adopts it.
func TestMetaLogInflightFenceOrdersWithStamps(t *testing.T) {
	var inflight metaLogInflight
	ts1 := inflight.stamp()
	inflight.Lock()
	inflight.lastStampNs = ts1 + int64(time.Hour)
	inflight.Unlock()
	fence := inflight.fence()
	if fence <= ts1+int64(time.Hour) {
		t.Fatalf("fence %d not above stamp history %d", fence, ts1+int64(time.Hour))
	}
	ts2 := inflight.stamp()
	if ts2 <= fence {
		t.Fatalf("stamp %d not above the earlier fence %d", ts2, fence)
	}
	if inflight.inFlight(fence) {
		t.Fatalf("fence %d registered as in flight", fence)
	}
	inflight.done(ts1)
	inflight.done(ts2)
	if got := inflight.minTsNs(); got != 0 {
		t.Fatalf("registry not drained: floor=%d", got)
	}
}

// Events appended out of stamp order are renumbered by the buffer past the
// last stamp; a fence drawn afterwards must still sit above every delivered
// position, also with the wall clock behind the log.
func TestLogFenceAboveRenumberedPositions(t *testing.T) {
	f, _ := newTestFilerWithStubStore(t)
	f.LocalDeliveredThroughTsNs(time.Now().Add(time.Hour).UnixNano())

	var entries []*Entry
	var lastStamp int64
	for _, name := range []string{"a", "b", "c"} {
		entry := &Entry{FullPath: util.FullPath("/dir/" + name), Attr: Attr{Mode: 0o644}}
		lastStamp = f.StampEntryCommitTsNs(entry)
		entries = append(entries, entry)
	}
	var maxPosition int64
	for i := len(entries) - 1; i >= 0; i-- {
		ctx, sink := WithMetadataEventSink(context.Background())
		f.NotifyUpdateEvent(ctx, nil, entries[i], false, false, nil)
		if sink.Last() == nil {
			t.Fatalf("no event for %s", entries[i].FullPath)
		}
		maxPosition = max(maxPosition, sink.Last().TsNs)
	}
	if maxPosition <= lastStamp {
		t.Fatalf("appends were not renumbered: max position %d, last stamp %d", maxPosition, lastStamp)
	}
	if fence := f.LogFenceTsNs(); fence <= maxPosition {
		t.Fatalf("fence %d not above delivered position %d", fence, maxPosition)
	}
	entry := &Entry{FullPath: "/dir/d", Attr: Attr{Mode: 0o644}}
	if next := f.StampEntryCommitTsNs(entry); next <= maxPosition {
		t.Fatalf("next stamp %d not above delivered position %d", next, maxPosition)
	}
	f.ReleaseEntryCommitTsNs(entry.CommitTsNs)
}

// Every change made so far is at or below the position the log has reached, in flight
// or appended, and with stamps ahead of this filer's clock. Without one it is the time
// that claims go by, not that of the next stamp.
func TestLogReachedIsNotBelowAnyChange(t *testing.T) {
	const lead = 400 * time.Millisecond
	f, _ := newTestFilerWithStubStore(t)
	f.metaLogInflight.followClock(int64(lead), f.Now())
	if ahead := time.Until(time.Unix(0, f.LogReachedTsNs())); ahead > lead/2 {
		t.Fatalf("without a change the log has reached %v ahead of the clock", ahead)
	}

	entry := &Entry{FullPath: "/dir/a", Attr: Attr{Mode: 0o644}}
	stamp := f.StampEntryCommitTsNs(entry)
	if reached := f.LogReachedTsNs(); reached != stamp {
		t.Fatalf("reached %d with the change %d in flight", reached, stamp)
	}
	ctx, sink := WithMetadataEventSink(context.Background())
	f.NotifyUpdateEvent(ctx, nil, entry, false, false, nil)
	if reached := f.LogReachedTsNs(); reached != sink.Last().TsNs || reached < stamp {
		t.Fatalf("reached %d with the change appended at %d", reached, sink.Last().TsNs)
	}
}

// TestSuppressedCreateReleasesParentDirectoryStamps pins the stamps of the
// parent directories a rename creates or promotes on the way to its target:
// the rename's covering event names the moved entry only, so a parent stamp
// left in flight caps LocalDeliveredThroughTsNs for good and every peer holds
// its aggregated subscribers at the settled horizon.
func TestSuppressedCreateReleasesParentDirectoryStamps(t *testing.T) {
	for _, tc := range []struct {
		name       string
		existing   string // an object where the target's parent will be
		targetPath string
	}{
		{name: "missing parents", targetPath: "/buckets/data/.trash/2026/11/file.txt"},
		{name: "object promoted to directory", existing: "/buckets/data/prefix", targetPath: "/buckets/data/prefix/file.txt"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, _ := newTestFilerWithStubStore(t)
			if tc.existing != "" {
				object := &Entry{FullPath: util.FullPath(tc.existing), Attr: Attr{Mode: 0o644}}
				if err := f.CreateEntry(context.Background(), object, nil, false, false, nil, false, f.MaxFilenameLength); err != nil {
					t.Fatalf("create %s: %v", tc.existing, err)
				}
			}

			entry := &Entry{FullPath: util.FullPath(tc.targetPath), Attr: Attr{Mode: 0o644}}
			ctx := WithSuppressedMetadataEvents(context.Background())
			if err := f.CreateEntry(ctx, entry, nil, false, false, nil, false, f.MaxFilenameLength); err != nil {
				t.Fatalf("create %s: %v", tc.targetPath, err)
			}
			if got := f.LocalDeliveredThroughTsNs(time.Now().UnixNano()); got != entry.CommitTsNs-1 {
				t.Fatalf("claim=%d before the covering event, want %d: the moved entry's stamp must stay in flight", got, entry.CommitTsNs-1)
			}
			// The rename handler emits the covering event for the moved entry
			// after the commit, which adopts the entry's own stamp.
			f.NotifyUpdateEvent(context.Background(), nil, entry, false, false, nil)

			now := time.Now().UnixNano()
			if got := f.LocalDeliveredThroughTsNs(now); got != now {
				t.Fatalf("claim=%d want now=%d: %d parent directory stamp(s) still in flight", got, now, len(f.metaLogInflight.stamped))
			}
		})
	}
}
