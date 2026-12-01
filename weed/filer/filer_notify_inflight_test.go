package filer

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

// TestMetaLogInflightFloor pins the in-flight stamp bookkeeping backing
// Filer.LocalFlushedThroughTsNs: the floor is the oldest outstanding stamp,
// duplicate stamps are reference-counted, and a cleared registry reports zero.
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
