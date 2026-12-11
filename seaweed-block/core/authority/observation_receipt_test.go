package authority

import (
	"testing"
	"time"
)

// A slot's silence is measured on the store's own receipt clock: a holder
// whose clock runs 30 s behind the master's (its SentAt is 30 s old on
// arrival) is silent from the receipt, not from its SentAt. A slot the store
// never heard from is silent only from the store's start (a master that just
// started has heard nothing yet). The receipt of the newest accepted report
// moves; another slot's report does not move it.
func TestASlotIsSilentFromItsReceiptOnTheStoresClock(t *testing.T) {
	start := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	now := start
	s := NewObservationStore(FreshnessConfig{FreshnessWindow: 2 * time.Second}, func() time.Time { return now })
	if got := s.Snapshot().SlotSilentSince("s1", "v1", "r1"); !got.Equal(start) {
		t.Fatalf("never heard: silent since %v, want the store's start %v", got, start)
	}
	now = start.Add(10 * time.Second)
	behind := now.Add(-30 * time.Second) // the holder's clock
	if err := s.Ingest(Observation{ServerID: "s1", ObservedAt: behind, Slots: []SlotFact{{VolumeID: "v1", ReplicaID: "r1"}}}); err != nil {
		t.Fatal(err)
	}
	snap := s.Snapshot()
	if got := snap.SlotSilentSince("s1", "v1", "r1"); !got.Equal(now) {
		t.Fatalf("silent since %v, want the receipt %v (not the holder's SentAt %v)", got, now, behind)
	}
	if !snap.EvaluatedAt().Equal(now) {
		t.Fatalf("evaluated at %v, want %v", snap.EvaluatedAt(), now)
	}
	now = start.Add(20 * time.Second)
	if err := s.Ingest(Observation{ServerID: "s2", ObservedAt: now, Slots: []SlotFact{{VolumeID: "v1", ReplicaID: "r2"}}}); err != nil {
		t.Fatal(err)
	}
	if got := s.Snapshot().SlotSilentSince("s1", "v1", "r1"); !got.Equal(start.Add(10 * time.Second)) {
		t.Fatalf("another slot's report moved r1's receipt to %v", got)
	}
	if n := s.GC(time.Second); n == 0 {
		t.Fatal("GC removed nothing")
	}
	if got := s.Snapshot().SlotSilentSince("s1", "v1", "r1"); !got.Equal(start) {
		t.Fatalf("after GC removed s1: silent since %v, want the store's start", got)
	}
}

// GC ages receipts on the store's clock, not on the holder's ObservedAt: a
// holder whose clock runs an hour behind reports now, GC removes its
// observation (its ObservedAt is an hour old), and the slot is still silent
// only from that recent receipt, so a loss is never measured from before it.
func TestGCKeepsARecentReceiptOfASkewedHolder(t *testing.T) {
	start := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	now := start.Add(10 * time.Minute)
	s := NewObservationStore(FreshnessConfig{FreshnessWindow: 2 * time.Second}, func() time.Time { return now })
	now = now.Add(5 * time.Minute) // the receipt comes well after the store's start
	if err := s.Ingest(Observation{ServerID: "s1", ObservedAt: now.Add(-time.Hour), Slots: []SlotFact{{VolumeID: "v1", ReplicaID: "r1"}}}); err != nil {
		t.Fatal(err)
	}
	received := now
	now = now.Add(time.Second)
	if n := s.GC(time.Minute); n != 1 {
		t.Fatalf("GC removed %d observations; want the skewed holder's", n)
	}
	if got := s.Snapshot().SlotSilentSince("s1", "v1", "r1"); !got.Equal(received) {
		t.Fatalf("after GC: silent since %v, want the recent receipt %v", got, received)
	}
}

// The store records ingest at its accept point: any accepted report, a
// slotless one included, moves LastIngest; the first accepted report after a
// gap of the freshness window or more is the IngestResume, whatever reads the
// store between. A report that is refused (all its slots superseded) is not
// ingest.
func TestTheStoreRecordsIngestAndItsResume(t *testing.T) {
	start := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	now := start
	s := NewObservationStore(FreshnessConfig{FreshnessWindow: 2 * time.Second}, func() time.Time { return now })
	if snap := s.Snapshot(); !snap.LastIngest().Equal(start) || !snap.IngestResume().IsZero() {
		t.Fatalf("nothing heard: last %v resume %v; want the store's start and none", snap.LastIngest(), snap.IngestResume())
	}
	now = start.Add(100 * time.Millisecond)
	if err := s.Ingest(Observation{ServerID: "s1", ObservedAt: now, Slots: []SlotFact{{VolumeID: "v1", ReplicaID: "r1"}}}); err != nil {
		t.Fatal(err)
	}
	now = start.Add(1500 * time.Millisecond) // a slotless report within the window
	if err := s.Ingest(Observation{ServerID: "s4", ObservedAt: now}); err != nil {
		t.Fatal(err)
	}
	if snap := s.Snapshot(); !snap.LastIngest().Equal(now) || !snap.IngestResume().IsZero() {
		t.Fatalf("after a slotless report: last %v resume %v; want %v and none", snap.LastIngest(), snap.IngestResume(), now)
	}
	now = start.Add(1600 * time.Millisecond) // a refused report: older than s1's stored slot
	if err := s.Ingest(Observation{ServerID: "s1", ObservedAt: start, Slots: []SlotFact{{VolumeID: "v1", ReplicaID: "r1"}}}); err != nil {
		t.Fatal(err)
	}
	if got := s.Snapshot().LastIngest(); !got.Equal(start.Add(1500 * time.Millisecond)) {
		t.Fatalf("a refused report moved LastIngest to %v", got)
	}
	resumed := start.Add(4 * time.Second) // 2.5 s after the last accepted report
	now = resumed
	if err := s.Ingest(Observation{ServerID: "s2", ObservedAt: now, Slots: []SlotFact{{VolumeID: "v1", ReplicaID: "r2"}}}); err != nil {
		t.Fatal(err)
	}
	now = start.Add(4500 * time.Millisecond)
	if err := s.Ingest(Observation{ServerID: "s4", ObservedAt: now}); err != nil {
		t.Fatal(err)
	}
	if snap := s.Snapshot(); !snap.IngestResume().Equal(resumed) || !snap.LastIngest().Equal(now) {
		t.Fatalf("resume %v last %v; want the first report after the gap, %v, and %v", snap.IngestResume(), snap.LastIngest(), resumed, now)
	}
}
