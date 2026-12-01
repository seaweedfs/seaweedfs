package authority

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

// Renewals write nothing durable: a grant is now+TTL from memory, and no
// horizon is kept current behind it. 1,000 renewals over 100 volumes (50 s
// at TTL 30 s) add no record. (The horizon design wrote one extension per
// volume about every quarter TTL.)
func TestRenewalWritesNothingDurable(t *testing.T) {
	ctx := context.Background()
	c := newTestClock()
	st := &deleteGrantStore{}
	p := newLeasePublisher(t, st, 30*time.Second, c)
	for i := 0; i < 100; i++ {
		bindAndGrant(t, p, fmt.Sprintf("v%03d", i), "r")
	}
	base := len(st.records)
	for round := 1; round <= 10; round++ {
		c.at(float64(round * 5))
		for i := 0; i < 100; i++ {
			if _, err := p.RenewWorkspaceLease(ctx, fmt.Sprintf("v%03d", i), "r", 1); err != nil {
				t.Fatalf("round %d, v%03d: %v", round, i, err)
			}
		}
	}
	time.Sleep(50 * time.Millisecond) // an asynchronous writer, had one started, would have written
	if n := len(st.records) - base; n != 0 {
		t.Fatalf("1,000 renewals wrote %d records, want 0", n)
	}
}

// After a restart, a different holder is admitted at the restart floor
// (restart + TTL + skew, on the new process's own clock), whatever wall
// value an earlier process wrote: here the clock was stepped back an hour
// across the restart, and the old record's horizon lies an hour ahead.
func TestForcedAdmissionIgnoresAPersistedHorizon(t *testing.T) {
	ctx := context.Background()
	c := newTestClock()
	st := &deleteGrantStore{}
	p := newLeasePublisher(t, st, 30*time.Second, c)
	bindAndGrant(t, p, "v", "r") // t=0: the record's ExpiresAtNS is t=45 s (wall)
	c.at(-3600)                  // the clock steps back an hour; the master restarts
	p2 := newLeasePublisher(t, st, 30*time.Second, c)
	c.at(-3600 + 49)
	if err := p2.WorkspaceForcedMoveAdmitted(ctx, "v", "fm-early", "r", 1); err == nil {
		t.Fatal("a forced move was admitted before the restart floor (restart + TTL + skew)")
	}
	c.at(-3600 + 50)
	if err := p2.WorkspaceForcedMoveAdmitted(ctx, "v", "fm-floor", "r", 1); err != nil {
		t.Fatalf("a forced move at the restart floor was refused (it waited for a wall value an earlier process wrote): %v", err)
	}
}

// The authority record's envelope is version 2: v1.0.x's decoder refuses
// every envelope version but 1 (its loader then skips the record, so this
// alone does not stop a v1.0.x master: the store's attestation envelope
// fails its whole start, TestAV100MasterRefusesTheAttestationEnvelope in
// core/host/master). Today's decoder reads both.
func TestARecordWrittenNowFailsTheV100Decoder(t *testing.T) {
	r := DurableRecord{VolumeID: "v", ReplicaID: "r", Epoch: 1}
	raw, err := encodeEnvelope(r)
	if err != nil {
		t.Fatal(err)
	}
	var env struct {
		Version int `json:"v"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatal(err)
	}
	// v1.0.x's decodeEnvelope: "if env.Version != 1 { ErrCorruptRecord }".
	if env.Version == storeEnvelopeVersionV100 {
		t.Fatalf("a record written now carries envelope version %d, which v1.0.x's decoder accepts", env.Version)
	}
	if _, err := decodeEnvelope(raw, "v"); err != nil {
		t.Fatalf("today's decoder refuses today's record: %v", err)
	}
}

// The deadline admission compares keeps its monotonic reading through a
// first grant and through every renewal, so a wall-clock step inside one
// master neither shortens nor extends a lease (Go prints a monotonic
// reading as "m=").
func TestLeaseDeadlineKeepsItsMonotonicReading(t *testing.T) {
	ctx := context.Background()
	p := NewPublisher(nil, WithStore(&deleteGrantStore{}), WithWorkspaceLeaseConfig(30*time.Second, nil)) // the real clock
	bindAndGrant(t, p, "v", "r")
	monotonic := func(what string) {
		t.Helper()
		if d := p.leaseDeadlineLockedForTest("v"); !strings.Contains(d.String(), "m=") {
			t.Fatalf("%s: the deadline %v has no monotonic reading: admission would compare wall time", what, d)
		}
	}
	monotonic("after the first grant")
	time.Sleep(2 * time.Millisecond)
	if _, err := p.RenewWorkspaceLease(ctx, "v", "r", 1); err != nil {
		t.Fatal(err)
	}
	monotonic("after a renewal")
}
