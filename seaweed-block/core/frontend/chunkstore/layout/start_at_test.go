package layout

import (
	"context"
	"errors"
	"testing"
)

// The moved case: srv-w's last cut left the record Detached at g;
// host srv-t, with its own fresh copy k-t, opens at exactly (u, g).
func movedAt(t *testing.T) (namedMemHead, At, LocalRoot) {
	t.Helper()
	st := writtenDetached(t, "v8a")
	h := *st.h
	v, _, err := st.ReadVolumeRecord(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	// The target's copy is seeded at the record's position before its claim.
	return st, At{VolumeID: h.VolumeID, Gen: h.Gen}, LocalRoot{Geometry: v.Geometry, ClaimID: "k-t", Fresh: true, Position: h.Position, CanStartFrom: anyStart}
}

func TestStartAtClaimsTheExactDetachedVersion(t *testing.T) {
	ctx := context.Background()
	st, at, local := movedAt(t)
	before := *st.h
	got, err := StartAt(ctx, st, "srv-t", Endpoint{}, local, at)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != StateLive || got.Holder != "srv-t" || got.ClaimID != "k-t" || got.Epoch != before.Epoch+1 || got.Gen != before.Gen+1 {
		t.Fatalf("after the claim at (u, g): %+v; want Live, srv-t, k-t, epoch %d, gen %d", got, before.Epoch+1, before.Gen+1)
	}
	// The process restarts with the SAME arguments: rule 4 first, the record
	// is Live and names this host and copy: its restart write, at is ignored.
	again, err := StartAt(ctx, st, "srv-t", Endpoint{}, LocalRoot{Geometry: local.Geometry, ClaimID: "k-t", Fresh: true, Position: local.Position, CanStartFrom: anyStart}, at)
	if err != nil || again.Gen != got.Gen+1 || again.Holder != "srv-t" || again.Epoch != got.Epoch {
		t.Fatalf("restart with the same at: %+v, %v; want the restart write (gen %d)", again, err, got.Gen+1)
	}
}

func TestStartAtRefusesAnythingButTheExactDetachedVersion(t *testing.T) {
	ctx := context.Background()
	other, _ := NewVolumeID()
	for _, c := range []struct {
		name string
		at   func(At) At
		host string
	}{
		{"the record moved past g", func(a At) At { a.Gen--; return a }, "srv-t"},
		{"another id", func(a At) At { a.VolumeID = other; return a }, "srv-t"},
	} {
		t.Run(c.name, func(t *testing.T) {
			st, at, local := movedAt(t)
			writes := st.updates
			if _, err := StartAt(ctx, st, c.host, Endpoint{}, local, c.at(at)); !errors.Is(err, ErrNotAtVersion) {
				t.Fatalf("%v; want ErrNotAtVersion", err)
			}
			if st.updates != writes {
				t.Fatal("a refused opening wrote the record")
			}
		})
	}
	t.Run("Live, held by another holder", func(t *testing.T) {
		st, at, local := movedAt(t)
		if _, err := StartAt(ctx, st, "srv-o", Endpoint{}, LocalRoot{Geometry: local.Geometry, ClaimID: "k-o", Fresh: true, Position: local.Position, CanStartFrom: anyStart}, at); err != nil {
			t.Fatal(err)
		}
		writes := st.updates
		if _, err := StartAt(ctx, st, "srv-t", Endpoint{}, local, at); !errors.Is(err, ErrNotAtVersion) || st.updates != writes {
			t.Fatalf("%v (%d writes); want ErrNotAtVersion, none", err, st.updates-writes)
		}
	})
	t.Run("Published", func(t *testing.T) {
		st, at, local := movedAt(t)
		if _, err := RunPublish(ctx, st, at.VolumeID, at.Gen); err != nil {
			t.Fatal(err)
		}
		if _, err := StartAt(ctx, st, "srv-t", Endpoint{}, local, At{VolumeID: at.VolumeID, Gen: at.Gen + 1}); !errors.Is(err, ErrPublished) {
			t.Fatalf("%v; want ErrPublished", err)
		}
	})
}

// 4c: a re-detach lands between StartAt's read and the claim's own read; the
// claim's pre-check sees the moved g and refuses before its write.
func TestStartAtRechecksTheVersionInTheClaim(t *testing.T) {
	ctx := context.Background()
	st, at, local := movedAt(t)
	flip := &movingNamed{namedMemHead: st}
	writes := st.updates
	if _, err := StartAt(ctx, flip, "srv-t", Endpoint{}, local, at); !errors.Is(err, ErrNotAtVersion) {
		t.Fatalf("%v; want ErrNotAtVersion", err)
	}
	if st.updates != writes {
		t.Fatal("the claim wrote over a record that moved")
	}
}

// movingNamed: after the first read (StartAt's), another holder's claim and
// detach move the record two generations on.
type movingNamed struct {
	namedMemHead
	reads int
}

func (m *movingNamed) ReadHead(ctx context.Context) (Head, bool, error) {
	h, found, err := m.namedMemHead.ReadHead(ctx)
	if m.reads++; m.reads == 1 {
		m.mu.Lock()
		moved := m.h.clone()
		moved.Gen += 2
		*m.h = moved
		m.mu.Unlock()
	}
	return h, found, err
}

// A named record is never Live without a holder, so the
// named claim refuses an UNHELD Live record before any write.
func TestStartAtRefusesAnUnheldLiveRecord(t *testing.T) {
	ctx := context.Background()
	st, at, local := movedAt(t)
	h := st.h.clone()
	h.State = StateLive
	h.Epoch, h.Holder, h.ClaimID = 0, "", ""
	*st.h = h
	writes := st.updates
	if _, err := StartAt(ctx, st, "srv-t", Endpoint{}, local, At{VolumeID: at.VolumeID, Gen: h.Gen}); !errors.Is(err, ErrNotAtVersion) || st.updates != writes {
		t.Fatalf("%v (%d writes); want ErrNotAtVersion, none", err, st.updates-writes)
	}
}

// 4d: a Detached record that still remembers THIS copy (its last holder) is not
// restarted: rule 4 continues only a Live record; at applies.
func TestStartAtDoesNotRestartADetachedRecordOfThisCopy(t *testing.T) {
	ctx := context.Background()
	st, at, local := movedAt(t)
	// writtenDetached's last holder was srv-w with claim k-w: open as that copy.
	mine := LocalRoot{Geometry: local.Geometry, ClaimID: "k-w", Position: local.Position}
	writes := st.updates
	if _, err := StartAt(ctx, st, "srv-w", Endpoint{}, mine, At{VolumeID: at.VolumeID, Gen: at.Gen - 1}); !errors.Is(err, ErrNotAtVersion) || st.updates != writes {
		t.Fatalf("%v (%d writes); want ErrNotAtVersion, none", err, st.updates-writes)
	}
}

// A claim is made ONLY from an empty copy durably seeded at
// exactly the record's P, or its never-served retry. An old, non-fresh copy
// (A's disk after T took the volume and detached again) and a fresh copy not
// at P are refused before the conditional write.
func TestStartAtClaimsOnlyFromACopySeededAtP(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		name  string
		local func(LocalRoot) LocalRoot
	}{
		{"an old, non-fresh copy", func(l LocalRoot) LocalRoot { l.Fresh, l.ClaimID = false, "k-old"; return l }},
		{"a fresh copy below P", func(l LocalRoot) LocalRoot { l.Position--; return l }},
		{"a fresh copy above P", func(l LocalRoot) LocalRoot { l.Position++; return l }},
	} {
		t.Run(c.name, func(t *testing.T) {
			st, at, local := movedAt(t)
			writes := st.updates
			if _, err := StartAt(ctx, st, "srv-t", Endpoint{}, c.local(local), at); err == nil {
				t.Fatal("the claim was accepted from a copy not seeded at P")
			}
			if st.updates != writes {
				t.Fatal("the refused claim wrote the record")
			}
		})
	}
}

// HEAD-reader census probe: an absent record refuses the opening with
// ErrHeadAbsent and nothing written.
func TestStartAtAbsentHeadRefuses(t *testing.T) {
	st := &memHead{}
	v, _ := NewVolumeID()
	if _, err := StartAt(context.Background(), st, "srv-t", Endpoint{}, LocalRoot{ClaimID: "k-t", Fresh: true}, At{VolumeID: v, Gen: 3}); !errors.Is(err, ErrHeadAbsent) || st.updates != 0 {
		t.Fatalf("%v (%d writes); want ErrHeadAbsent, none", err, st.updates)
	}
}

// One holder line serves named and unnamed records: an unnamed record has no
// endpoint field, so its claim writes none and does not fail.
func TestStartOnAnUnnamedRecordWritesNoEndpoint(t *testing.T) {
	h := Unclaimed(idFor("v1"), nil)
	h.Gen = 1
	st := &memHead{h: &h}
	line := HolderID{Epoch: 1, Holder: "s1/r1", Endpoint: Endpoint{Data: "10.0.0.1:3260", Control: "10.0.0.1:9333"}}
	got, err := Start(context.Background(), st, &fakeLease{ended: true}, line, LocalRoot{Geometry: Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}, ClaimID: "k1", Fresh: true, CanStartFrom: anyStart})
	if err != nil || got.Endpoint() != (Endpoint{}) || st.h.Endpoint() != (Endpoint{}) {
		t.Fatalf("claim of an unnamed record: endpoint %+v, %v; want none, no error", got.Endpoint(), err)
	}
}

// The target's claim at the exact version publishes its endpoint in a born
// named record.
func TestStartAtPublishesTheEndpointOnANamedRecord(t *testing.T) {
	h := namedRecord(t, "ep8a")
	h.Gen = 1 // stored by its create
	st := namedMemHead{&memHead{h: &h}}
	got, err := StartAt(context.Background(), st, "srv-t", epA, LocalRoot{Geometry: namedGeo, ClaimID: "k-t", Fresh: true, Position: h.Position, CanStartFrom: anyStart}, At{VolumeID: h.VolumeID, Gen: h.Gen})
	if err != nil || got.Endpoint() != epA || st.h.Endpoint() != epA {
		t.Fatalf("claim at the version: endpoint %+v (stored %+v), %v; want %+v", got.Endpoint(), st.h.Endpoint(), err, epA)
	}
}
