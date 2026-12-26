package chunkstore

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/retain"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// scheduledPair commits two scheduled snapshots, "s-old" (created 1) and
// "s-new" (created 2), both made with a valid keep label of 1 (the entry
// refuses any other on a named volume), then plants keep as the newest's label
// in the record ("-" removes it; "1" leaves it). Named retention on the
// default policy then retires "s-old" only when the newest's keep is 1.
func scheduledPair(t *testing.T, keep string) (context.Context, *fakeFiler, *BCatalog, VolumeRef, *LayoutStore) {
	t.Helper()
	ctx, ff, cat, v, r := namedVolume(t)
	poolDirs(t, ff, v)
	for i, name := range []string{"s-old", "s-new"} {
		c := namedPut(t, ctx, r, 1, name)
		r.SetSnapshot(name, layout.SnapshotMeta{CreatedNs: int64(i + 1), Class: layout.ClassScheduled, Labels: map[string]string{retain.LabelScheduleKeep: "1"}}, 0)
		if err := namedCommit(ctx, r, uint64(i+1), map[uint64]*storage.ChunkRef{1: &c}); err != nil {
			t.Fatal(err)
		}
	}
	st, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	if got := len(snapshotNames(t, ctx, st)); got != 2 {
		t.Fatalf("setup: %d snapshots committed; want 2", got)
	}
	if keep != "1" {
		plant(t, ctx, st, "s-new", func(s *layout.Snapshot) {
			labels := map[string]string{}
			if keep != "-" {
				labels[retain.LabelScheduleKeep] = keep
			}
			s.Meta.Labels = labels
		})
	}
	return ctx, ff, cat, v, st
}

// plant rewrites one snapshot of the record directly (stored bytes a writer
// could have left; the entry refuses to make them).
func plant(t *testing.T, ctx context.Context, st *LayoutStore, name string, change func(*layout.Snapshot)) {
	t.Helper()
	h, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	next := h
	next.Snapshots = map[string]layout.Snapshot{}
	for n, s := range h.Snapshots {
		if n == name {
			change(&s)
		}
		next.Snapshots[n] = s
	}
	next.Gen = h.Gen + 1
	if err := st.UpdateHead(ctx, h.Gen, next, layout.CauseCommit); err != nil {
		t.Fatalf("setup: plant %s: %v", name, err)
	}
}

// refusedRound runs the maintenance round's two steps: the retention pass
// must refuse with no record write, and the clean that follows deletes no
// object.
func refusedRound(t *testing.T, ctx context.Context, cat *BCatalog, v VolumeRef, st *LayoutStore, what string) {
	t.Helper()
	h0, _, _ := st.ReadHead(ctx)
	_, err := cat.Retain(ctx, v, time.Unix(0, 10), false)
	h1, _, _ := st.ReadHead(ctx)
	if !errors.Is(err, ErrNamedRetentionRefused) || h1.Gen != h0.Gen || len(h1.Snapshots) != len(h0.Snapshots) {
		t.Fatalf("%s: %v (record gen %d -> %d, snapshots %d -> %d); want ErrNamedRetentionRefused, no write", what, err, h0.Gen, h1.Gen, len(h0.Snapshots), len(h1.Snapshots))
	}
	res, err := cat.CleanNamed(ctx, v)
	if err != nil || len(res.Deleted) != 0 {
		t.Fatalf("%s: the clean after the refusal deleted %d objects (%v); want none", what, len(res.Deleted), err)
	}
}

func snapshotNames(t *testing.T, ctx context.Context, st *LayoutStore) map[string]bool {
	t.Helper()
	h, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]bool{}
	for n := range h.Snapshots {
		out[n] = true
	}
	return out
}

// A valid stamped retirement still retires: keep 1 retires the older one.
func TestNamedRetentionRetiresByAValidKeepLabel(t *testing.T) {
	ctx, _, cat, v, st := scheduledPair(t, "1")
	res, err := cat.Retain(ctx, v, time.Unix(0, 10), false)
	if err != nil || len(res.Deleted) != 1 || res.Deleted[0] != "s-old" {
		t.Fatalf("keep 1: %+v %v; want s-old retired", res.Deleted, err)
	}
	if got := snapshotNames(t, ctx, st); got["s-old"] || !got["s-new"] {
		t.Fatalf("snapshots after the pass: %v", got)
	}
}

// An INVALID explicit keep label is an error: the named pass refuses and
// retires nothing (it is not read as the missing label's default of 7).
func TestNamedRetentionRefusesAnInvalidKeepLabel(t *testing.T) {
	for _, keep := range []string{"x", "0", "-3", "99999999999999999999999", "07"} {
		ctx, _, cat, v, st := scheduledPair(t, keep)
		refusedRound(t, ctx, cat, v, st, "keep "+keep)
	}
}

// A retirement target whose publishing generation is omitted (read as the
// legacy zero) refuses the named pass: nothing is retired.
func TestNamedRetentionRefusesAnUnusableSnapshotGeneration(t *testing.T) {
	ctx, _, cat, v, st := scheduledPair(t, "1")
	plant(t, ctx, st, "s-old", func(s *layout.Snapshot) { s.Gen = 0 }) // omitted in the bytes
	refusedRound(t, ctx, cat, v, st, "an unstamped target")
}

// A stray RETENTION entry beside a named record is left out of the decision:
// the named pass runs on the named rule (the default), so a planted "keep
// nothing" policy retires nothing the default keeps.
func TestNamedRetentionIgnoresAStrayRetentionEntry(t *testing.T) {
	ctx, _, cat, v, st := scheduledPair(t, "2")
	if err := st.WriteRetention(ctx, 0, retain.Policy{}); err != nil {
		t.Fatal(err)
	}
	h0, _, _ := st.ReadHead(ctx)
	res, err := cat.Retain(ctx, v, time.Unix(0, 10), false)
	h1, _, _ := st.ReadHead(ctx)
	if err != nil || len(res.Deleted) != 0 || h1.Gen != h0.Gen || res.Policy != retain.DefaultPolicy() {
		t.Fatalf("a stray keep-nothing entry: %+v policy %+v %v (gen %d -> %d); want the default policy, nothing retired", res.Deleted, res.Policy, err, h0.Gen, h1.Gen)
	}
}

// A MISSING keep label on a named record is as unreadable as a malformed one
// (every named producer writes it): the pass refuses; the default of 7 is the
// legacy pass's only.
func TestNamedRetentionRefusesAMissingKeepLabel(t *testing.T) {
	ctx, _, cat, v, st := scheduledPair(t, "-")
	refusedRound(t, ctx, cat, v, st, "a missing keep label")
}

// A zero creation time on a snapshot the named pass ranks (every producer
// stamps one, so zero is a lost time) refuses the pass.
func TestNamedRetentionRefusesAZeroCreationTime(t *testing.T) {
	ctx, _, cat, v, st := scheduledPair(t, "1")
	plant(t, ctx, st, "s-old", func(s *layout.Snapshot) { s.Meta.CreatedNs = 0 })
	refusedRound(t, ctx, cat, v, st, "a zero creation time")
}

// A named record with no scheduled snapshot at all (only ordinary ones) is
// not a refusal: the pass runs on the default policy and retires nothing it
// keeps, so a volume without a schedule logs no refusal every round.
func TestNamedRetentionWithNoScheduledSnapshotDoesNotRefuse(t *testing.T) {
	ctx, ff, cat, v, r := namedVolume(t)
	poolDirs(t, ff, v)
	c := namedPut(t, ctx, r, 1, "ordinary")
	r.SetSnapshot("manual", layout.SnapshotMeta{CreatedNs: 1, Class: layout.ClassSemantic}, 0)
	if err := namedCommit(ctx, r, 1, map[uint64]*storage.ChunkRef{1: &c}); err != nil {
		t.Fatal(err)
	}
	st, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	h0, _, _ := st.ReadHead(ctx)
	res, err := cat.Retain(ctx, v, time.Unix(0, 10), false)
	h1, _, _ := st.ReadHead(ctx)
	if err != nil || len(res.Deleted) != 0 || h1.Gen != h0.Gen || len(h0.Snapshots) != 1 {
		t.Fatalf("no scheduled snapshot: %+v %v (gen %d -> %d, %d snapshots); want no refusal, nothing retired", res.Deleted, err, h0.Gen, h1.Gen, len(h0.Snapshots))
	}
}

// After a refused retention the clean still runs (a stuck snapshot must not
// stop garbage collection for ever): it collects an ordinary cut's garbage and
// nothing a planted snapshot reaches.
func TestNamedRetentionRefusedThenTheCleanCollectsOnlyOrdinaryGarbage(t *testing.T) {
	ctx, ff, cat, v, r := namedVolume(t)
	poolDirs(t, ff, v)
	keep1 := map[string]string{retain.LabelScheduleKeep: "1"}
	snapped := namedPut(t, ctx, r, 1, "snapped")
	r.SetSnapshot("s-old", layout.SnapshotMeta{CreatedNs: 1, Class: layout.ClassScheduled, Labels: keep1}, 0)
	if err := namedCommit(ctx, r, 1, map[uint64]*storage.ChunkRef{1: &snapped}); err != nil {
		t.Fatal(err)
	}
	garbage := namedPut(t, ctx, r, 1, "overwritten") // committed, then replaced: no root reaches it
	if err := namedCommit(ctx, r, 2, map[uint64]*storage.ChunkRef{1: &garbage}); err != nil {
		t.Fatal(err)
	}
	cur := namedPut(t, ctx, r, 1, "current")
	if err := namedCommit(ctx, r, 3, map[uint64]*storage.ChunkRef{1: &cur}); err != nil {
		t.Fatal(err)
	}
	st, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	plant(t, ctx, st, "s-old", func(s *layout.Snapshot) { s.Meta.CreatedNs = 0 })
	if _, err := cat.Retain(ctx, v, time.Unix(0, 10), false); !errors.Is(err, ErrNamedRetentionRefused) || !strings.Contains(err.Error(), "s-old") {
		t.Fatalf("retention: %v; want refused, naming s-old", err)
	}
	if _, err := cat.CleanNamed(ctx, v); err != nil {
		t.Fatal(err)
	}
	if objectPresent(t, cat, v, objectOf(t, garbage)) {
		t.Fatal("the ordinary garbage survived the clean after the refused retention")
	}
	if !objectPresent(t, cat, v, objectOf(t, snapped)) || !objectPresent(t, cat, v, objectOf(t, cur)) {
		t.Fatal("the clean removed an object a snapshot or the current image reaches")
	}
}

// A way round the generation refusal: an old snapshot with no
// publishing generation, then a record WRITE before the pass (here a cut).
// The write must not stamp it, so the pass still refuses and the snapshot is
// intact.
func TestNamedRetentionAWriteBeforeThePassDoesNotStampAnOldSnapshot(t *testing.T) {
	ctx, ff, cat, v, r := namedVolume(t)
	poolDirs(t, ff, v)
	keep1 := map[string]string{retain.LabelScheduleKeep: "1"}
	for i, name := range []string{"s-old", "s-new"} {
		c := namedPut(t, ctx, r, 1, name)
		r.SetSnapshot(name, layout.SnapshotMeta{CreatedNs: int64(i + 1), Class: layout.ClassScheduled, Labels: keep1}, 0)
		if err := namedCommit(ctx, r, uint64(i+1), map[uint64]*storage.ChunkRef{1: &c}); err != nil {
			t.Fatal(err)
		}
	}
	st, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	plant(t, ctx, st, "s-old", func(s *layout.Snapshot) { s.Gen = 0 })
	planted, _, _ := st.ReadHead(ctx)
	// A commit lands over it and publishes a fresh snapshot in the same write.
	c := namedPut(t, ctx, r, 1, "after")
	r.SetSnapshot("s-fresh", layout.SnapshotMeta{CreatedNs: 3, Class: layout.ClassScheduled, Labels: keep1}, 0)
	if err := namedCommit(ctx, r, 3, map[uint64]*storage.ChunkRef{1: &c}); err != nil {
		t.Fatalf("a cut over a record carrying an unstamped snapshot: %v; want it written (a holder does not stop serving for it)", err)
	}
	h, _, _ := st.ReadHead(ctx)
	if h.Gen <= planted.Gen {
		t.Fatalf("the cut did not land: gen %d -> %d", planted.Gen, h.Gen)
	}
	if !reflect.DeepEqual(h.Snapshots["s-old"], planted.Snapshots["s-old"]) {
		t.Fatalf("the cut changed the old entry: %+v -> %+v; want it carried unchanged", planted.Snapshots["s-old"], h.Snapshots["s-old"])
	}
	if f, ok := h.Snapshots["s-fresh"]; !ok || f.Gen == 0 {
		t.Fatalf("the fresh snapshot published by the cut: %+v present %v; want it stamped", f, ok)
	}
	_, err = cat.Retain(ctx, v, time.Unix(0, 10), false)
	if !errors.Is(err, ErrNamedRetentionRefused) || !strings.Contains(err.Error(), "s-old") {
		t.Fatalf("retention after the cut: %v; want refused, naming s-old", err)
	}
	after, _, _ := st.ReadHead(ctx)
	if after.Gen != h.Gen || !reflect.DeepEqual(after.Snapshots["s-old"], planted.Snapshots["s-old"]) {
		t.Fatal("the refused pass wrote the record or changed the old entry")
	}
}
