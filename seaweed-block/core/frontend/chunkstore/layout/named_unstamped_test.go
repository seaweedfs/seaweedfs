package layout

import (
	"context"
	"reflect"
	"testing"
)

// unstampedNamed is a born named record holding one snapshot entry "old" with
// no publishing generation (stored bytes a writer could leave).
func unstampedNamed(t *testing.T) Head {
	t.Helper()
	h := namedRecord(t, "unst")
	h.Gen = 1
	h.Snapshots = map[string]Snapshot{"old": {Root: *h.Current, Position: h.Position, Meta: SnapshotMeta{CreatedNs: 1, Class: ClassScheduled}}}
	return h
}

// On a named record ONLY a snapshot's publication owns its generation: a
// write (here the claim) never restamps a pre-existing unstamped entry, and
// the write is not refused for carrying it.
func TestNamedWriteKeepsAPreExistingUnstampedSnapshotUnstamped(t *testing.T) {
	h := unstampedNamed(t)
	st := namedMemHead{&memHead{h: &h}}
	local := LocalRoot{Geometry: namedGeo, ClaimID: "k1", Fresh: true, Position: h.Position, CanStartFrom: anyStart}
	if _, err := StartAt(context.Background(), st, "srv-a", Endpoint{}, local, At{VolumeID: h.VolumeID, Gen: h.Gen}); err != nil {
		t.Fatalf("a claim of a named record carrying an unstamped snapshot: %v; want it written", err)
	}
	if g := st.h.Snapshots["old"].Gen; g != 0 {
		t.Fatalf("the claim stamped the pre-existing snapshot with generation %d; want it left unstamped", g)
	}
	// The same holder restarts (rule 4's restart write): it serves, the entry
	// is carried byte-identical.
	before := st.h.Snapshots["old"]
	gen := st.h.Gen
	if _, err := StartAt(context.Background(), st, "srv-a", Endpoint{}, LocalRoot{Geometry: namedGeo, ClaimID: "k1", Position: st.h.Position}, At{VolumeID: st.h.VolumeID, Gen: st.h.Gen}); err != nil || st.h.Gen != gen+1 {
		t.Fatalf("the restart over the unstamped entry: %v (gen %d -> %d); want it written", err, gen, st.h.Gen)
	}
	if !reflect.DeepEqual(st.h.Snapshots["old"], before) {
		t.Fatalf("the restart changed the old entry: %+v -> %+v", before, st.h.Snapshots["old"])
	}
}

// The legacy record still stamps: a version-1 record that is not named gives
// its unstamped entries the write's generation (the upgrade's rule).
func TestLegacyWriteStillStampsAnUnstampedSnapshot(t *testing.T) {
	h := Unclaimed(idFor("legacy-unst"), nil)
	h.Gen = 1
	h.Version = HeadVersion1
	empty := EmptyRoot
	h.Snapshots = map[string]Snapshot{"old": {Root: empty, Meta: SnapshotMeta{CreatedNs: 1, Class: ClassScheduled}}}
	next, err := h.stampedForWriteOver(h)
	if err != nil || next.Snapshots["old"].Gen != h.Gen+1 {
		t.Fatalf("legacy stamping: gen %d, %v; want %d", next.Snapshots["old"].Gen, err, h.Gen+1)
	}
}
