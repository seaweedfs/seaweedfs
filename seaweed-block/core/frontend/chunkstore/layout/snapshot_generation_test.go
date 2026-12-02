package layout

import (
	"bytes"
	"testing"
)

// Fixed bytes cover an unbound snapshot: its identity does not depend on
// request-id metadata, the current image, a timestamp, or the current HEAD gen.
func TestSnapshotPublishingGenerationGolden(t *testing.T) {
	raw := []byte(`{"version":1,"volume_id":"00000000000000000000000000000001","epoch":0,"holder":"","activity":{"kind":"idle"},"position":0,"snapshots":{"daily":{"root":"0000000000000000000000000000000000000000000000000000000000000000","gen":42}}}`)
	id, err := ParseVolumeID("00000000000000000000000000000001")
	if err != nil {
		t.Fatal(err)
	}
	h, err := DecodeHead(raw, 50, id)
	if err != nil {
		t.Fatal(err)
	}
	got, err := h.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, raw) {
		t.Fatalf("publishing identity lost: %s", got)
	}
}

func TestLegacySnapshotStampKeepsOneIdentityAcrossRetry(t *testing.T) {
	h := idleHead()
	h.Snapshots = map[string]Snapshot{"daily": {Root: RootName{}}, "scheduled": {Root: RootName{}}}
	next, changed, err := h.StampSnapshotGenerations()
	if err != nil || !changed {
		t.Fatalf("stamp: changed=%v err=%v", changed, err)
	}
	if next.Version != HeadVersion1 || next.Snapshots["daily"].Gen != 8 || next.Snapshots["scheduled"].Gen != 8 {
		t.Fatalf("stamp: %+v", next)
	}
	if h.Snapshots["daily"].Gen != 0 || h.Version != 0 {
		t.Fatal("input mutated before CAS")
	}
	raw, err := next.Encode()
	if err != nil {
		t.Fatal(err)
	}
	persisted, err := DecodeHead(raw, 8, h.VolumeID)
	if err != nil {
		t.Fatal(err)
	}
	again, changed, err := persisted.StampSnapshotGenerations()
	if err != nil || changed || again.Snapshots["daily"].Gen != 8 {
		t.Fatalf("lost answer reminted identity: %+v changed=%v err=%v", again, changed, err)
	}
	// An unrelated HEAD write changes the CAS generation, never snapshot identity.
	persisted.Gen = 19
	again, changed, err = persisted.StampSnapshotGenerations()
	if err != nil || changed || again.Snapshots["daily"].Gen != 8 {
		t.Fatal("unrelated HEAD update changed incarnation")
	}
}

func TestSnapshotDeleteTargetSparesAnUnchangedImageRecreation(t *testing.T) {
	h := idleHead()
	h.Version = HeadVersion1
	h.Snapshots = map[string]Snapshot{"daily": {Root: RootName{}, Gen: 8}}
	// The image and position are unchanged, only the publication is new.
	recreated := h.clone()
	s := recreated.Snapshots["daily"]
	s.Gen = 12
	recreated.Snapshots["daily"] = s
	next, changed, err := recreated.DeleteSnapshotAt("daily", 8)
	if err != nil || changed || next.Snapshots["daily"].Gen != 12 {
		t.Fatalf("stale target removed replacement: %+v %v %v", next, changed, err)
	}
	next, changed, err = h.DeleteSnapshotAt("daily", 8)
	if err != nil || !changed || len(next.Snapshots) != 0 {
		t.Fatalf("exact target not removed: %+v %v %v", next, changed, err)
	}
	_, changed, err = next.DeleteSnapshotAt("daily", 8)
	if err != nil || changed {
		t.Fatal("admitted target already gone must succeed without removal")
	}
	legacy := idleHead()
	legacy.Snapshots = map[string]Snapshot{"daily": {Root: RootName{}}}
	if _, _, err = legacy.DeleteSnapshotAt("daily", 8); err != ErrSnapshotGenerationMissing {
		t.Fatalf("legacy admission must require stamp: %v", err)
	}
	if _, _, err = h.DeleteSnapshotAt("daily", 0); err != ErrSnapshotGenerationMissing {
		t.Fatalf("zero became an identity: %v", err)
	}
}

func TestSnapshotGenerationRefusesInvalidBytesAndKeepsLegacyBytes(t *testing.T) {
	h := idleHead()
	h.Snapshots = map[string]Snapshot{"legacy": {Root: RootName{}}}
	raw, err := h.Encode()
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeHead(raw, h.Gen, h.VolumeID)
	if err != nil || decoded.Snapshots["legacy"].Gen != 0 {
		t.Fatalf("legacy: %v", err)
	}
	again, err := decoded.Encode()
	if err != nil || !bytes.Equal(again, raw) {
		t.Fatal("legacy bytes changed")
	}
	h.Version = HeadVersion1
	s := h.Snapshots["legacy"]
	s.Gen = 8
	h.Snapshots["legacy"] = s
	raw, err = h.Encode()
	if err != nil {
		t.Fatal(err)
	}
	zero := bytes.Replace(raw, []byte(`"gen":8`), []byte(`"gen":0`), 1)
	if _, err = DecodeHead(zero, 8, h.VolumeID); err == nil {
		t.Fatal("explicit zero accepted")
	}
	oldVersion := bytes.Replace(raw, []byte(`"version":1,`), nil, 1)
	if _, err = DecodeHead(oldVersion, 8, h.VolumeID); err == nil {
		t.Fatal("v1.0 accepted publishing generation")
	}
	exhausted := idleHead()
	exhausted.Gen = ^uint64(0)
	exhausted.Snapshots = map[string]Snapshot{"legacy": {Root: RootName{}}}
	if _, _, err = exhausted.StampSnapshotGenerations(); err != ErrHeadGenerationExhausted {
		t.Fatalf("exhaustion: %v", err)
	}
}

func TestSnapshotDeleteTargetKeepsDependentAndStateGuards(t *testing.T) {
	h := idleHead()
	h.Version = HeadVersion1
	h.Snapshots = map[string]Snapshot{"daily": {Root: RootName{}, Gen: 8, Dependents: deps(RootName{}, "target")}}
	if _, _, err := h.DeleteSnapshotAt("daily", 8); err == nil {
		t.Fatal("dependent bypassed")
	}
	h.State = StateDeleting
	if _, _, err := h.DeleteSnapshotAt("daily", 8); err == nil {
		t.Fatal("volume deleting bypassed")
	}
}

func TestSnapshotDeleteCASConflictKeepsCapturedIncarnation(t *testing.T) {
	h := idleHead()
	h.Version = HeadVersion1
	h.Snapshots = map[string]Snapshot{"daily": {Root: RootName{}, Gen: 7}}
	st := &memHead{h: &h}
	st.hook = func() { s := st.h.Snapshots["daily"]; s.Gen = 9; st.h.Snapshots["daily"] = s; st.h.Gen = 9 }
	if _, err := RunDeleteSnapshotAt(t.Context(), st, "daily", 7); err != ErrPrecondition {
		t.Fatalf("CAS race: %v", err)
	}
	next, err := RunDeleteSnapshotAt(t.Context(), st, "daily", 7)
	if err != nil || next.Snapshots["daily"].Gen != 9 {
		t.Fatalf("retry removed replacement: %+v %v", next, err)
	}
}

func TestDeleteSnapshotAt_Closure(t *testing.T) {
	h := idleHead()
	h.Version = HeadVersion1
	h.Snapshots = map[string]Snapshot{"daily": {Root: RootName{}, Gen: 7}}
	next, changed, err := h.DeleteSnapshotAt("daily", 7)
	if err != nil || !changed {
		t.Fatalf("removal: %v %v", changed, err)
	}
	if _, err := next.Encode(); err != nil {
		t.Fatalf("result cannot encode: %v", err)
	}
}

func TestRunDeleteSnapshotAt_InterruptAtEveryStep(t *testing.T) {
	h := idleHead()
	h.Version = HeadVersion1
	h.Snapshots = map[string]Snapshot{"daily": {Root: RootName{}, Gen: 7}}
	interruptHead(t, h, func(st HeadStore) error { _, err := RunDeleteSnapshotAt(t.Context(), st, "daily", 7); return err }, func(t *testing.T, next Head) {
		if _, found := next.Snapshots["daily"]; found {
			t.Fatal("target still present")
		}
	})
}

// A version-1 HEAD with one stamped and one legacy entry (written before
// write-time stamping) is read tolerantly, and its next write stamps the
// legacy entry with that write's generation; the stamped one keeps its own.
func TestMixedLegacyVersionOneHeadIsStampedOnWrite(t *testing.T) {
	h := idleHead()
	h.Version = HeadVersion1
	h.Snapshots = map[string]Snapshot{"old": {Root: RootName{}, Gen: 4}, "legacy": {Root: RootName{}}}
	next, changed, err := h.StampSnapshotGenerations()
	if err != nil || !changed {
		t.Fatalf("stamp a mixed version-1 HEAD: changed %v, %v", changed, err)
	}
	if next.Snapshots["old"].Gen != 4 || next.Snapshots["legacy"].Gen != h.Gen+1 {
		t.Fatalf("stamped %+v; want old 4, legacy %d", next.Snapshots, h.Gen+1)
	}
}

func TestSnapshotDeletePreservesPublishedSibling(t *testing.T) {
	h := idleHead()
	h.Version = HeadVersion1
	h.Snapshots = map[string]Snapshot{"remove": {Root: RootName{}, Gen: 7}, "keep": {Root: RootName{}, Gen: 4}}
	st := &memHead{h: &h}
	next, err := RunDeleteSnapshotAt(t.Context(), st, "remove", 7)
	if err != nil {
		t.Fatal(err)
	}
	if len(next.Snapshots) != 1 || next.Snapshots["keep"].Gen != 4 {
		t.Fatalf("survivor identity lost: %+v", next.Snapshots)
	}
	if len(h.Snapshots) != 2 || h.Snapshots["keep"].Gen != 4 || h.Snapshots["remove"].Gen != 7 {
		t.Fatal("source HEAD mutated")
	}
	raw, err := next.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(raw, []byte(`"gen":4`)) {
		t.Fatalf("survivor bytes lost generation: %s", raw)
	}
	reread, err := DecodeHead(raw, next.Gen, h.VolumeID)
	if err != nil || reread.Snapshots["keep"].Gen != 4 {
		t.Fatalf("persisted survivor: %v", err)
	}
}

// A version-1 HEAD with an unstamped entry still encodes (reads stay
// tolerant, so such a HEAD written before stamping opens), and the write
// check refuses it.
func TestVersionOneHeadRefusesUnstampedSnapshotOnWriteOnly(t *testing.T) {
	h := idleHead()
	h.Version = HeadVersion1
	h.Snapshots = map[string]Snapshot{"legacy": {Root: RootName{}}}
	if _, err := h.Encode(); err != nil {
		t.Fatalf("a version-1 HEAD with a gen-0 snapshot does not encode: %v (reads must stay tolerant)", err)
	}
	if err := h.checkWrite(); err == nil {
		t.Fatal("the write check accepted a version-1 HEAD with a gen-0 snapshot")
	}
}

func TestSnapshotOperationEntryUsesBoundPublishingGeneration(t *testing.T) {
	_, h, req := commitFixture(t)
	meta := SnapshotMeta{Operation: &SnapshotOperationBinding{ID: "create", Instance: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", Owner: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", Sequence: 1, Fingerprint: "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}}
	next, changed, err := h.Commit(me, req.Session, RootName{}, req.Position, req.Snapshot, meta, StateLive)
	if err != nil || !changed {
		t.Fatalf("commit: changed=%t err=%v", changed, err)
	}
	snapshot := next.Snapshots[req.Snapshot]
	if snapshot.Gen != h.Gen+1 || snapshot.Gen != snapshot.Meta.Operation.Generation {
		t.Fatalf("entry and receipt generation diverge: %+v", snapshot)
	}
	if h.Snapshots[req.Snapshot].Gen != 0 {
		t.Fatal("source HEAD mutated")
	}
}
