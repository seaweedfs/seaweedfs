//go:build linux

package lifecycle

import (
	"os"
	"path/filepath"
	"testing"
)

func TestPlacementRepeatKeepsRecordAndChangedPlanReplacesIt(t *testing.T) {
	dir := t.TempDir()
	store, err := OpenPlacementIntentStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	plan := PlacementPlan{VolumeID: "volume", DesiredRF: 1, Candidates: []PlacementCandidate{{ServerID: "node", ReplicaID: "r1", Source: PlacementSourceExistingReplica}}}
	if _, err := store.ApplyPlan(plan); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "volume.json")
	original, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	// Reloading must not cause an otherwise equal import to rewrite the file.
	store, err = OpenPlacementIntentStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyPlan(plan); err != nil {
		t.Fatal(err)
	}
	repeated, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(original, repeated) || !original.ModTime().Equal(repeated.ModTime()) {
		t.Fatal("equal placement plan rewrote its durable record")
	}
	plan.Candidates[0].ReplicaID = "r2"
	if _, err := store.ApplyPlan(plan); err != nil {
		t.Fatal(err)
	}
	changed, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if os.SameFile(repeated, changed) {
		t.Fatal("changed placement did not replace its record")
	}
	reopened, err := OpenPlacementIntentStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	got, ok := reopened.GetPlacementSnapshot("volume")
	if !ok || len(got.Slots) != 1 || got.Slots[0].ReplicaID != "r2" {
		t.Fatalf("changed plan did not survive reload: %+v", got)
	}
}
