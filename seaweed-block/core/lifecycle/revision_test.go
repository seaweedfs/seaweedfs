package lifecycle

import (
	"path/filepath"
	"testing"
)

// Each committed change of a store moves its Revision: the product loop
// reuses its last placement pass while every Revision it read stands still,
// so a mutator that changed records without moving it would hide the change.
func TestEveryStoreMutatorMovesRevision(t *testing.T) {
	dir := t.TempDir()
	moved := func(t *testing.T, name string, rev func() uint64, mutate func() error) {
		t.Helper()
		before := rev()
		if err := mutate(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if rev() == before {
			t.Fatalf("%s changed the store but left its Revision at %d", name, before)
		}
	}

	vols, err := OpenFileStore(filepath.Join(dir, "volumes"))
	if err != nil {
		t.Fatal(err)
	}
	var layout string
	moved(t, "CreateVolume", vols.Revision, func() error {
		rec, err := vols.CreateVolume(VolumeSpec{VolumeID: "v1", SizeBytes: 1 << 20, ReplicationFactor: 1})
		layout = rec.Spec.LayoutID
		return err
	})
	moved(t, "AttachVolume", vols.Revision, func() error { _, err := vols.AttachVolume("v1", "node-a"); return err })
	moved(t, "DetachVolume", vols.Revision, func() error { _, err := vols.DetachVolume("v1", "node-a"); return err })
	moved(t, "MarkStoreReady", vols.Revision, func() error { _, err := vols.MarkStoreReady("v1", layout); return err })
	moved(t, "DeleteVolume", vols.Revision, func() error { return vols.DeleteVolume("v1") })

	places, err := OpenPlacementIntentStore(filepath.Join(dir, "placements"))
	if err != nil {
		t.Fatal(err)
	}
	plan := func(vol, server string) PlacementPlan {
		return PlacementPlan{VolumeID: vol, DesiredRF: 1, Candidates: []PlacementCandidate{{VolumeID: vol, ServerID: server, PoolID: "pool-0", ReplicaID: "r1", Source: PlacementSourceExistingReplica, DataAddr: "10.0.0.1:7001", CtrlAddr: "10.0.0.1:7002"}}}
	}
	moved(t, "ApplyPlan", places.Revision, func() error { _, err := places.ApplyPlan(plan("p1", "node-a")); return err })
	moved(t, "ImportPlans", places.Revision, func() error { return places.ImportPlans([]PlacementPlan{plan("p2", "node-b")}) })
	moved(t, "DeletePlacement", places.Revision, func() error { return places.DeletePlacement("p1") })

	nodes, err := OpenNodeInventoryStore(filepath.Join(dir, "nodes"))
	if err != nil {
		t.Fatal(err)
	}
	moved(t, "RegisterNode", nodes.Revision, func() error {
		_, err := nodes.RegisterNode(NodeRegistration{ServerID: "node-a", DataAddr: "10.0.0.1:9200", CtrlAddr: "10.0.0.1:9100"})
		return err
	})
	moved(t, "ImportNodes", nodes.Revision, func() error {
		return nodes.ImportNodes([]NodeRegistration{{ServerID: "node-b", DataAddr: "10.0.0.2:9200", CtrlAddr: "10.0.0.2:9100"}})
	})
	moved(t, "RemoveNode", nodes.Revision, func() error { return nodes.RemoveNode("node-a") })

	binds, err := OpenWorkspaceBindingStore(filepath.Join(dir, "bindings"))
	if err != nil {
		t.Fatal(err)
	}
	moved(t, "Register", binds.Revision, func() error {
		return binds.Register(WorkspaceBinding{VolumeID: "b1", ServerID: "node-a", DataAddr: "10.0.0.1:19200", CtrlAddr: "10.0.0.1:19100"})
	})
	moved(t, "Retire", binds.Revision, func() error { return binds.Retire("b1", "node-a", 1) })
	moved(t, "DeleteVolume (bindings)", binds.Revision, func() error { return binds.DeleteVolume("b1") })

	dels, err := OpenDeletionReservationStore(filepath.Join(dir, "deletions"))
	if err != nil {
		t.Fatal(err)
	}
	moved(t, "Admit", dels.Revision, func() error { _, err := dels.Admit("d1", "t1"); return err })
	moved(t, "Abort", dels.Revision, func() error { _, err := dels.Abort("d1", "t1"); return err })
	moved(t, "Admit again", dels.Revision, func() error { _, err := dels.Admit("d1", "t2"); return err })
	moved(t, "Commit", dels.Revision, func() error { _, err := dels.Commit("d1", "t2"); return err })
}
