package lifecycle

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestFailedRemoveKeepsRecordForRetry(t *testing.T) {
	for _, kind := range []string{"node", "placement", "volume"} {
		t.Run(kind, func(t *testing.T) {
			dir := t.TempDir()
			var remove func() error
			var present func() (record, snapshot bool)
			wasDeleted := func() bool { return false }
			switch kind {
			case "node":
				s, err := OpenNodeInventoryStore(dir)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := s.RegisterNode(NodeRegistration{ServerID: "v", Addr: "127.0.0.1:19001"}); err != nil {
					t.Fatal(err)
				}
				remove = func() error { return s.RemoveNode("v") }
				present = func() (bool, bool) { _, a := s.GetNode("v"); _, b := s.GetNodeSnapshot("v"); return a, b }
			case "placement":
				s, err := OpenPlacementIntentStore(dir)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := s.ApplyPlan(PlacementPlan{VolumeID: "v", DesiredRF: 1, Candidates: []PlacementCandidate{{ServerID: "node", ReplicaID: "r1", Source: PlacementSourceExistingReplica}}}); err != nil {
					t.Fatal(err)
				}
				remove = func() error { return s.DeletePlacement("v") }
				present = func() (bool, bool) { _, a := s.GetPlacement("v"); _, b := s.GetPlacementSnapshot("v"); return a, b }
			case "volume":
				s, err := OpenFileStore(dir)
				if err != nil {
					t.Fatal(err)
				}
				rec, err := s.CreateVolume(VolumeSpec{VolumeID: "v", SizeBytes: 1 << 20, ReplicationFactor: 1})
				if err != nil {
					t.Fatal(err)
				}
				wasDeleted = func() bool { return s.WasDeleted(VolumeIdentity{"v", rec.Spec.LayoutID}) }
				remove = func() error { return s.DeleteVolume("v") }
				present = func() (bool, bool) { _, a := s.GetVolume("v"); _, b := s.GetVolumeSnapshot("v"); return a, b }
			}
			path := filepath.Join(dir, "v.json")
			backup := path + ".saved"
			if err := os.Rename(path, backup); err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(path, 0700); err != nil {
				t.Fatal(err)
			}
			blocker := filepath.Join(path, "blocker")
			if err := os.WriteFile(blocker, []byte("fixture"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := remove(); err == nil {
				t.Fatal("nonempty-directory removal succeeded")
			}
			if record, snapshot := present(); !record || !snapshot {
				t.Fatalf("failed removal hid retry state: record=%v snapshot=%v", record, snapshot)
			}
			if wasDeleted() {
				t.Fatal("a failed removal counts as a deletion")
			}
			if err := os.Remove(blocker); err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(backup, path); err != nil {
				t.Fatal(err)
			}
			if err := remove(); err != nil {
				t.Fatalf("later removal retry: %v", err)
			}
			if record, snapshot := present(); record || snapshot {
				t.Fatalf("successful removal left state: record=%v snapshot=%v", record, snapshot)
			}
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Fatalf("record file survived successful retry: %v", err)
			}
		})
	}
}

func TestNodeMarshalErrorDoesNotRequireRecovery(t *testing.T) {
	s, err := OpenNodeInventoryStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	var latched []*RecordPersistenceError
	s.SetPersistenceFailureHandler(func(f *RecordPersistenceError) { latched = append(latched, f) })
	reg := NodeRegistration{ServerID: "n", Addr: "127.0.0.1:19001", SeenAt: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)}
	if _, err := s.RegisterNode(reg); err == nil {
		t.Fatal("unencodable SeenAt was accepted")
	}
	reg.SeenAt = time.Now().UTC()
	if _, err := s.RegisterNode(reg); err != nil {
		t.Fatalf("corrected registration after a marshal error: %v", err)
	}
	if len(latched) != 0 {
		t.Fatalf("marshal error reached the persistence policy: %v", latched)
	}
}
