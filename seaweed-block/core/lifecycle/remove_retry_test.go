package lifecycle

import (
	"os"
	"path/filepath"
	"testing"
)

func TestFailedRemoveKeepsRecordForRetry(t *testing.T) {
	for _, kind := range []string{"node", "placement", "volume"} {
		t.Run(kind, func(t *testing.T) {
			dir := t.TempDir()
			var remove func() error
			var present func() bool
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
				present = func() bool { _, a := s.GetNode("v"); _, b := s.GetNodeSnapshot("v"); return a && b }
			case "placement":
				s, err := OpenPlacementIntentStore(dir)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := s.ApplyPlan(PlacementPlan{VolumeID: "v", DesiredRF: 1, Candidates: []PlacementCandidate{{ServerID: "node", ReplicaID: "r1", Source: PlacementSourceExistingReplica}}}); err != nil {
					t.Fatal(err)
				}
				remove = func() error { return s.DeletePlacement("v") }
				present = func() bool { _, a := s.GetPlacement("v"); _, b := s.GetPlacementSnapshot("v"); return a && b }
			case "volume":
				s, err := OpenFileStore(dir)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := s.CreateVolume(VolumeSpec{VolumeID: "v", SizeBytes: 1 << 20, ReplicationFactor: 1}); err != nil {
					t.Fatal(err)
				}
				remove = func() error { return s.DeleteVolume("v") }
				present = func() bool { _, a := s.GetVolume("v"); _, b := s.GetVolumeSnapshot("v"); return a && b }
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
			if !present() {
				t.Fatal("failed removal hid retry record or snapshot")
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
			if present() {
				t.Fatal("successful removal left record present")
			}
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Fatalf("record file survived successful retry: %v", err)
			}
		})
	}
}
