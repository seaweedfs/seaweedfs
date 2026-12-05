package lifecycle

import (
	"errors"
	"strings"
	"testing"
)

func TestImportRejectionNamesTheEntry(t *testing.T) {
	nodes, err := OpenNodeInventoryStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	err = nodes.ImportNodes([]NodeRegistration{{ServerID: "good", Addr: "127.0.0.1:19001"}, {ServerID: "no-addr"}})
	if !errors.Is(err, ErrInvalidNodeRegistration) || !strings.Contains(err.Error(), "no-addr") {
		t.Fatalf("node import error = %v, want ErrInvalidNodeRegistration naming no-addr", err)
	}
	if _, ok := nodes.GetNodeSnapshot("good"); ok {
		t.Fatal("rejected node step published an entry")
	}
	if err := nodes.ImportNodes([]NodeRegistration{{ServerID: "good", Addr: "127.0.0.1:19001"}}); err != nil {
		t.Fatalf("validation rejection blocked the next import: %v", err)
	}

	placements, err := OpenPlacementIntentStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	valid := PlacementPlan{VolumeID: "good", DesiredRF: 1, Candidates: []PlacementCandidate{{ServerID: "node", ReplicaID: "r1", Source: PlacementSourceExistingReplica}}}
	short := PlacementPlan{VolumeID: "short", DesiredRF: 2, Candidates: valid.Candidates}
	err = placements.ImportPlans([]PlacementPlan{valid, short})
	if !errors.Is(err, ErrInsufficientPlacementCandidates) || !strings.Contains(err.Error(), "short") {
		t.Fatalf("placement import error = %v, want ErrInsufficientPlacementCandidates naming short", err)
	}
	if _, ok := placements.GetPlacementSnapshot("good"); ok {
		t.Fatal("rejected placement step published an entry")
	}
	if err := placements.ImportPlans([]PlacementPlan{valid}); err != nil {
		t.Fatalf("validation rejection blocked the next import: %v", err)
	}
}
