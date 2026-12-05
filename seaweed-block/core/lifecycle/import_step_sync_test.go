//go:build linux

package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"reflect"
	"testing"
	"time"
)

func TestImportStepSyncsChangedFilesThenOneDirectory(t *testing.T) {
	for _, kind := range []string{"nodes", "placements"} {
		for _, failure := range []string{"none", "file", "second-file", "directory"} {
			t.Run(kind+"/"+failure, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestImportStepSyncChild$", "-test.timeout=8s")
				cmd.Env = append(os.Environ(), "IMPORT_STEP_KIND="+kind, "IMPORT_STEP_FAILURE="+failure)
				if out, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("import control: %v context=%v\n%s", err, ctx.Err(), out)
				}
			})
		}
	}
}

func TestImportStepSyncChild(t *testing.T) {
	kind := os.Getenv("IMPORT_STEP_KIND")
	if kind == "" {
		t.Skip("isolated filesystem hooks")
	}
	failure := os.Getenv("IMPORT_STEP_FAILURE")
	dir := t.TempDir()
	var apply func(bool) error
	var snapshot func() any
	var reopen func() any
	var values func() []string
	var wantValues []string
	if kind == "nodes" {
		store, err := OpenNodeInventoryStore(dir)
		if err != nil {
			t.Fatal(err)
		}
		nodes := []NodeRegistration{{ServerID: "a", Addr: "127.0.0.1:19001"}, {ServerID: "b", Addr: "127.0.0.1:19001"}, {ServerID: "unchanged", Addr: "127.0.0.1:19001"}}
		apply = func(change bool) error {
			next := append([]NodeRegistration(nil), nodes...)
			if change {
				next[0].Addr = "127.0.0.1:19002"
				next[1].Addr = "127.0.0.1:19002"
			}
			return store.ImportNodes(next)
		}
		snapshot = func() any {
			var got []NodeRegistration
			for _, node := range nodes {
				r, _ := store.GetNodeSnapshot(node.ServerID)
				got = append(got, r)
			}
			return got
		}
		values = func() []string {
			var got []string
			for _, node := range nodes {
				r, _ := store.GetNodeSnapshot(node.ServerID)
				got = append(got, r.Addr)
			}
			return got
		}
		wantValues = []string{"127.0.0.1:19002", "127.0.0.1:19002", "127.0.0.1:19001"}
		reopen = func() any {
			s, err := OpenNodeInventoryStore(dir)
			if err != nil {
				t.Fatal(err)
			}
			store = s
			return s.ListNodes()
		}
	} else {
		store, err := OpenPlacementIntentStore(dir)
		if err != nil {
			t.Fatal(err)
		}
		plans := make([]PlacementPlan, 3)
		for i, id := range []string{"a", "b", "unchanged"} {
			plans[i] = PlacementPlan{VolumeID: id, DesiredRF: 1, Candidates: []PlacementCandidate{{ServerID: "node", ReplicaID: "r1", Source: PlacementSourceExistingReplica}}}
		}
		apply = func(change bool) error {
			next := make([]PlacementPlan, len(plans))
			copy(next, plans)
			for i := range next {
				next[i].Candidates = append([]PlacementCandidate(nil), plans[i].Candidates...)
			}
			if change {
				next[0].Candidates[0].ReplicaID = "r2"
				next[1].Candidates[0].ReplicaID = "r2"
			}
			return store.ImportPlans(next)
		}
		snapshot = func() any {
			var got []PlacementIntent
			for _, p := range plans {
				r, _ := store.GetPlacementSnapshot(p.VolumeID)
				got = append(got, r)
			}
			return got
		}
		values = func() []string {
			var got []string
			for _, p := range plans {
				r, _ := store.GetPlacementSnapshot(p.VolumeID)
				if len(r.Slots) != 1 {
					return nil
				}
				got = append(got, r.Slots[0].ReplicaID)
			}
			return got
		}
		wantValues = []string{"r2", "r2", "r1"}
		reopen = func() any {
			s, err := OpenPlacementIntentStore(dir)
			if err != nil {
				t.Fatal(err)
			}
			store = s
			return s.ListPlacements()
		}
	}
	if err := apply(false); err != nil {
		t.Fatal(err)
	}
	old := snapshot()
	var events []string
	fault := errors.New("injected import sync failure")
	// Qualify the portable per-file fallback independently of the syncfs path.
	useSyncfs := false
	durableRecordHooksForTest.Store(&durableRecordHooks{
		batchSyncfs: &useSyncfs,
		fileSync: func(file *os.File) error {
			events = append(events, "file")
			if failure == "file" || failure == "second-file" && len(events) == 2 {
				return fault
			}
			return file.Sync()
		},
		dirSync: func(path string) error {
			events = append(events, "directory")
			if !reflect.DeepEqual(snapshot(), old) {
				t.Fatal("step published before its directory barrier")
			}
			if path != dir {
				t.Fatal("wrong import directory barrier")
			}
			if failure == "directory" {
				return fault
			}
			return syncBindingParent(path)
		},
	})
	defer durableRecordHooksForTest.Store(nil)
	err := apply(true)
	want := []string{"file", "file", "directory"}
	if failure == "file" {
		want = []string{"file"}
	} else if failure == "second-file" {
		want = []string{"file", "file"}
	}
	if !reflect.DeepEqual(events, want) {
		t.Fatalf("events %v want %v", events, want)
	}
	if failure != "none" {
		if !errors.Is(err, fault) {
			t.Fatalf("sync failure hidden: %v", err)
		}
		if !reflect.DeepEqual(snapshot(), old) {
			t.Fatal("failed step changed the published snapshot")
		}
		// A failed step requires recovery before any further mutations.
		durableRecordHooksForTest.Store(nil)
		if err := apply(true); !errors.Is(err, ErrLifecycleRecoveryRequired) {
			t.Fatalf("mutation after failed persistence: %v", err)
		}
		reopen()
		if err := apply(true); err != nil {
			t.Fatal(err)
		}
	} else if err != nil {
		t.Fatal(err)
	}
	if got := values(); !reflect.DeepEqual(got, wantValues) {
		t.Fatalf("completed import published %v want %v", got, wantValues)
	}
	completed := snapshot()
	durableRecordHooksForTest.Store(nil)
	if !reflect.DeepEqual(reopen(), completed) {
		t.Fatal("completed import did not survive reopen")
	}
	if got := values(); !reflect.DeepEqual(got, wantValues) {
		t.Fatalf("reopened store holds %v want %v", got, wantValues)
	}
	events = nil
	durableRecordHooksForTest.Store(&durableRecordHooks{fileSync: func(*os.File) error { return fmt.Errorf("unchanged file synced") }, dirSync: func(string) error { return fmt.Errorf("unchanged directory synced") }})
	if err := apply(true); err != nil {
		t.Fatalf("unchanged step did I/O: %v", err)
	}
}
