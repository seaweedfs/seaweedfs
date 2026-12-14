//go:build linux

package lifecycle

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestRecordEqualityRequiresRecoveredDirectoryAndConsistentDisk(t *testing.T) {
	for _, kind := range []string{"nodes", "placements"} {
		for _, mode := range []string{"reopen-barrier", "single-directory", "batch-directory", "batch-second-file"} {
			t.Run(kind+"/"+mode, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRecordEqualityRecoveryChild$", "-test.timeout=8s")
				cmd.Env = append(os.Environ(), "RECORD_RECOVERY_KIND="+kind, "RECORD_RECOVERY_MODE="+mode)
				if out, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("recovery control: %v context=%v\n%s", err, ctx.Err(), out)
				}
			})
		}
	}
}

func TestRecordEqualityRecoveryChild(t *testing.T) {
	kind := os.Getenv("RECORD_RECOVERY_KIND")
	if kind == "" {
		t.Skip("isolated recovery hooks")
	}
	mode := os.Getenv("RECORD_RECOVERY_MODE")
	dir := t.TempDir()
	fault := errors.New("injected recovery barrier failure")
	var cause error = fault
	if mode == "syncfs-second-rename" {
		cause = os.ErrNotExist
	}
	useSyncfs := strings.HasPrefix(mode, "syncfs-")
	var apply func(bool) error
	var view func() any
	var reopen func() error
	var otherMutations func() []error
	var setPolicy func(PersistenceFailureHandler)
	var latched func() bool
	if kind == "nodes" {
		var store *NodeInventoryStore
		reopen = func() error { var err error; store, err = OpenNodeInventoryStore(dir); return err }
		apply = func(changed bool) error {
			nodes := []NodeRegistration{{ServerID: "a", Addr: "127.0.0.1:19001", SeenAt: time.Unix(1, 0).UTC()}, {ServerID: "b", Addr: "127.0.0.1:19001", SeenAt: time.Unix(1, 0).UTC()}}
			if changed {
				for i := range nodes {
					nodes[i].Addr = "127.0.0.1:19002"
				}
			}
			if mode == "single-directory" {
				_, err := store.RegisterNode(nodes[0])
				return err
			}
			return store.ImportNodes(nodes)
		}
		view = func() any { return store.ListNodes() }
		setPolicy = func(handler PersistenceFailureHandler) { store.SetPersistenceFailureHandler(handler) }
		latched = func() bool { return store.writeErr != nil }
		otherMutations = func() []error {
			_, e := store.RegisterNode(NodeRegistration{ServerID: "c", Addr: "127.0.0.1:19001"})
			return []error{e, store.ImportNodes(nil), store.RemoveNode("a")}
		}
	} else {
		var store *PlacementIntentStore
		reopen = func() error { var err error; store, err = OpenPlacementIntentStore(dir); return err }
		apply = func(changed bool) error {
			plans := make([]PlacementPlan, 2)
			for i, id := range []string{"a", "b"} {
				plans[i] = PlacementPlan{VolumeID: id, DesiredRF: 1, Candidates: []PlacementCandidate{{ServerID: "node", ReplicaID: "r1", Source: PlacementSourceExistingReplica}}}
				if changed {
					plans[i].Candidates[0].ReplicaID = "r2"
				}
			}
			if mode == "single-directory" {
				_, err := store.ApplyPlan(plans[0])
				return err
			}
			return store.ImportPlans(plans)
		}
		view = func() any { return store.ListPlacements() }
		setPolicy = func(handler PersistenceFailureHandler) { store.SetPersistenceFailureHandler(handler) }
		latched = func() bool { return store.writeErr != nil }
		otherMutations = func() []error {
			_, e := store.ApplyPlan(PlacementPlan{VolumeID: "c", DesiredRF: 1, Candidates: []PlacementCandidate{{ServerID: "node", ReplicaID: "r1", Source: PlacementSourceExistingReplica}}})
			return []error{e, store.ImportPlans(nil), store.DeletePlacement("a")}
		}
	}
	if err := reopen(); err != nil {
		t.Fatal(err)
	}
	if err := apply(false); err != nil {
		t.Fatal(err)
	}
	old := view()
	callbacks := 0
	setPolicy(func(failure *RecordPersistenceError) {
		callbacks++
		record := "<import-step>"
		if mode == "single-directory" {
			record = "a.json"
		}
		if mode == "batch-second-file" || mode == "syncfs-second-rename" {
			record = "b.json"
		}
		if !latched() || failure.Store != dir || failure.Record != record || !errors.Is(failure, cause) {
			t.Fatalf("incorrect failure-policy context: %+v", failure)
		}
	})
	if mode == "reopen-barrier" {
		called := 0
		durableRecordHooksForTest.Store(&durableRecordHooks{dirSync: func(path string) error {
			called++
			if path != dir {
				t.Fatal("recovery synced wrong directory")
			}
			return fault
		}})
		defer durableRecordHooksForTest.Store(nil)
		if err := reopen(); !errors.Is(err, fault) {
			t.Fatalf("loaded records published without a successful recovery barrier: %v calls=%d", err, called)
		}
		if called != 1 {
			t.Fatalf("recovery directory barriers=%d want1", called)
		}
		durableRecordHooksForTest.Store(nil)
		if err := reopen(); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(view(), old) {
			t.Fatal("recovery barrier changed record contents")
		}
		return
	}
	files, filesystemSyncs, renames, directorySyncs, ioCalls := 0, 0, 0, 0, 0
	durableRecordHooksForTest.Store(&durableRecordHooks{batchSyncfs: &useSyncfs,
		crash: func(point string) {
			ioCalls++
			if point == "before-rename" {
				renames++
				if mode == "syncfs-second-rename" && renames == 2 {
					temps, err := filepath.Glob(filepath.Join(dir, "b.json.*.tmp"))
					if err != nil || len(temps) != 1 {
						t.Fatalf("second rename has no unique staged file: %v %v", temps, err)
					}
					if err := os.Remove(temps[0]); err != nil {
						t.Fatal(err)
					}
				}
			}
		},
		fileSync: func(f *os.File) error {
			ioCalls++
			files++
			if useSyncfs {
				t.Fatal("batch syncfs control fell back to per-file fsync")
			}
			if mode == "batch-second-file" && files == 2 {
				return fault
			}
			return f.Sync()
		},
		fsSync: func(fd *os.File) error {
			ioCalls++
			filesystemSyncs++
			if mode == "syncfs-failure" {
				return fault
			}
			return syncRecordFilesystem(fd)
		},
		dirSync: func(string) error { ioCalls++; directorySyncs++; return fault },
	})
	defer durableRecordHooksForTest.Store(nil)
	if err := apply(true); !errors.Is(err, cause) {
		t.Fatalf("fixture did not expose the failed persistence: %v", err)
	}
	if callbacks != 1 {
		t.Fatalf("failure callbacks=%d want1", callbacks)
	}
	if !reflect.DeepEqual(view(), old) {
		t.Fatal("failed write published its records")
	}
	if useSyncfs {
		wantRenames, wantDirs := 0, 0
		if mode == "syncfs-second-rename" {
			wantRenames = 2
		}
		if mode == "syncfs-directory" {
			wantRenames = 2
			wantDirs = 1
		}
		if filesystemSyncs != 1 || renames != wantRenames || directorySyncs != wantDirs || files != 0 {
			t.Fatalf("failure boundary: syncfs=%d renames=%d dir=%d files=%d", filesystemSyncs, renames, directorySyncs, files)
		}
	}
	beforeRefusals := ioCalls
	for _, err := range otherMutations() {
		if !errors.Is(err, ErrLifecycleRecoveryRequired) {
			t.Fatalf("mutation after uncertainty: %v", err)
		}
	}
	if callbacks != 1 {
		t.Fatalf("refused mutation called policy again: %d", callbacks)
	}
	retryErr := apply(false)
	if !errors.Is(retryErr, ErrLifecycleRecoveryRequired) {
		t.Fatalf("old-value retry must require recovery: %v", retryErr)
	}
	if callbacks != 1 || ioCalls != beforeRefusals {
		t.Fatalf("poisoned mutation retried I/O/policy: io=%d/%d callbacks=%d", ioCalls, beforeRefusals, callbacks)
	}
	durableRecordHooksForTest.Store(nil)
	if err := reopen(); err != nil {
		t.Fatal(err)
	}
	if useSyncfs && !reflect.DeepEqual(view(), syncfsFailureReopenedView(old, mode)) {
		t.Fatalf("reopen did not expose complete records at the injected boundary: got=%+v want=%+v", view(), syncfsFailureReopenedView(old, mode))
	}
	if err := apply(false); err != nil {
		t.Fatalf("recovered store cannot restore the old value: %v", err)
	}
	if err := reopen(); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(view(), old) {
		t.Fatal("successful post-recovery write did not match disk")
	}
}
