package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/host/master"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
)

// Manual run 2: a placement-only restore target was never created, then
// removed from the spec. A new start must not retain that unused intent.
func TestClusterSpecImportRemovesUnusedPlacementMissingFromSpec(t *testing.T) {
	h, err := master.New(master.Config{Listen: "127.0.0.1:0", AuthorityStoreDir: t.TempDir(), LifecycleStoreDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		h.Start()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = h.Close(ctx)
	}()
	intent := func(id string) lifecycle.PlacementIntent {
		return lifecycle.PlacementIntent{VolumeID: id, DesiredRF: 1, Slots: []lifecycle.PlacementSlotIntent{{ServerID: "s1", ReplicaID: "r1", Source: lifecycle.PlacementSourceExistingReplica}}}
	}
	if err := importLifecyclePlacementIntents(h, []lifecycle.PlacementIntent{intent("unused"), intent("kept")}); err != nil {
		t.Fatal(err)
	}
	// The next import is the complete desired spec; neither volume has been
	// created, assigned, bound, or queued because this host has not started.
	if err := importLifecyclePlacementIntents(h, []lifecycle.PlacementIntent{intent("kept")}); err != nil {
		t.Fatal(err)
	}
	if err := h.PruneUnusedSpecPlacements(context.Background(), []string{"kept"}); err != nil {
		t.Fatal(err)
	}
	if _, ok := h.Lifecycle().Placements.GetPlacement("unused"); ok {
		t.Fatal("spec-removed unused restore target still has its placement")
	}
	if _, ok := h.Lifecycle().Placements.GetPlacement("kept"); !ok {
		t.Fatal("current spec placement was removed")
	}
}

func TestClusterSpecCleanupKeepsRecordsBindingsAuthorityAndSeed(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	disk, err := authority.NewFileAuthorityStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := disk.Put(authority.DurableRecord{VolumeID: "line", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1, WriteSeq: 1, DataAddr: "127.0.0.1:19001", CtrlAddr: "127.0.0.1:19002"}); err != nil {
		t.Fatal(err)
	}
	_ = disk.Close()
	h, err := master.New(master.Config{Listen: "127.0.0.1:0", AuthorityStoreDir: dir, LifecycleStoreDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		h.Start()
		closeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		_ = h.Close(closeCtx)
	}()
	var intents []lifecycle.PlacementIntent
	for _, id := range []string{"line", "record", "bound", "reserved", "spec", "seed", "unused"} {
		intents = append(intents, lifecycle.PlacementIntent{VolumeID: id, DesiredRF: 1, Slots: []lifecycle.PlacementSlotIntent{{ServerID: "s1", ReplicaID: "r1", Source: lifecycle.PlacementSourceExistingReplica}}})
	}
	if err := importLifecyclePlacementIntents(h, intents); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Lifecycle().Volumes.CreateVolume(lifecycle.VolumeSpec{VolumeID: "record", SizeBytes: 1 << 20, ReplicationFactor: 1}); err != nil {
		t.Fatal(err)
	}
	if err := h.Lifecycle().WorkspaceBindings.Register(lifecycle.WorkspaceBinding{VolumeID: "bound", ServerID: "s1", DataAddr: "127.0.0.1:19011", CtrlAddr: "127.0.0.1:19012"}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Lifecycle().Deletions.Admit("reserved", "delete"); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Lifecycle().Deletions.Commit("reserved", "delete"); err != nil {
		t.Fatal(err)
	}
	if err := h.PruneUnusedSpecPlacements(ctx, []string{"spec", "seed"}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"line", "record", "bound", "reserved", "spec", "seed"} {
		if _, ok := h.Lifecycle().Placements.GetPlacement(id); !ok {
			t.Errorf("removed %s which still holds work or remains desired", id)
		}
	}
	if _, ok := h.Lifecycle().Placements.GetPlacement("unused"); ok {
		t.Fatal("unused placement remains")
	}
	if !h.Lifecycle().Deletions.CommittedSnapshot("reserved") {
		t.Fatal("committed tombstone lost")
	}
}

// The subprocess executes run(): it loads both actual files, imports, prunes,
// and reaches ready before we reopen the persisted placement store.
func TestClusterSpecStartupPrunesParsedSpecAndSeedUnion(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Linux daemon signals and lifecycle directory fsync")
	}
	for _, mode := range []string{"spec-and-seed", "empty-spec", "no-spec"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			dir := filepath.Join(root, "lifecycle", "placements")
			store, err := lifecycle.OpenPlacementIntentStore(dir)
			if err != nil {
				t.Fatal(err)
			}
			intent := func(id string) lifecycle.PlacementIntent {
				return lifecycle.PlacementIntent{VolumeID: id, DesiredRF: 1, Slots: []lifecycle.PlacementSlotIntent{{ServerID: "s1", ReplicaID: "r1", Source: lifecycle.PlacementSourceExistingReplica}}}
			}
			if _, err := store.ApplyPlan(lifecycle.PlacementPlan{VolumeID: "unused", DesiredRF: 1, Candidates: []lifecycle.PlacementCandidate{{VolumeID: "unused", ServerID: "s1", ReplicaID: "r1", Source: lifecycle.PlacementSourceExistingReplica}}}); err != nil {
				t.Fatal(err)
			}
			spec := filepath.Join(root, "spec.yaml")
			text := "nodes:\n  - server_id: s1\n    data_addr: 127.0.0.1:9201\n    ctrl_addr: 127.0.0.1:9202\nvolumes: []\n"
			if mode == "spec-and-seed" {
				text = strings.Replace(text, "volumes: []", "volumes:\n  - id: spec\n    replication_factor: 1\n    placements:\n      - server_id: s1\n        replica_id: r1", 1)
			}
			if err := os.WriteFile(spec, []byte(text), 0600); err != nil {
				t.Fatal(err)
			}
			extra := []string{"--lifecycle-product-loop-interval", "0"}
			if mode == "spec-and-seed" {
				seed := filepath.Join(root, "seed.json")
				raw, err := json.Marshal([]lifecycle.PlacementIntent{intent("seed")})
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(seed, raw, 0600); err != nil {
					t.Fatal(err)
				}
				extra = append(extra, "--lifecycle-placement-seed", seed)
			}
			if mode == "no-spec" {
				topo := filepath.Join(root, "topology.yaml")
				if err := os.WriteFile(topo, []byte("volumes:\n  - volume_id: other\n    slots:\n      - replica_id: r1\n        server_id: s1\n"), 0600); err != nil {
					t.Fatal(err)
				}
				extra = append(extra, "--cluster-spec", "", "--topology", topo)
			}
			daemon := startClusterImportCLI(t, root, spec, extra...)
			daemon.stop()
			reloaded, err := lifecycle.OpenPlacementIntentStore(dir)
			if err != nil {
				t.Fatal(err)
			}
			_, kept := reloaded.GetPlacement("unused")
			if kept != (mode == "no-spec") {
				t.Fatalf("unused placement kept=%t mode=%s", kept, mode)
			}
			if mode == "spec-and-seed" {
				for _, id := range []string{"spec", "seed"} {
					if _, ok := reloaded.GetPlacement(id); !ok {
						t.Fatalf("parsed %s was pruned", id)
					}
				}
			}
		})
	}
}
