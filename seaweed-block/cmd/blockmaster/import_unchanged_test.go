package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/host/master"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
)

// Re-importing the same declarative spec must preserve the durable records,
// including the registration observation time. This checks replacement, not
// just equal JSON: an identical rewrite still pays the durability barriers.
func TestUnchangedSpecRestartKeepsAll999ImportRecords(t *testing.T) {
	const count = 999
	authorityDir, lifecycleDir := t.TempDir(), t.TempDir()
	open := func() *master.Host {
		t.Helper()
		h, err := master.New(master.Config{Listen: "127.0.0.1:0", AuthorityStoreDir: authorityDir, LifecycleStoreDir: lifecycleDir})
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	closeHost := func(h *master.Host) {
		t.Helper()
		h.Start()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := h.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}
	nodes := make([]lifecycle.NodeRegistration, count)
	intents := make([]lifecycle.PlacementIntent, count)
	for i := range nodes {
		id := fmt.Sprintf("n%04d", i)
		nodes[i] = lifecycle.NodeRegistration{ServerID: id, Addr: "127.0.0.1:19001"}
		intents[i] = lifecycle.PlacementIntent{VolumeID: fmt.Sprintf("v%04d", i), DesiredRF: 1, Slots: []lifecycle.PlacementSlotIntent{{ServerID: id, ReplicaID: "r1", Source: lifecycle.PlacementSourceExistingReplica}}}
	}
	importSpec := func(h *master.Host) {
		t.Helper()
		if err := importLifecycleNodeInventory(h, nodes); err != nil {
			t.Fatal(err)
		}
		if err := importLifecyclePlacementIntents(h, intents); err != nil {
			t.Fatal(err)
		}
	}
	h := open()
	importSpec(h)
	closeHost(h)
	before := make(map[string]os.FileInfo, 2*count)
	for _, kind := range []string{"nodes", "placements"} {
		entries, err := os.ReadDir(filepath.Join(lifecycleDir, kind))
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != count {
			t.Fatalf("%s records=%d, want %d", kind, len(entries), count)
		}
		for _, entry := range entries {
			path := filepath.Join(lifecycleDir, kind, entry.Name())
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			before[path] = info
		}
	}
	h = open()
	importSpec(h)
	closeHost(h)
	rewritten := map[string]int{}
	for path, info := range before {
		after, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if !os.SameFile(info, after) || !info.ModTime().Equal(after.ModTime()) {
			rewritten[filepath.Base(filepath.Dir(path))]++
		}
	}
	if rewritten["nodes"] != 0 || rewritten["placements"] != 0 {
		t.Fatalf("unchanged restart replaced records: nodes=%d placements=%d; want zero", rewritten["nodes"], rewritten["placements"])
	}
}
