package chunkstore

import (
	"context"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"sync"
	"testing"
)

func TestCleaningReportsProcessedObjects(t *testing.T) {
	c, v, st, orphans := cleanFixture(t)
	var mu sync.Mutex
	stages := map[uint64]bool{}
	ctx := layout.WithMaintenanceProgress(context.Background(), func(p layout.MaintenancePosition) {
		mu.Lock()
		defer mu.Unlock()
		if p[0] != layout.MaintenanceSweep || p[2] == 0 || p[4] == 0 {
			t.Errorf("unscoped progress: %v", p)
		}
		stages[p[3]] = true
	})
	if _, _, err := cleanVia(ctx, c, v, cleanHolder); err != nil {
		t.Fatal(err)
	}
	for _, n := range orphans {
		if present(t, st, n) {
			t.Fatal("orphan retained")
		}
	}
	for _, stage := range []uint64{1, 2, 3} {
		if !stages[stage] {
			t.Fatalf("missing completed stage %d: %v", stage, stages)
		}
	}
}
