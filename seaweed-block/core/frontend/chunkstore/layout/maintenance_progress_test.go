package layout

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// Reachability completes six distinct metadata reads before any removal step.
// Each request is shorter than its bound; their finite walk exceeds W=1min.
func TestMaintenanceReachabilityProgressesAcrossTheWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &memStore{obj: map[string][]byte{}}
		refs := map[uint64]string{}
		for i := uint64(0); i < 5; i++ {
			refs[i*ShardSize] = "live"
		}
		rn := putImage(t, m, "v", refs, nil)
		r, err := NewReader(vbase, VolumeDir("v", vid("v", 0)), func(ctx context.Context, p string) ([]byte, bool, error) {
			select {
			case <-ctx.Done():
				return nil, false, ctx.Err()
			case <-time.After(15 * time.Second):
			}
			return m.fetch(ctx, p)
		})
		if err != nil {
			t.Fatal(err)
		}
		var positions []MaintenancePosition
		start := time.Now()
		last := start
		ctx := maintenanceReads(WithMaintenanceProgress(context.Background(), func(p MaintenancePosition) {
			if time.Since(last) != 15*time.Second {
				t.Errorf("completed read interval %v", time.Since(last))
			}
			last = time.Now()
			positions = append(positions, p)
		}), 2)
		if err := r.EachRef(ctx, rn, AllShards, func(uint64, Ref) bool { return true }); err != nil {
			t.Fatal(err)
		}
		if len(positions) != 6 || time.Since(start) != 90*time.Second {
			t.Fatalf("reachability progress: reads=%d elapsed=%v", len(positions), time.Since(start))
		}
		for i, p := range positions {
			if p[3] != 2 || p[4] != uint64(i+1) {
				t.Fatalf("non-advancing read position: %v", positions)
			}
		}
		before := len(positions)
		if _, err := r.Open(ctx, RootName{Hash: Sum([]byte("missing"))}); !errors.Is(err, ErrMissing) {
			t.Fatal(err)
		}
		if len(positions) != before {
			t.Fatal("failed read earned progress")
		}
	})
}
