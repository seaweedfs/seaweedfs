package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/retain"
)

func TestDependentSnapshotSurvivesOperatorExpiryAndRetentionPrune(t *testing.T) {
	for _, route := range []string{"operator", "expiry", "prune"} {
		t.Run(route, func(t *testing.T) {
			ctx := context.Background()
			c, v, _, _ := cleanFixture(t)
			now := time.Unix(10000, 0)
			meta := layout.SnapshotMeta{CreatedNs: 1, Class: layout.ClassSemantic}
			if route == "expiry" {
				meta.ExpiresNs = now.Add(-time.Second).UnixNano()
			}
			snapshotWithMeta(t, c, v, "dependent", meta, "dep", 2)
			snapshotWithMeta(t, c, v, "newer", layout.SnapshotMeta{CreatedNs: 2, Class: layout.ClassSemantic}, "new", 3)
			target := newRef(t, "target")
			if _, err := c.Restore(ctx, v, "dependent", target); err != nil {
				t.Fatal(err)
			}
			if err := c.SetRetention(ctx, v, retain.Policy{KeepNewest: 1}); err != nil {
				t.Fatal(err)
			}
			if route == "operator" {
				if _, err := c.DeleteSnapshot(ctx, v, "dependent"); !errors.Is(err, layout.ErrHasDependents) {
					t.Fatalf("operator: %v", err)
				}
			} else {
				dry, err := c.Retain(ctx, v, now, true)
				if err != nil {
					t.Fatal(err)
				}
				planned := false
				for _, n := range dry.Deleted {
					planned = planned || n == "dependent"
				}
				if !planned {
					t.Fatal("dependent was not a planned retention victim")
				}
				res, err := c.Retain(ctx, v, now, false)
				if err != nil {
					t.Fatal(err)
				}
				if names(res.Refused) != "dependent" {
					t.Fatalf("retention did not report refusal: %+v", res)
				}
			}
			h, found, err := c.ReadHead(ctx, v)
			if err != nil || !found || len(h.Snapshots["dependent"].Dependents) != 1 {
				t.Fatalf("snapshot lost: %+v %v", h, err)
			}
			if _, _, err := cleanVia(ctx, c, v, cleanHolder); err != nil {
				t.Fatal(err)
			}
			s, r, err := c.open(target)
			if err != nil {
				t.Fatal(err)
			}
			th, _, err := s.ReadHead(ctx)
			if err != nil {
				t.Fatal(err)
			}
			img, err := r.Open(ctx, *th.Current)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := img.Chunk(ctx, 1); err != nil || !bytes.Equal(got.Data, bytes.Repeat([]byte{7}, 4096)) {
				t.Fatalf("restore after clean: %v %v", got, err)
			}
		})
	}
}
