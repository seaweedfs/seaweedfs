package chunkstore

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// detachVol writes Detached over a live, held, idle HEAD, as its holder's
// final cut does.
func detachVol(t *testing.T, c *BCatalog, v VolumeRef) {
	t.Helper()
	st, err := c.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	detachStore(t, st)
}

func detachStore(t *testing.T, st layout.HeadStore) {
	t.Helper()
	ctx := context.Background()
	h, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if h.State != layout.StateLive || h.Holder == "" {
		return
	}
	n := h
	n.State = layout.StateDetached
	if err := st.UpdateHead(ctx, h.Gen, n, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
}
