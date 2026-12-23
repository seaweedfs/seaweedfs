package main

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// cliDetach writes Detached over the live, idle HEAD of a cliVolume, as its
// holder's final cut does: a volume is deleted only from Detached (Block
// 1.2: no delete over a live record).
func cliDetach(t *testing.T, store *memChunkStore, v chunkstore.VolumeRef) {
	t.Helper()
	cat, err := chunkstore.NewBCatalog(store, store, defaultChunkPathCLI)
	if err != nil {
		t.Fatal(err)
	}
	detachIn(t, cat, v)
}

// detachIn is cliDetach through an existing catalog.
func detachIn(t *testing.T, cat *chunkstore.BCatalog, v chunkstore.VolumeRef) {
	t.Helper()
	ctx := context.Background()
	s, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	h, _, err := s.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	n := h
	n.State = layout.StateDetached
	if err := s.UpdateHead(ctx, h.Gen, n, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
}
