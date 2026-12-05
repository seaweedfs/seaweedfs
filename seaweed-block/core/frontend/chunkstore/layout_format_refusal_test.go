package chunkstore

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A format guard is an answered refusal before the conditional write, not
// a lost publication answer that may later land. Exercise the real adapter
// through the layer, rather than only checking the layout kernel's error.
func TestLevelZeroCutRefusalDoesNotBecomeAnUnresolvedPublication(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	lh := newLayoutHost(t)
	s, layer, remote := lh.attach("format-refusal", true, true)
	defer s.Close()
	remote.SetHeadFormat(true, 0)
	writeSync(t, s, map[uint32][]byte{0: block(0x71)})
	remote.SetSnapshot("during-upgrade", layout.SnapshotMeta{CreatedNs: 1}, 0)
	for attempt := 0; attempt < 2; attempt++ {
		_, err := layer.Cut(ctx)
		if !errors.Is(err, layout.ErrFormatLevelBelowHeadVersion) || errors.Is(err, storage.ErrChunkCASOutcomeUnknown) {
			t.Fatalf("refused cut %d: %v; pending=%t; want the typed format refusal, never unknown", attempt, err, layer.Stats().PendingUnresolved)
		}
		if layer.Stats().PendingUnresolved {
			t.Fatal("a refused HEAD write was retained for settle-by-read-back")
		}
		if h := lh.head(); h.Version != 0 || h.Current != nil || len(h.Snapshots) != 0 {
			t.Fatalf("refused cut changed HEAD: %+v", h)
		}
	}
	remote.SetHeadFormat(true, 1)
	if _, err := layer.Cut(ctx); err != nil {
		t.Fatalf("cut after the format level permits it: %v", err)
	}
	if h := lh.head(); h.Version != 1 || h.Current == nil || h.Snapshots["during-upgrade"].Root != *h.Current {
		t.Fatalf("retry did not publish the retained snapshot: %+v", h)
	}
	lh.readBack("format-reader", map[uint32][]byte{0: block(0x71)})
}
