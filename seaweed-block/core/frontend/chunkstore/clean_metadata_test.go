package chunkstore

import (
	"context"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"testing"
)

func TestCleaningRemovesUnreferencedRootsAndSegments(t *testing.T) {
	ctx := context.Background()
	lh := newLayoutHost(t)
	s, layer, remote := lh.attach("metadata", true, true)
	defer s.Close()
	writeSync(t, s, map[uint32][]byte{0: block(1)})
	remote.SetSnapshot("old", layout.SnapshotMeta{CreatedNs: 1, Class: layout.ClassSemantic}, 0)
	if _, err := layer.Capture(ctx); err != nil {
		t.Fatal(err)
	}
	old := *lh.head().Current
	writeSync(t, s, map[uint32][]byte{0: block(2)})
	remote.SetSnapshot("keep", layout.SnapshotMeta{CreatedNs: 2, Class: layout.ClassSemantic}, 0)
	if _, err := layer.Capture(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := lh.cat.DeleteSnapshot(ctx, lh.v, "old"); err != nil {
		t.Fatal(err)
	}
	if err := remote.Clean(ctx, func(ctx context.Context, me layout.HolderID, session string) error {
		_, err := lh.cat.RemoveUnreachableAll(ctx, lh.v, me, session)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	st, _ := lh.cat.Store(lh.v)
	if _, found, err := st.Stat(ctx, old.Path()); err != nil || found {
		t.Fatalf("unnamed root retained: found=%t err=%v", found, err)
	}
	if _, found, err := st.Stat(ctx, lh.head().Current.Path()); err != nil || !found {
		t.Fatalf("current root lost: found=%t err=%v", found, err)
	}
}
