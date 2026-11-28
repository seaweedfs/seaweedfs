package chunkstore

import (
	"context"
	"errors"
	"path"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

type cleaningListHook struct {
	Filer
	before func(string, string) error
}

func (f *cleaningListHook) ListEntries(ctx context.Context, dir, prefix, after string, limit uint32) ([]*filerpb.Entry, error) {
	if f.before != nil {
		if err := f.before(dir, after); err != nil {
			return nil, err
		}
	}
	return f.Filer.ListEntries(ctx, dir, prefix, after, limit)
}

func orphanMetadata(t *testing.T, s *LayoutStore, chunk layout.ChunkName) layout.RootName {
	t.Helper()
	root, segs, err := layout.Build(map[uint64]layout.Ref{chunk.Index: {Owner: "v1", OwnerID: s.id, Chunk: chunk}})
	if err != nil {
		t.Fatal(err)
	}
	rn, err := layout.PrepareRoot(context.Background(), s, root, segs, "abandoned")
	if err != nil {
		t.Fatal(err)
	}
	return rn
}

func TestCleaningMetadataCounts(t *testing.T) {
	ctx := context.Background()
	c, v, s, orphans := cleanFixture(t)
	dead := orphanMetadata(t, s, orphans[0])
	res, _, err := cleanVia(ctx, c, v, cleanHolder)
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := s.Stat(ctx, dead.Path()); err != nil || found {
		t.Fatalf("unnamed root retained: found=%t err=%v", found, err)
	}
	if res.Roots != 1 || res.Segments != 1 {
		t.Fatalf("metadata removal counts: %+v", res)
	}
	if err := headNamesMissing(ctx, c, v); err != nil {
		t.Fatal(err)
	}
}

func TestCleaningInterruptsAfterMetadataBeforeChunks(t *testing.T) {
	ctx := context.Background()
	c, v, s, orphans := cleanFixture(t)
	dead := orphanMetadata(t, s, orphans[0])
	f := &cleaningListHook{Filer: c.f}
	c.f = f
	stop := true
	f.before = func(dir, after string) error {
		if stop && dir == path.Join(s.root, layout.PoolDir) {
			return context.DeadlineExceeded
		}
		return nil
	}
	if _, _, err := cleanVia(ctx, c, v, cleanHolder); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("interrupt: %v", err)
	}
	if _, found, err := s.Stat(ctx, dead.Path()); err != nil || found {
		t.Fatalf("root was not removed before chunk phase: %t %v", found, err)
	}
	for _, n := range orphans {
		if !present(t, s, n) {
			t.Fatal("chunk removed before metadata phase finished")
		}
	}
	stop = false
	if _, _, err := cleanVia(ctx, c, v, cleanHolder); err != nil {
		t.Fatal(err)
	}
	if err := headNamesMissing(ctx, c, v); err != nil {
		t.Fatal(err)
	}
	objects, err := c.listObjects(ctx, v)
	if err != nil || len(objects) != 3 {
		t.Fatalf("after resumed clean: objects=%v err=%v; want one live root, segment and chunk", objects, err)
	}

}

func TestCleaningCursorResumesAfterTimeoutAndWraps(t *testing.T) {
	ctx := context.Background()
	c, v, s, orphans := cleanFixture(t)
	prev := cleanPage
	cleanPage = 1
	t.Cleanup(func() { cleanPage = prev })
	f := &cleaningListHook{Filer: c.f}
	c.f = f
	fail := true
	f.before = func(dir, after string) error {
		if fail && dir == path.Join(s.root, layout.PoolDir, "1") {
			return context.DeadlineExceeded
		}
		return nil
	}
	if _, _, err := cleanVia(ctx, c, v, cleanHolder); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timeout: %v", err)
	}
	if present(t, s, orphans[0]) || !present(t, s, orphans[1]) {
		t.Fatal("timeout did not split the two shards")
	}
	fail = false
	lateRoot := orphanMetadata(t, s, orphans[1])
	f.before = func(dir, after string) error {
		if dir == path.Join(s.root, layout.PoolDir, "0") {
			return errors.New("cursor restarted before timed-out shard")
		}
		return nil
	}
	if _, _, err := cleanVia(ctx, c, v, cleanHolder); err != nil {
		t.Fatal(err)
	}
	if present(t, s, orphans[1]) {
		t.Fatal("resumed pass did not reach later shard")
	}
	if _, found, err := s.Stat(ctx, lateRoot.Path()); err != nil || found {
		t.Fatalf("resumed chunk pass did not first remove newly abandoned metadata: %t %v", found, err)
	}
	f.before = nil
	raw := []byte("new orphan")
	n := layout.NameChunk(3, raw)
	if err := layout.EnsureObject(ctx, s, n.Path(), raw, "new"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := cleanVia(ctx, c, v, cleanHolder); err != nil {
		t.Fatal(err)
	}
	if present(t, s, n) {
		t.Fatal("completed pass did not wrap around")
	}
}
