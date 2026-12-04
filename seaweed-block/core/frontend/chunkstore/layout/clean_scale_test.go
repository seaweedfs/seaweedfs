package layout

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCleanerReachableOncePerShardAndRechecksHead(t *testing.T) {
	ctx := context.Background()
	o, h, _, _ := removeFixture(t)
	reads := map[string]int{}
	r, err := NewReader(removeBase, "v1", func(ctx context.Context, p string) ([]byte, bool, error) { reads[p]++; return o.fetch(ctx, p) })
	if err != nil {
		t.Fatal(err)
	}
	cleaner := NewCleaner(&memHead{h: h}, r, o, me, "c1")
	for _, idx := range []uint64{5, 7} {
		n := NameChunk(idx, []byte(map[uint64]string{5: "e", 7: "f"}[idx]))
		if _, err := cleaner.Page(ctx, PoolDir, 0, []string{n.String()}); err != nil {
			t.Fatal(err)
		}
	}
	for _, rn := range HeadRoots(*h) {
		if n := reads[volRoot+"/"+rn.Path()]; n != 1 {
			t.Fatalf("root read %d times across pages", n)
		}
	}
	h.Epoch++
	if _, err := cleaner.Page(ctx, PoolDir, 0, nil); err == nil {
		t.Fatal("cached reachability bypassed the new HEAD identity")
	}
}

func TestCleanerPlansTagsInBoundedParallelBeforeHead(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	o, h, r, _, _ := metadataFixture(t)
	var entered atomic.Int32
	var once sync.Once
	release := make(chan struct{})
	s := &scriptedObjects{memObjects: o, script: func(ctx context.Context, _ string) error {
		if entered.Add(1) == 2 {
			once.Do(func() { close(release) })
		}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	st := &memHead{h: h}
	st.afterRead = func() {
		if s.active.Load() != 0 {
			t.Error("HEAD read before all tag reads returned")
		}
	}
	names := make([]string, 100)
	for i := range names {
		names[i] = NameChunk(uint64(i), []byte("absent")).String()
	}
	if _, err := NewCleaner(st, r, s, me, "c1").Page(ctx, PoolDir, 0, names); err != nil {
		t.Fatal(err)
	}
	if p := s.peak.Load(); p < 2 || p > 32 {
		t.Fatalf("parallel tag reads=%d; want 2..32", p)
	}
}

func TestCleanerKeepsInitialRootsThroughOperatorDelete(t *testing.T) {
	ctx := context.Background()
	o, h, _, _ := removeFixture(t)
	r, err := NewReader(removeBase, "v1", o.fetch)
	if err != nil {
		t.Fatal(err)
	}
	cleaner := NewCleaner(&memHead{h: h}, r, o, me, "c1")
	// Metadata has already been visited using the initial snapshot set.
	if _, err := cleaner.Page(ctx, RootDir, 0, nil); err != nil {
		t.Fatal(err)
	}
	h.Snapshots = nil
	old := NameChunk(2, []byte("c"))
	out, err := cleaner.Page(ctx, PoolDir, 0, []string{old.String()})
	if err != nil || len(out.Names) != 0 || !o.has(old.Path()) {
		t.Fatalf("operator delete let chunks disappear beneath an earlier retained root: %+v %v", out, err)
	}
}
