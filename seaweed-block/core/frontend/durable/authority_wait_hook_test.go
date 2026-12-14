package durable_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// The chunk layer's wait for master authority is visible to the host
// (AuthorityWait true, then false when the layer attaches) and in the
// durable status, with the projection fields that withhold authority.
func TestAuthorityWaitIsReportedAndShowsItsGap(t *testing.T) {
	var mu sync.Mutex
	var seen []bool
	view := newStubView(frontend.Projection{VolumeID: "v1", ReplicaID: "r1"})
	cfg := durable.ProviderConfig{
		Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), NumBlocks: 64,
		BlockSize: 4096, ChunkBlocks: 4,
		AuthorityWait: func(waiting bool) {
			mu.Lock()
			seen = append(seen, waiting)
			mu.Unlock()
		},
	}
	testutil.NewLayoutFixture(t, "v1", 64, 4).Configure(&cfg)
	p, err := durable.NewDurableProvider(cfg, view)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if _, err := p.RecoverVolume(context.Background(), "v1"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 20*time.Second, "the wait reported and shown", func() bool {
		st := p.DurableStatuses()
		mu.Lock()
		defer mu.Unlock()
		return len(seen) == 1 && seen[0] && len(st) == 1 && st[0].Chunk != nil &&
			st[0].Chunk.AwaitingAuthority && st[0].Chunk.AuthorityGap != ""
	})
	view.set(healthyProj(frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 4, EndpointVersion: 2}))
	waitFor(t, 20*time.Second, "the wait's end reported after attach", func() bool {
		st := p.DurableStatuses()
		mu.Lock()
		defer mu.Unlock()
		return len(seen) == 2 && !seen[1] && len(st) == 1 && st[0].Chunk != nil &&
			st[0].Chunk.Attached && !st[0].Chunk.AwaitingAuthority && st[0].Chunk.AuthorityGap == ""
	})
}

// The pause ends at the grant, before the local attach: while the granted
// attach is held (its HEAD read blocked) the host has already been told the
// wait ended, so a stuck attach counts against the stall window.
func TestAuthorityWaitEndsAtTheGrantBeforeTheAttach(t *testing.T) {
	var mu sync.Mutex
	var seen []bool
	g := newGated(storage.NewMemChunkRemote())
	g.holdGetHead = make(chan struct{})
	view := newStubView(frontend.Projection{VolumeID: "v1", ReplicaID: "r1"})
	p := chunkProvider(t, t.TempDir(), g, view, 0, func(cfg *durable.ProviderConfig) {
		cfg.AuthorityWait = func(waiting bool) {
			mu.Lock()
			seen = append(seen, waiting)
			mu.Unlock()
		}
	})
	// Registered after the provider's Close, so it runs first: a failing
	// test never leaves the attach held while Close waits for it.
	t.Cleanup(g.release)
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if _, err := p.RecoverVolume(context.Background(), "v1"); err != nil {
		t.Fatal(err)
	}
	view.set(healthyProj(frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 4, EndpointVersion: 2}))
	waitEntered(t, g, "gethead") // the granted attach is held reading HEAD
	mu.Lock()
	got := append([]bool(nil), seen...)
	mu.Unlock()
	if len(got) != 2 || !got[0] || got[1] {
		t.Fatalf("authority wait reports while the granted attach is held: %v, want [true false]", got)
	}
	g.release()
	waitFor(t, 20*time.Second, "the attach completes", func() bool {
		st := p.DurableStatuses()
		return len(st) == 1 && st[0].Chunk != nil && st[0].Chunk.Attached
	})
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 2 {
		t.Fatalf("authority wait reports after the attach: %v, want exactly one start and one end", seen)
	}
}

// Authority granted, its attach failed, then authority lost before the
// retry: the retry returns to the wait, which pauses the stall window
// again; the next grant ends that pause and the volume attaches.
func TestAuthorityLostAfterAGrantPausesAgain(t *testing.T) {
	var mu sync.Mutex
	var seen []bool
	snapshot := func() []bool {
		mu.Lock()
		defer mu.Unlock()
		return append([]bool(nil), seen...)
	}
	g := newGated(storage.NewMemChunkRemote())
	g.failGetHead = 1 // the first granted attach fails; its retry waits a second
	view := newStubView(frontend.Projection{VolumeID: "v1", ReplicaID: "r1"})
	p := chunkProvider(t, t.TempDir(), g, view, 0, func(cfg *durable.ProviderConfig) {
		cfg.AuthorityWait = func(waiting bool) {
			mu.Lock()
			seen = append(seen, waiting)
			mu.Unlock()
		}
	})
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if _, err := p.RecoverVolume(context.Background(), "v1"); err != nil {
		t.Fatal(err)
	}
	granted := healthyProj(frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 4, EndpointVersion: 2})
	view.set(granted)
	waitFor(t, 20*time.Second, "the grant ends the pause", func() bool {
		got := snapshot()
		return len(got) == 2 && got[0] && !got[1]
	})
	view.set(frontend.Projection{VolumeID: "v1", ReplicaID: "r1"}) // lost before the retry
	waitFor(t, 20*time.Second, "the resumed wait pauses again", func() bool {
		got := snapshot()
		return len(got) >= 3 && got[2]
	})
	view.set(granted)
	waitFor(t, 20*time.Second, "the attach after the second grant", func() bool {
		st := p.DurableStatuses()
		return len(st) == 1 && st[0].Chunk != nil && st[0].Chunk.Attached
	})
	got := snapshot()
	if len(got)%2 != 0 {
		t.Fatalf("pause reports %v: every pause must end", got)
	}
	for i, w := range got {
		if w != (i%2 == 0) {
			t.Fatalf("pause reports %v: starts and ends must alternate", got)
		}
	}
}
