package durable_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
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
