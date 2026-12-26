package durable_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
)

type unknownStatusFiler struct {
	chunkstore.Filer
	fail    atomic.Bool
	applied bool
	fault   error
}

func (f *unknownStatusFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if e.Name != layout.HeadName || !f.fail.Load() {
		return f.Filer.UpdateEntry(ctx, dir, e, expected)
	}
	if f.applied {
		if err := f.Filer.UpdateEntry(ctx, dir, e, expected); err != nil {
			return err
		}
	}
	return f.fault
}
func TestDurableStatusSeparatesUnknownHeadAnswersFromAcknowledgedWrites(t *testing.T) {
	for _, applied := range []bool{false, true} {
		fixture := testutil.NewLayoutFixture(t, "v1", pcBlocks, pcChunkBlocks)
		fault := errors.New("lost HEAD answer")
		filer := &unknownStatusFiler{Filer: fixture.Filer, applied: applied, fault: fault}
		cat, err := chunkstore.NewBCatalog(filer, fixture.Blobs, "/provider-test")
		if err != nil {
			t.Fatal(err)
		}
		fixture.Catalog = cat
		cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: pcBlocks, ChunkBlocks: pcChunkBlocks}
		fixture.Configure(&cfg)
		p, err := durable.NewDurableProvider(cfg, &parkView{stubView: v1View()})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { filer.fail.Store(false); _ = p.Close() })
		openRecovered(t, p)
		before := boundedCutDurableStatuses(t, p)[0]
		st, err := cat.Store(fixture.Ref)
		if err != nil {
			t.Fatal(err)
		}
		h, found, err := st.ReadHead(context.Background())
		if err != nil || !found {
			t.Fatalf("head found=%t error=%v", found, err)
		}
		filer.fail.Store(true)
		_, err = layout.RunBegin(context.Background(), st, layout.HolderID{Epoch: h.Epoch, Holder: h.Holder, ClaimID: h.ClaimID}, "lost-session")
		filer.fail.Store(false)
		if !errors.Is(err, fault) {
			t.Fatal(err)
		}
		after := boundedCutDurableStatuses(t, p)[0]
		if after.HeadWrites[layout.CauseSessionBegin] != before.HeadWrites[layout.CauseSessionBegin] || after.UnknownOutcome[layout.CauseSessionBegin] != before.UnknownOutcome[layout.CauseSessionBegin]+1 {
			t.Fatalf("applied=%t ack=%v unknown=%v", applied, after.HeadWrites, after.UnknownOutcome)
		}
		observed, _, err := st.ReadHead(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		// A volume without a name keeps the public line's writer: the session
		// is open exactly when the lost begin landed.
		if (observed.Activity.Kind == layout.ActSnap) != applied {
			t.Fatal("counter confused persisted outcome")
		}
	}
}
