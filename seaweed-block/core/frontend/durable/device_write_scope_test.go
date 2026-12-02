package durable

import (
	"context"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

func TestDeviceLegacyBudgetDoesNotInstallARetryableWALHold(t *testing.T) {
	s, err := storage.CreateWALStoreWithOptions(filepath.Join(t.TempDir(), "store"), 256, 4096, storage.WALStoreOptions{ChunkBlocks: 16})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	b := NewStorageBackend(s, holdCommandView{}, frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1})
	synctest.Test(t, func(t *testing.T) {
		owner, cancelOwner := storage.WithWALWriteHold(context.Background(), s, time.Now(), time.Minute, false)
		defer cancelOwner()
		defer storage.FinishWALWriteHold(owner, nil)
		if err := storage.BeginWALWriteHold(owner); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := frontend.WithLegacyWriteBudget(context.Background(), time.Now())
		defer cancel()
		ctx, cancelBackend := b.WriteCommandContext(ctx, time.Time{})
		defer cancelBackend()
		defer storage.FinishWALWriteHold(ctx, nil)
		if err := storage.BeginWALWriteHold(ctx); err != nil {
			t.Fatalf("legacy device command installed a retryable hold behind the owner: %v", err)
		}
	})
}
