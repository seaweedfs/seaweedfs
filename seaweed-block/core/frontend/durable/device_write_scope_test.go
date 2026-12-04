package durable

import (
	"context"
	"errors"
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
		ctx, cancel := frontend.WithLegacyWriteBudget(context.Background(), time.Now())
		defer cancel()
		ctx, cancelBackend := b.WriteCommandContext(ctx, time.Time{})
		defer cancelBackend()
		defer storage.FinishWALWriteHold(ctx, nil)
		time.Sleep(5 * time.Second)
		_, err := s.WriteContext(ctx, 0, make([]byte, 4096))
		if !errors.Is(err, storage.ErrWALPressureTimeout) || errors.Is(err, storage.ErrWALHoldCap) {
			t.Fatalf("legacy device budget became retryable hold: %v", err)
		}
	})
}
