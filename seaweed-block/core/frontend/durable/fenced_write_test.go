package durable_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A write that the store refuses because another replica became the primary
// ends as stale. When a part of it is in the log already, the error says that
// too: nobody may run the command again as if nothing had happened.
func TestAWriteStoppedByTheFenceIsStale(t *testing.T) {
	const blockSize = 4096
	id := frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1}
	for _, tc := range []struct {
		name  string
		after bool // the fence comes after the first block
		again bool // and this replica is the primary again before the second
		wrote int
	}{
		{"before its first block", false, false, 0},
		{"after its first block", true, false, blockSize - 512},
		{"after its first block, and over", true, true, blockSize - 512},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := storage.CreateWALStore(filepath.Join(t.TempDir(), "v1.wal"), 16, blockSize)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			b := durable.NewStorageBackend(s, newStubView(healthyProj(id)), id)
			b.SetOperational(true, "test")
			if tc.after {
				if err := b.SetWriteObserver(writeObserverFunc{observe: func(context.Context, uint32, uint64, []byte) error {
					s.FenceLocalWrites()
					if tc.again {
						s.AdmitLocalWrites()
					}
					return nil
				}}); err != nil {
					t.Fatal(err)
				}
			} else {
				s.FenceLocalWrites()
			}
			// It covers the end of one block and the start of the next.
			n, err := b.Write(t.Context(), 512, make([]byte, blockSize))
			if n != tc.wrote || !errors.Is(err, frontend.ErrStalePrimary) || errors.Is(err, frontend.ErrEffectUncertain) != tc.after {
				t.Fatalf("wrote %d bytes: %v; want %d, stale, and an uncertain effect %v", n, err, tc.wrote, tc.after)
			}
			if got := frontend.ClassifyBackendError(t.Context(), err); got != frontend.BackendErrorStale {
				t.Fatalf("the frontends take it as class %d; want %d", got, frontend.BackendErrorStale)
			}
		})
	}
}
