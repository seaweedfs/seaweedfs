package storage_test

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

type memBlobs struct {
	mu sync.Mutex
	b  map[string][]byte
}

func (m *memBlobs) Put(_ context.Context, data []byte) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	fid := fmt.Sprintf("1,%x", len(m.b)+1)
	m.b[fid] = append([]byte(nil), data...)
	return fid, nil
}

func (m *memBlobs) Get(_ context.Context, fid string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.b[fid]
	if !ok {
		return nil, chunkstore.ErrBlobNotFound
	}
	return append([]byte(nil), b...), nil
}

type endedLease struct{}

func (endedLease) OldLeaseEnded(context.Context, uint64) error { return nil }

// A one-chunk cut on a volume of three shards, through the real layout
// remote, reads HEAD's root and the one segment the change touches and
// writes one segment (SegCut rows 137-142: an untouched segment is never
// read): on the v1.1 format, where the cut commits by change. On v1.0 the
// full commit reads every segment (the control).
func TestV11OneChunkCutReadsOnlyItsShard(t *testing.T) {
	for _, tc := range []struct {
		name     string
		v11      bool
		segReads int64
	}{{"v1.1", true, 1}, {"v1.0", false, 3}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			chunks := uint32(3 * layout.ShardSize)
			cat, err := chunkstore.NewBCatalog(chunkstore.NewMemFiler(), &memBlobs{b: map[string][]byte{}}, "/cuts")
			if err != nil {
				t.Fatal(err)
			}
			id, err := layout.NewVolumeID()
			if err != nil {
				t.Fatal(err)
			}
			v := chunkstore.VolumeRef{Name: "v1", ID: id}
			geo := layout.Geometry{SizeBytes: uint64(chunks) * 4096, BlockSize: 4096, ChunkBytes: 4096}
			if _, err := cat.CreateVolume(ctx, v, geo); err != nil {
				t.Fatal(err)
			}
			st, err := cat.Store(v)
			if err != nil {
				t.Fatal(err)
			}
			me := layout.HolderID{Epoch: 1, Holder: "host-a", ClaimID: "k-a"}
			if _, err := layout.Start(ctx, st, endedLease{}, layout.HolderID{Epoch: 1, Holder: "host-a"},
				layout.LocalRoot{Geometry: geo, ClaimID: "k-a", Fresh: true, CanStartFrom: func(layout.Head) error { return nil }}); err != nil {
				t.Fatal(err)
			}
			remote, err := chunkstore.NewLayoutRemote(cat, v, me)
			if err != nil {
				t.Fatal(err)
			}
			write, cut := storage.CutWorkForTest(t, remote, chunks, 1, "host-a", tc.v11)
			for sh := uint32(0); sh < 3; sh++ { // every shard holds a chunk
				write(sh*layout.ShardSize+7, byte(0x10+sh))
			}
			cut()
			write(layout.ShardSize+9, 0x99) // one chunk, in shard 1
			segReads, segWrites, rootReads := cut()
			if segReads != tc.segReads || segWrites != 1 || rootReads != 1 {
				t.Fatalf("a one-chunk cut read %d segments and %d roots, wrote %d segments; want %d, 1, 1",
					segReads, rootReads, segWrites, tc.segReads)
			}
		})
	}
}
