package storage

import (
	"fmt"
	"path/filepath"
	"testing"
)

// attachCounter records AttachProgress reports.
type attachCounter struct {
	calls int
	total uint64
}

func (c *attachCounter) report(n uint64) {
	c.calls++
	c.total += n
}

// The attach's volume-sized local work reports its completed entries:
// the HEAD copy, then the per-entry marking of a fresh host's absent
// chunks in batches of 256, all of it by the end of the attempt; an
// existing host reports its presence entries as it loads them. Never
// one report per entry.
func TestAttachReportsItsVolumeSizedLocalWork(t *testing.T) {
	const n = 262144
	head := chunkHead{Gen: 1, Epoch: 1, Holder: "old", Chunks: make(map[uint64]chunkRef, n)}
	for i := uint64(0); i < n; i++ {
		head.Chunks[i] = chunkRef{Key: fmt.Sprintf("c%d", i)}
	}
	open := func(t *testing.T) *WALStore {
		s, err := CreateWALStoreWithOptions(filepath.Join(t.TempDir(), "volume"), 1024, 4096, WALStoreOptions{ChunkBlocks: 1})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		s.DisableAutoFlushForRecoveryTest()
		if _, err := s.Recover(); err != nil {
			t.Fatal(err)
		}
		return s
	}
	t.Run("fresh host", func(t *testing.T) {
		s := open(t)
		remote := newFakeChunkRemote()
		remote.head = head
		var c attachCounter
		layer, err := attachChunkLayer(s, remote, chunkLayerConfig{ChunkBlocks: 1, Epoch: 2, Holder: "me", FreshFromHead: true, AttachProgress: c.report})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = layer.Close() })
		if c.total != 2*n {
			t.Fatalf("reported %d entries, want %d (the HEAD copy and the absent marking)", c.total, 2*n)
		}
		if c.calls > n/256+2 {
			t.Fatalf("%d reports for %d entries: not batched", c.calls, 2*n)
		}
	})
	t.Run("existing presence", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "volume")
		s0, err := CreateWALStoreWithOptions(path, 1024, 4096, WALStoreOptions{ChunkBlocks: 1})
		if err != nil {
			t.Fatal(err)
		}
		s0.DisableAutoFlushForRecoveryTest()
		if _, err := s0.Recover(); err != nil {
			t.Fatal(err)
		}
		remote := newFakeChunkRemote()
		remote.head = head
		first, err := attachChunkLayer(s0, remote, chunkLayerConfig{ChunkBlocks: 1, Epoch: 2, Holder: "me", FreshFromHead: true})
		if err != nil {
			t.Fatal(err)
		}
		_ = first.Close()
		_ = s0.Close()
		s, err := OpenWALStore(path) // a restart: the presence file holds n absent entries
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		if _, err := s.Recover(); err != nil {
			t.Fatal(err)
		}
		var c attachCounter
		layer, err := attachChunkLayer(s, remote, chunkLayerConfig{ChunkBlocks: 1, Epoch: 2, Holder: "me", AttachProgress: c.report})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = layer.Close() })
		if c.total != 2*n { // the HEAD copy and n "absent" presence lines
			t.Fatalf("reported %d entries, want %d", c.total, 2*n)
		}
		if c.calls > n/256+2 {
			t.Fatalf("%d reports: not batched", c.calls)
		}
	})
}
