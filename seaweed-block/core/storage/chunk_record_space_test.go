package storage

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"runtime"
	"testing"
)

// spacePerChunk attaches a lazy fresh-from-HEAD layer over a 1 TiB-shaped
// volume (262,144 chunks, every one named by HEAD and absent locally: none
// is read), writes one block and runs one cut. It returns the heap growth
// per chunk from before the store was created to after the cut, with the
// layer still attached. It measures that attached, lazy shape, not a volume
// whose chunks are all present locally.
func spacePerChunk(t *testing.T, shadow bool) float64 {
	t.Helper()
	const n, bs = 262144, 512
	f := newFakeChunkRemote()
	head := chunkHead{Epoch: 1, Holder: "seed", RemoteLSN: 10, Chunks: make(map[uint64]chunkRef, n)}
	for i := 0; i < n; i++ {
		data := make([]byte, bs)
		binary.LittleEndian.PutUint64(data, uint64(i)+1)
		key := fmt.Sprintf("seed/%d", i)
		f.objs[key] = data
		f.everStored[key] = true
		head.Chunks[uint64(i)] = chunkRef{Key: key, SHA256: sha256.Sum256(data), Encoding: "full"}
	}
	f.mu.Lock()
	f.installLocked(head)
	f.mu.Unlock()
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	s, err := CreateWALStoreWithOptions(filepath.Join(t.TempDir(), "vol.bin"), n, bs, WALStoreOptions{ChunkBlocks: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeBounded(t, s) })
	if err := s.SeedChunkFrontier(10); err != nil {
		t.Fatal(err)
	}
	cfg := chunkLayerConfig{ChunkBlocks: 1, Epoch: 2, Holder: "host-a", Bitmap: newFakeBitmap(), ReadMissTimeout: ctLocalBound, FreshFromHead: true}
	l := mustAttach(t, s, f, cfg).(*chunkLayerImpl)
	if !shadow {
		l.shadow = nil
	}
	if _, err := s.Write(0, make([]byte, bs)); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(l)
	return float64(int64(after.HeapAlloc)-int64(before.HeapAlloc)) / n
}

// SPACE at the 1 TiB shape (262,144 chunks): the heap the attached layer
// holds per chunk after a cut, with the chunk record's shadow, stays within
// the stated bytes; the shadow's own share is its 48 bytes per chunk (a
// 16-byte state and a 32-byte hash) and no more.
func TestSpaceChunkRecordShadowAtOneTiB(t *testing.T) {
	if testing.Short() {
		t.Skip("262,144 chunks")
	}
	with := spacePerChunk(t, true)
	without := spacePerChunk(t, false)
	t.Logf("heap per chunk after a cut: %.0f B with the shadow, %.0f B without (shadow %.0f B)", with, without, with-without)
	// Stated bytes for this step (measured 481 and 48 on this branch,
	// with about 8% headroom); later V4-B steps state lower totals.
	const statedTotal, statedShadow = 520.0, 56.0
	if with > statedTotal || with-without > statedShadow {
		t.Fatalf("heap per chunk %.0f B (stated %.0f), shadow share %.0f B (stated %.0f)", with, statedTotal, with-without, statedShadow)
	}
}
