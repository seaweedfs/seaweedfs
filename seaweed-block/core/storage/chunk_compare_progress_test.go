package storage

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
)

// After a holder restart, every chunk a restore target filled by reading is
// a candidate of its first cut again: the clean-fill records live only in
// memory, and the filled chunks' map entries stay UNKNOWN.
func TestFilledChunksAreFirstCutCandidatesAfterARestart(t *testing.T) {
	src := make([]byte, ctNumBlocks*ctBlockSize)
	for lba := 0; lba < ctNumBlocks; lba++ {
		copy(src[lba*ctBlockSize:], makeBlock(ctBlockSize, byte(0x40+lba)))
	}
	f := newFakeChunkRemote()
	f.seedHead(t, src, 10, 1)
	path := filepath.Join(t.TempDir(), "vol.bin")
	s, err := CreateWALStoreWithOptions(path, ctNumBlocks, ctBlockSize, WALStoreOptions{ChunkBlocks: ctChunkBlocks})
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	if err := s.SeedChunkFrontier(10); err != nil {
		t.Fatal(err)
	}
	cfg := ctConfig(2)
	cfg.FreshFromHead = true
	l, err := attachChunkLayer(s, f, cfg)
	if err != nil {
		t.Fatal(err)
	}
	for lba := uint32(0); lba < ctNumBlocks; lba++ { // read-fill every chunk
		if _, err := s.Read(lba); err != nil {
			t.Fatal(err)
		}
	}
	// The flusher saves the presence (the fills are no longer absent) in
	// production; this store runs without it, so save it as it would.
	if err := l.(*chunkLayerImpl).persistPresence(); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	closeBounded(t, s)

	s2, err := OpenWALStore(path) // the holder restarts
	if err != nil {
		t.Fatal(err)
	}
	s2.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { closeBounded(t, s2) })
	if _, err := s2.Recover(); err != nil {
		t.Fatal(err)
	}
	l2 := mustAttach(t, s2, f, ctConfig(2)).(*chunkLayerImpl)
	l2.stMu.Lock()
	absent := len(l2.absent)
	l2.stMu.Unlock()
	unknown := 0
	s2.mu.RLock()
	for entryIndex := 0; entryIndex < s2.v3.mapEntries.len(); entryIndex++ {
		e := s2.v3.mapEntries.at(entryIndex)
		if e.Unknown {
			unknown++
		}
	}
	s2.mu.RUnlock()
	t.Logf("after the restart: %d chunks absent, %d map entries UNKNOWN", absent, unknown)
	r, err := l2.Cut(ctTimeout(t))
	if err != nil {
		t.Fatal(err)
	}
	if n := ctNumBlocks / ctChunkBlocks; r.Stats.CandidateChunks != n {
		t.Fatalf("the first cut after a restart compared %d of %d read-filled chunks", r.Stats.CandidateChunks, n)
	}
}

// A first cut over 262,144 candidates that runs out of time mid-compare
// keeps every chunk it compared equal; the next request compares only the
// rest, none of those again, and completes.
func TestACutOffCompareKeepsItsWorkAndTheRerunComparesOnlyTheRest(t *testing.T) {
	if testing.Short() {
		t.Skip("262,144 chunks")
	}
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
	s, err := CreateWALStoreWithOptions(filepath.Join(t.TempDir(), "vol.bin"), n, bs, WALStoreOptions{ChunkBlocks: 1})
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { closeBounded(t, s) })
	if err := s.SeedChunkFrontier(10); err != nil {
		t.Fatal(err)
	}
	cfg := chunkLayerConfig{ChunkBlocks: 1, Epoch: 2, Holder: "host-a", Bitmap: newFakeBitmap(), ReadMissTimeout: ctLocalBound, FreshFromHead: true}
	l := mustAttach(t, s, f, cfg).(*chunkLayerImpl)
	for lba := uint32(0); lba < n; lba++ {
		if _, err := s.Read(lba); err != nil {
			t.Fatal(err)
		}
	}
	forgetMarksAsARestart(t, l) // what a restart leaves: no clean-fill records

	// The first request runs out of time a third of the way through.
	ctx, cancel := context.WithCancel(ctTimeout(t))
	var compared atomic.Int64
	l.testAfterCompareHook = func(uint64) {
		if compared.Add(1) == n/3 {
			cancel()
		}
	}
	if _, err := l.Cut(ctx); err == nil {
		t.Fatal("setup: the cut-off cut published")
	}
	l.stMu.Lock()
	kept := make(map[uint64]bool, len(l.filledClean))
	for idx := range l.filledClean {
		kept[idx] = true
	}
	l.stMu.Unlock()
	if len(kept) < n/3 {
		t.Fatalf("the cut-off cut kept %d of the %d chunks it compared", len(kept), n/3)
	}

	var mu sync.Mutex
	again := 0
	l.testAfterCompareHook = func(idx uint64) {
		if kept[idx] {
			mu.Lock()
			again++
			mu.Unlock()
		}
	}
	r, err := l.Cut(ctTimeout(t))
	if err != nil {
		t.Fatal(err)
	}
	if again != 0 || r.Stats.CandidateChunks != n-len(kept) {
		t.Fatalf("the rerun compared %d chunks (%d already compared equal), want %d and 0", r.Stats.CandidateChunks, again, n-len(kept))
	}
}
