package storage

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"testing"
)

// freshShape attaches a lazy fresh-from-HEAD layer over n one-block chunks
// (512-byte blocks), every chunk named by HEAD and absent locally, as the
// SPACE test builds the 1 TiB shape (n = 262,144).
func freshShape(t *testing.T, n int) (*WALStore, *chunkLayerImpl) {
	t.Helper()
	const bs = 512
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
	s, err := CreateWALStoreWithOptions(filepath.Join(t.TempDir(), "vol.bin"), uint32(n), bs, WALStoreOptions{ChunkBlocks: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeBounded(t, s) })
	if err := s.SeedChunkFrontier(10); err != nil {
		t.Fatal(err)
	}
	cfg := chunkLayerConfig{ChunkBlocks: 1, Epoch: 2, Holder: "host-a", Bitmap: newFakeBitmap(), ReadMissTimeout: ctLocalBound, FreshFromHead: true}
	return s, mustAttach(t, s, f, cfg).(*chunkLayerImpl)
}

// visitBound is the candidate step's allowance for a cut with changed chunks
// at n chunks: the changed chunks plus one summary word per 4,096 chunks,
// and a small constant.
func visitBound(changed, n int) int64 { return int64(changed + n/4096 + 16) }

// An idle cut's candidate step does work flat in S: at the 1 TiB shape it
// visits no more chunk indices than at 4,096 chunks (counted, not timed).
func TestIdleCutCandidateWorkIsFlatInS(t *testing.T) {
	for _, n := range []int{4096, 262144} {
		t.Run(fmt.Sprintf("chunks-%d", n), func(t *testing.T) {
			s, l := freshShape(t, n)
			if _, err := s.Write(0, make([]byte, 512)); err != nil {
				t.Fatal(err)
			}
			if _, err := l.Cut(ctTimeout(t)); err != nil {
				t.Fatal(err)
			}
			r, err := l.Cut(ctTimeout(t))
			if err != nil {
				t.Fatal(err)
			}
			if got, max := r.Stats.CandidateVisits, visitBound(0, n); got > max {
				t.Fatalf("an idle cut over %d chunks visited %d chunk indices in its candidate step, want <= %d", n, got, max)
			}
		})
	}
}

// A cut with one changed chunk at the 1 TiB shape scans no chunk map: its
// candidate step visits the changed chunk and the summary words only.
func TestOneChangedChunkCutVisitsNoFullScan(t *testing.T) {
	const n = 262144
	s, l := freshShape(t, n)
	if _, err := s.Write(0, make([]byte, 512)); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(7*1, []byte(fmt.Sprintf("%-512s", "changed"))); err != nil {
		t.Fatal(err)
	}
	r, err := l.Cut(ctTimeout(t))
	if err != nil {
		t.Fatal(err)
	}
	if got, max := r.Stats.CandidateVisits, visitBound(1, n); got > max {
		t.Fatalf("a one-chunk cut over %d chunks visited %d chunk indices, want <= %d", n, got, max)
	}
}

// The cut syncs the store before its barrier, outside the guest pause, so
// the pause's own sync has only what came after; the pre-sync's time is
// reported apart from the pause.
func TestCutSyncsBeforeItsBarrier(t *testing.T) {
	s, _ := newChunkTestStore(t)
	f := newFakeChunkRemote()
	l := mustAttach(t, s, f, ctConfig(1)).(*chunkLayerImpl)
	w := newWriteLog()
	for lba := uint32(0); lba < ctNumBlocks; lba++ {
		w.write(t, s, lba, byte(lba+1))
	}
	before := s.syncs.Load()
	var atLock uint64
	l.testBeforeBarrierLockHook = func() { atLock = s.syncs.Load() }
	r, err := l.Cut(ctTimeout(t))
	if err != nil {
		t.Fatal(err)
	}
	if after := s.syncs.Load(); after <= atLock {
		t.Fatalf("the counter missed the pause's own sync (%d then %d): the measure is wrong", atLock, after)
	}
	if atLock <= before {
		t.Fatalf("no store sync between the cut's start and its barrier (sync count %d then %d): the pause syncs the whole fill", before, atLock)
	}
	if r.Stats.PreSyncNs <= 0 {
		t.Fatalf("the pre-sync is not reported apart from the pause (PreSyncNs %d)", r.Stats.PreSyncNs)
	}
}

// A cut whose commit outcome is unknown (and did not land) loses no chunk:
// its captured chunks, and a write made after it, are all published by the
// next cut, and no other chunk changes.
func TestUnknownCommitOutcomeLosesNoChunk(t *testing.T) {
	s, _ := newChunkTestStore(t)
	f := newFakeChunkRemote()
	l := mustAttach(t, s, f, ctConfig(1)).(*chunkLayerImpl)
	w := newWriteLog()
	for lba := uint32(0); lba < ctNumBlocks; lba++ {
		w.write(t, s, lba, byte(lba+1))
	}
	base, err := l.Cut(ctTimeout(t))
	if err != nil {
		t.Fatal(err)
	}
	w.write(t, s, 0*ctChunkBlocks, 0xa0) // chunk 0
	w.write(t, s, 2*ctChunkBlocks, 0xa2) // chunk 2
	f.mu.Lock()
	f.casModes = []fakeCASMode{casUnknownNotApplied}
	f.mu.Unlock()
	_, _ = l.Cut(ctTimeout(t))           // the outcome is unknown; it did not land
	w.write(t, s, 5*ctChunkBlocks, 0xa5) // chunk 5, after the cut
	var last chunkCutResult
	for i := 0; i < 3; i++ { // the next cuts settle the unknown outcome and publish
		if last, err = l.Cut(ctTimeout(t)); err == nil && !last.Noop {
			break
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	head, _ := f.GetHead(ctTimeout(t))
	for idx := uint64(0); idx < ctNumBlocks/ctChunkBlocks; idx++ {
		changed := head.Chunks[idx].SHA256 != base.Head.Chunks[idx].SHA256
		want := idx == 0 || idx == 2 || idx == 5
		if changed != want {
			t.Fatalf("chunk %d changed=%v after the unknown outcome and the next cut, want %v", idx, changed, want)
		}
	}
}

// The candidate set's OR keeps the summary, so a set ORed back is listed in
// full; each lists exactly the set bits.
func TestCandidateSetOrBackKeepsTheSummary(t *testing.T) {
	const n = 64 * 64 * 3
	taken, live := newCandidateSet(n), newCandidateSet(n)
	want := []uint64{1, 64*64 + 5, n - 1}
	for _, c := range want {
		taken.set(c)
	}
	live.set(7)
	live.or(taken)
	var got []uint64
	live.each(func(c uint64) { got = append(got, c) })
	exp := []uint64{1, 7, 64*64 + 5, n - 1}
	if fmt.Sprint(got) != fmt.Sprint(exp) || live.Len() != len(exp) {
		t.Fatalf("after OR-back the set lists %v (len %d), want %v", got, live.Len(), exp)
	}
	live.clear()
	got = nil
	live.each(func(c uint64) { got = append(got, c) })
	if len(got) != 0 || live.Len() != 0 {
		t.Fatalf("a cleared set lists %v", got)
	}
}
