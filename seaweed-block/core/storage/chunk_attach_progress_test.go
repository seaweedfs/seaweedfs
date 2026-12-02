package storage

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"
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
		// The HEAD copy, the absent marking and the presence save (its key
		// preparation, then each serialized line): every entry, as it completes.
		// On the v1.1 format the presence save feeds the store's upgrade,
		// then the record's pages (one entry per chunk of the volume) are
		// written by the upgrade and judged at the open.
		// The ref table holds the volume's chunks only: this HEAD names more
		// than the store's, which the absent marking and the presence save
		// then count per volume chunk.
		want := uint64(4 * n)
		if chunkFormatLevelTestFloor >= 1 {
			vol := uint64(s.NumBlocks())
			want = n + 3*min(n, vol) + 2*vol
		}
		if c.total != want {
			t.Fatalf("reported %d entries, want %d (the HEAD copy, the absent marking, then the presence save's keys and lines, or the record's pages written and judged)", c.total, want)
		}
		if c.calls > 4*n/256+10 {
			t.Fatalf("%d reports for %d entries: not batched", c.calls, 4*n)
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
		// The HEAD copy and n "absent" presence lines (an unchanged presence
		// is not saved again); on the v1.1 format, the HEAD copy and the
		// record's pages judged at the open.
		want := uint64(2 * n)
		if chunkFormatLevelTestFloor >= 1 {
			want = n + uint64(s.NumBlocks())
		}
		if c.total != want {
			t.Fatalf("reported %d entries, want %d", c.total, want)
		}
		if c.calls > 2*n/256+10 {
			t.Fatalf("%d reports: not batched", c.calls)
		}
	})
}

// A host that created its store at this start also scans every chunk for
// ones it knows to be zero; that scan reports each entry it inspects, also
// when none is a candidate (a dense HEAD names them all).
func TestAttachReportsTheCreatedThisStartScan(t *testing.T) {
	const n = 1024
	attach := func(t *testing.T, named int, created bool) uint64 {
		s, err := CreateWALStoreWithOptions(filepath.Join(t.TempDir(), "volume"), n, 4096, WALStoreOptions{ChunkBlocks: 1})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		s.DisableAutoFlushForRecoveryTest()
		if _, err := s.Recover(); err != nil {
			t.Fatal(err)
		}
		remote := newFakeChunkRemote()
		remote.head = chunkHead{Gen: 1, Epoch: 1, Holder: "old", Chunks: map[uint64]chunkRef{}}
		for i := 0; i < named; i++ {
			remote.head.Chunks[uint64(i)] = chunkRef{Key: fmt.Sprintf("c%d", i)}
		}
		var c attachCounter
		layer, err := attachChunkLayer(s, remote, chunkLayerConfig{ChunkBlocks: 1, Epoch: 2, Holder: "me", FreshFromHead: true, CreatedThisStart: created, AttachProgress: c.report})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = layer.Close() })
		return c.total
	}
	for _, named := range []int{0, n} { // sparse (all candidates), dense (none)
		if d := attach(t, named, true) - attach(t, named, false); d != n {
			t.Fatalf("HEAD naming %d of %d chunks: the created-this-start scan reported %d entries, want %d (every inspected entry)", named, n, d, n)
		}
	}
}

// The batcher reports the first completion, every 256 entries, and about
// once a second while entries keep completing slowly: a slow loop of fewer
// than 256 entries is never silent for the whole window, and nothing is
// reported for work not completed.
func TestAttachProgressFlushesSlowWorkAboutEverySecond(t *testing.T) {
	now := time.Unix(1000, 0)
	var reports []uint64
	a := attachProgress{report: func(n uint64) { reports = append(reports, n) }, now: func() time.Time { return now }}
	a.add(1) // the first completion
	for i := 0; i < 10; i++ {
		now = now.Add(300 * time.Millisecond)
		a.add(1)
	}
	// 3 s of slow entries: the first, then about one report a second.
	if len(reports) < 3 || len(reports) > 5 {
		t.Fatalf("reports %v over 3 s of slow entries: want the first and about one a second", reports)
	}
	sum := uint64(0)
	for _, r := range reports {
		sum += r
	}
	a.flush()
	if sum > 11 || sum+a.pending > 11 {
		t.Fatalf("reported %d of 11 completed entries", sum)
	}
	b := attachProgress{report: func(uint64) { t.Fatal("reported with no completed work") }, now: func() time.Time { return now }}
	b.flush()
}
