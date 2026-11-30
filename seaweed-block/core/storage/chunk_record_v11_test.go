package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/chunkkernel"
)

// withV11Format turns the draft v1.1 store format on for one test (release
// builds keep it off; this package's tests run serially).
func withV11Format(t *testing.T) {
	t.Helper()
	prev := chunkV11Format
	chunkV11Format = true
	t.Cleanup(func() { chunkV11Format = prev })
}

// v10Only runs a test on the v1.0 store format (.chunkpresence), whatever
// format the run selected: what it asserts is v1.0's.
func v10Only(t *testing.T) {
	t.Helper()
	prev := chunkV11Format
	chunkV11Format = false
	t.Cleanup(func() { chunkV11Format = prev })
}

// v11Store is a mapped store, recovered, with extent draining held: what a
// provider has before it attaches a chunk layer.
func v11Store(t *testing.T) (*WALStore, string) {
	t.Helper()
	s, path := newMappedCheckpointStoreV3(t)
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	return s, path
}

func v11Attach(t *testing.T, s *WALStore, f *fakeChunkRemote) *chunkLayerImpl {
	t.Helper()
	cfg := ctConfig(1)
	cfg.Bitmap = nil
	return mustAttach(t, s, f, cfg).(*chunkLayerImpl)
}

// The first attach on the v1.1 format upgrades the store once: the store is
// marked at the layer's epoch, the record is complete (its header written),
// .chunkpresence is gone, and the record's pages are written (page I/O on).
// A store without the format build keeps the v1.0 path: no marker, no record.
func TestV11AttachUpgradesTheStoreOnce(t *testing.T) {
	t.Run("v1.0 build", func(t *testing.T) {
		v10Only(t)
		s, path := v11Store(t)
		l := v11Attach(t, s, newFakeChunkRemote())
		if marked, _ := s.ChunkStateMarker(); marked || l.shadow.v11 {
			t.Fatalf("a build without the v1.1 format: marked %v, v11 %v", marked, l.shadow.v11)
		}
		if _, err := os.Stat(chunkRecordDir(path)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("a build without the v1.1 format wrote a record: %v", err)
		}
	})
	t.Run("v1.1 build", func(t *testing.T) {
		withV11Format(t)
		s, path := v11Store(t)
		writeSynced(t, s, 5, 5)
		l := v11Attach(t, s, newFakeChunkRemote())
		marked, epoch := s.ChunkStateMarker()
		if !marked || epoch != 1 || !l.shadow.v11 {
			t.Fatalf("upgrade: marked %v epoch %d v11 %v", marked, epoch, l.shadow.v11)
		}
		h, err := readChunkRecordHeader(chunkRecordDir(path))
		if err != nil || h.Epoch != 1 || h.Chunks != l.numChunks {
			t.Fatalf("record header: %+v %v", h, err)
		}
		if _, err := os.Stat(l.presencePath()); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf(".chunkpresence after the upgrade: %v", err)
		}
		if k := shadowKind(l, 5/ctChunkBlocks); k != chunkkernel.Unknown {
			t.Fatalf("the written chunk: %s, want U", k)
		}
		pages, bad, err := readChunkRecordPages(chunkRecordDir(path), l.numChunks)
		if err != nil || len(bad) != 0 || len(pages) != int(chunkRecordSegments(l.numChunks)) {
			t.Fatalf("pages: %d, bad %v, %v", len(pages), bad, err)
		}
	})
}

// A marked store opens from its record. A write after the record's last
// page write, lost with a crash before any page write, is not lost to the
// record: the chunk's store position is above its page's, so it reopens
// Changed (U) and the next cut publishes it. Mutant (no Changed at open):
// the chunk reopens HP and the cut misses it.
func TestV11ReopenJudgesAWriteAfterThePageAsChanged(t *testing.T) {
	withV11Format(t)
	s, path := v11Store(t)
	f := newFakeChunkRemote()
	l := v11Attach(t, s, f)
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	if err := l.shadow.rec.Flush(); err != nil {
		t.Fatal(err)
	}
	const idx = 2
	if k := shadowKind(l, idx); k != chunkkernel.HashPublished {
		t.Fatalf("setup: chunk %d is %s after the cut and flush, want HP", idx, k)
	}
	writeSynced(t, s, idx*ctChunkBlocks, idx*ctChunkBlocks) // no page write follows
	crashStore(t, s)
	r := reopenRecovered(t, path)
	r.HoldExtentDrainUntilChunkLayer()
	l2 := v11Attach(t, r, f)
	if !l2.shadow.v11 {
		t.Fatal("the reopened layer did not open from its record")
	}
	if k := shadowKind(l2, idx); k != chunkkernel.Unknown {
		t.Fatalf("written after the last page: reopened %s, want U", k)
	}
	if k := shadowKind(l2, idx+1); k != chunkkernel.HashPublished {
		t.Fatalf("an unwritten chunk reopened %s, want HP", k)
	}
	res, err := l2.Cut(ctTimeout(t))
	if err != nil {
		t.Fatal(err)
	}
	if got := blockOf(f.imageOf(t, res.Head), idx*ctChunkBlocks); !bytesEqual(got, blk(byte(idx*ctChunkBlocks))) {
		t.Fatal("the cut after the reopen lost the write")
	}
}

func bytesEqual(a, b []byte) bool { return string(a) == string(b) }

var _ = filepath.Join
