package storage

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/chunkkernel"
)

// a chunk HEAD names that was never fetched
// stays absent when a marked store's record header is lost; a read fetches
// it, never serves the local extent.
func TestV11AbsentChunkSurvivesALostHeader(t *testing.T) {
	s, path, l, f := v11LazyVolume(t)
	const idx = 3
	if k := shadowKind(l, idx); k != chunkkernel.Absent {
		t.Fatalf("setup: chunk %d is %s, want A", idx, k)
	}
	if err := os.Remove(filepath.Join(chunkRecordDir(path), chunkRecordHeaderName)); err != nil {
		t.Fatal(err)
	}
	gets := f.stats().gets
	l2 := v11Reopen(t, s, path, f)
	if k := shadowKind(l2, idx); k != chunkkernel.Absent {
		t.Errorf("after the lost header chunk %d reopened %s, want A", idx, k)
	}
	b, err := l2.s.Read(uint32(idx * ctChunkBlocks))
	if err != nil {
		t.Fatal(err)
	}
	if want := makeBlock(ctBlockSize, byte(0x40+idx*ctChunkBlocks)); !bytes.Equal(b, want) {
		t.Fatalf("chunk %d read back %x..., want HEAD's %x...", idx, b[:4], want[:4])
	}
	if f.stats().gets == gets {
		t.Fatal("the read did not fetch the absent chunk")
	}
}

// a guest write to an absent chunk that is
// still only in the log when a v1.0 volume is upgraded is local in the
// store's bits after the upgrade (else a later restart takes the chunk as
// absent and loses the write).
func TestV11LogOnlyWriteSurvivesTheUpgrade(t *testing.T) {
	v10Only(t)
	s, path := v11Store(t)
	src := make([]byte, int(s.NumBlocks())*ctBlockSize)
	for lba := 0; lba < int(s.NumBlocks()); lba++ {
		copy(src[lba*ctBlockSize:], makeBlock(ctBlockSize, byte(0x40+lba)))
	}
	f := newFakeChunkRemote()
	f.seedHead(t, src, 10, 1)
	if err := s.SeedChunkFrontier(10); err != nil {
		t.Fatal(err)
	}
	cfg := ctConfig(2)
	cfg.Bitmap, cfg.FreshFromHead = nil, true
	l := mustAttach(t, s, f, cfg).(*chunkLayerImpl)
	_ = l
	const idx = 3
	lba := uint32(idx*ctChunkBlocks + 1)
	if _, err := s.Write(lba, makeBlock(ctBlockSize, 0xEE)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	withV11Format(t)
	l2 := v11Reopen(t, s, path, f)
	cov, _, err := l2.s.Coverage(idx)
	if err != nil {
		t.Fatal(err)
	}
	if cov == CoverageNone {
		t.Errorf("chunk %d's log-only guest write is not local in the store's bits after the upgrade", idx)
	}
	// The user-visible effect: apply and trim the log, restart, read back.
	if err := l2.s.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	l3 := v11Reopen(t, l2.s, path, f)
	b, err := l3.s.Read(lba)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(b, makeBlock(ctBlockSize, 0xEE)) {
		t.Fatalf("after the upgrade, a checkpoint and a restart, block %d reads %x..., want the guest's ee...", lba, b[:4])
	}
}

// v1.0 format throughout (the control for the test above): a guest write to an absent chunk that is
// still only in the log when a v1.0 volume is upgraded is local in the
// store's bits after the upgrade (else a later restart takes the chunk as
// absent and loses the write).
func TestV11LogOnlyWriteOnV10FormatControl(t *testing.T) {
	v10Only(t)
	s, path := v11Store(t)
	src := make([]byte, int(s.NumBlocks())*ctBlockSize)
	for lba := 0; lba < int(s.NumBlocks()); lba++ {
		copy(src[lba*ctBlockSize:], makeBlock(ctBlockSize, byte(0x40+lba)))
	}
	f := newFakeChunkRemote()
	f.seedHead(t, src, 10, 1)
	if err := s.SeedChunkFrontier(10); err != nil {
		t.Fatal(err)
	}
	cfg := ctConfig(2)
	cfg.Bitmap, cfg.FreshFromHead = nil, true
	l := mustAttach(t, s, f, cfg).(*chunkLayerImpl)
	_ = l
	const idx = 3
	lba := uint32(idx*ctChunkBlocks + 1)
	if _, err := s.Write(lba, makeBlock(ctBlockSize, 0xEE)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	l2 := v11Reopen(t, s, path, f)
	// The user-visible effect: apply and trim the log, restart, read back.
	if err := l2.s.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	l3 := v11Reopen(t, l2.s, path, f)
	b, err := l3.s.Read(lba)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(b, makeBlock(ctBlockSize, 0xEE)) {
		t.Fatalf("after the upgrade, a checkpoint and a restart, block %d reads %x..., want the guest's ee...", lba, b[:4])
	}
}
