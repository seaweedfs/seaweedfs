package storage

import (
	"path/filepath"
	"slices"
	"testing"
)

func heldImageStore(t *testing.T) (*WALStore, func() *WALStore) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "v")
	s, err := CreateWALStoreWithOptions(path, 32, 4096, WALStoreOptions{ChunkBlocks: 8})
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest() // a checkpoint is made by Close only
	t.Cleanup(func() { _ = s.Close() })
	return s, func() *WALStore {
		t.Helper()
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if s, err = OpenWALStore(path); err != nil {
			t.Fatal(err)
		}
		_, _ = s.Recover() // an install that did not complete says so here
		s.DisableAutoFlushForRecoveryTest()
		return s
	}
}

// The position of a chunk's last write is at or after it, 0 if there is none,
// and it outlives a restart: a write, a batch, a replicated entry and a base
// block all count.
func TestLastWritesOfEachChunk(t *testing.T) {
	s, reopen := heldImageStore(t)
	want := func(what string, lsns ...uint64) {
		t.Helper()
		if w, ok := s.LastWrites(); !ok || w.ChunkBlocks != 8 || !slices.Equal(w.LSN, lsns) {
			t.Fatalf("%s: %+v, %t; want %v", what, w, ok, lsns)
		}
	}
	want("a new store", 0, 0, 0, 0)
	if _, err := s.Write(9, blk(1)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.WriteBatch(15, [][]byte{blk(2), blk(3), blk(4)}); err != nil { // the last block of chunk 1, two of chunk 2
		t.Fatal(err)
	}
	want("after writes", 0, 2, 4, 0)
	s = reopen()
	want("after a restart", 0, 2, 4, 0)
	if err := s.ApplyEntry(8, blk(5), 5); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	h, err := s.BeginBaseInstall(20, [16]byte{1})
	if err != nil {
		t.Fatal(err)
	}
	if err := h.WriteBase(31, blk(6)); err != nil {
		t.Fatal(err)
	}
	if err := h.MarkBaseComplete(); err != nil {
		t.Fatal(err)
	}
	want("after a base block", 0, 5, 4, 20)
	s = reopen()
	want("after a restart of the rebuilt store", 0, 5, 4, 20)
	_ = s.Close()
	if w, ok := s.LastWrites(); ok {
		t.Fatalf("a closed store answers %+v", w)
	}
}

// An install begins on the image of the last checkpoint. What an unfinished
// install left is no image, in this process or after a restart.
func TestTheImageThatAnInstallBeginsOn(t *testing.T) {
	s, reopen := heldImageStore(t)
	begin := func(what string, base uint64, id byte, lsn uint64, held bool) InstallHandle {
		t.Helper()
		h, err := s.BeginBaseInstall(base, [16]byte{id})
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if got, ok := h.(ImageHolder).HeldImage(); ok != held || ok && got != lsn {
			t.Fatalf("%s: image at %d, %t; want %d, %t", what, got, ok, lsn, held)
		}
		return h
	}
	if err := begin("a new store", 0, 1, 0, true).MarkBaseComplete(); err != nil {
		t.Fatal(err)
	}
	for lsn := uint64(1); lsn <= 3; lsn++ {
		if err := s.ApplyEntry(uint32(lsn), blk(byte(lsn)), lsn); err != nil {
			t.Fatal(err)
		}
	}
	s = reopen() // a checkpoint at 3
	if err := s.ApplyEntry(4, blk(4), 4); err != nil {
		t.Fatal(err)
	}
	begin("an entry after the checkpoint", 9, 2, 3, true)
	begin("over an install that did not complete", 12, 3, 0, false)
	s = reopen()
	if err := begin("after a restart of it", 15, 4, 0, false).MarkBaseComplete(); err != nil {
		t.Fatal(err)
	}
	if err := begin("after an install", 20, 5, 15, true).MarkBaseComplete(); err != nil {
		t.Fatal(err)
	}
}
