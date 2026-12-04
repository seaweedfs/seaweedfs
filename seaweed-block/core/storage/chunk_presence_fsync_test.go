package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// presenceLayer attaches a chunk layer whose presence has changed since it
// was last saved (one chunk read-filled), so the next save writes it.
func presenceLayer(t *testing.T) (*WALStore, *chunkLayerImpl) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "v.wal")
	s, err := CreateWALStoreWithOptions(path, ctNumBlocks, ctBlockSize, WALStoreOptions{ChunkBlocks: ctChunkBlocks})
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	f := newFakeChunkRemote()
	seed, err := attachChunkLayer(s, f, ctConfig(1))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(0, makeBlock(ctBlockSize, 0x42)); err != nil {
		t.Fatal(err)
	}
	if _, err := seed.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	if err := seed.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = OpenWALStoreWithOptions(path, WALStoreOptions{ChunkBlocks: ctChunkBlocks})
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	cfg := ctConfig(2)
	cfg.FreshFromHead = true
	l, err := attachChunkLayer(s, f, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close(); _ = s.Close() })
	if _, err := s.Read(0); err != nil { // read-fill: the presence changes
		t.Fatal(err)
	}
	impl := l.(*chunkLayerImpl)
	if impl.presenceVer == impl.savedPresVer {
		t.Fatal("setup: the read fill did not change the presence")
	}
	return s, impl
}

// A presence save after an earlier fsync of the store failed is refused: the
// fault is sticky, so the save never reports its filled bytes as on disk.
func TestAPresenceSaveIsRefusedAfterAFailedFsync(t *testing.T) {
	v10Only(t) // the v1.0 presence file
	s, l := presenceLayer(t)
	_ = s.noteFsyncFailure(errors.New("an earlier fsync of the store failed"))
	saved := l.savedPresVer
	if err := l.persistPresence(); !errors.Is(err, ErrFsyncFailed) {
		t.Fatalf("presence save after a failed fsync: %v; want ErrFsyncFailed", err)
	}
	if l.savedPresVer != saved {
		t.Fatal("the presence was recorded as saved after a failed fsync")
	}
}

// A presence save whose own fsync fails latches the store's fault: later
// syncs are refused, as after any other failed fsync of the store's file.
func TestAPresenceSavesFailedFsyncStaysFailed(t *testing.T) {
	v10Only(t) // the v1.0 presence file
	s, l := presenceLayer(t)
	gone, err := os.Open(s.fd.Name())
	if err != nil {
		t.Fatal(err)
	}
	_ = gone.Close()
	real := s.fd
	s.fd = gone // its Sync fails: the file is closed
	err = l.persistPresence()
	s.fd = real
	if err == nil {
		t.Fatal("setup: the presence save's fsync did not fail")
	}
	if s.stickyIOFault() == nil {
		t.Fatal("a failed presence fsync left no fault latched")
	}
	if _, err := s.Sync(); !errors.Is(err, ErrFsyncFailed) {
		t.Fatalf("a store sync after the failed presence fsync: %v; want ErrFsyncFailed", err)
	}
}
