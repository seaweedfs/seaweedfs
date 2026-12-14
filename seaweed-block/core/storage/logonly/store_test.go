package logonly

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

func block(b byte) []byte {
	d := make([]byte, 4096)
	for i := range d {
		d[i] = b
	}
	return d
}

func mustApply(t *testing.T, s *Store, from, to uint64) {
	t.Helper()
	for l := from; l <= to; l++ {
		if err := s.ApplyEntry(uint32(l%64), block(byte(l)), l); err != nil {
			t.Fatalf("apply %d: %v", l, err)
		}
	}
}

// A store opened at P takes P+1 first, refuses a gap and a repeat, and
// reports R/S/H around its anchor.
func TestOpensAtTheAnchorAndTakesOnlyTheNextEntry(t *testing.T) {
	s, err := Open(t.TempDir(), Options{Anchor: 100})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.NextLSN() != 101 {
		t.Fatalf("next %d, want 101", s.NextLSN())
	}
	if err := s.ApplyEntry(1, block(1), 102); !errors.Is(err, storage.ErrInstallLSNGap) {
		t.Fatalf("gap: %v", err)
	}
	mustApply(t, s, 101, 105)
	if err := s.ApplyEntry(1, block(1), 103); !errors.Is(err, storage.ErrWALLSNOrder) {
		t.Fatalf("repeat: %v", err)
	}
	if R, S, H := s.Boundaries(); R != 100 || S != 101 || H != 105 {
		t.Fatalf("before sync R=%d S=%d H=%d", R, S, H)
	}
	if end, err := s.Sync(); err != nil || end != 105 {
		t.Fatalf("sync %d %v", end, err)
	}
	if R, _, _ := s.Boundaries(); R != 105 {
		t.Fatalf("after sync R=%d", R)
	}
	if _, err := s.Read(1); !errors.Is(err, ErrNoData) {
		t.Fatalf("read: %v", err)
	}
}

// Synced entries survive a reopen; a torn tail of the open segment is cut
// at its last whole record.
func TestReopenKeepsSyncedEntriesAndCutsATornTail(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, Options{Anchor: 0})
	if err != nil {
		t.Fatal(err)
	}
	mustApply(t, s, 1, 10)
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	s.Close()
	seg := segPath(dir, 1)
	f, err := os.OpenFile(seg, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{0x21, 0x47, 0x4f}); err != nil { // half a header
		t.Fatal(err)
	}
	f.Close()
	s, err = Open(dir, Options{Anchor: 999}) // an existing store keeps its anchor
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if R, S, H := s.Boundaries(); R != 10 || S != 1 || H != 10 {
		t.Fatalf("after reopen R=%d S=%d H=%d", R, S, H)
	}
	mustApply(t, s, 11, 12)
	var got []uint64
	if err := s.ScanLBAs(9, func(e storage.RecoveryEntry) error { got = append(got, e.LSN); return nil }); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(got) != "[9 10 11 12]" {
		t.Fatalf("scan %v", got)
	}
}

// Trim refuses a P below the current one and one past the durable end, and
// deletes only closed segments whose entries are all at or below P.
func TestTrimThroughRefusesBackwardAndUnheldAndDeletesWholeSegments(t *testing.T) {
	dir := t.TempDir()
	rec := int64(recHeader + 4096 + recTrailer)
	s, err := Open(dir, Options{Anchor: 0, SegmentBytes: 4 * rec}) // 4 entries per segment
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	mustApply(t, s, 1, 10) // segments 1-4, 5-8, 9-10 (open)
	// Rotating a segment fsyncs it, so 1-8 are durable before any Sync;
	// 9 and 10 are not.
	if R, _, _ := s.Boundaries(); R != 8 {
		t.Fatalf("durable end after two rotations %d, want 8", R)
	}
	if err := s.TrimThrough(9); !errors.Is(err, ErrTrimBeyondDurable) {
		t.Fatalf("trim past durable: %v", err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := s.TrimThrough(6); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(segPath(dir, 1)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("segment 1-4 kept: %v", err)
	}
	if _, err := os.Stat(segPath(dir, 5)); err != nil {
		t.Fatalf("segment 5-8 holds 7 and 8, must stay: %v", err)
	}
	if err := s.TrimThrough(5); !errors.Is(err, ErrTrimBelowAnchor) {
		t.Fatalf("trim back: %v", err)
	}
	if err := s.ScanLBAs(6, func(storage.RecoveryEntry) error { return nil }); !errors.Is(err, storage.ErrWALRecycled) {
		t.Fatalf("scan at or below P: %v", err)
	}
	if _, S, _ := s.Boundaries(); S != 7 {
		t.Fatalf("S=%d, want 7", S)
	}
	if err := s.TrimThrough(10); err != nil { // the open segment stays
		t.Fatal(err)
	}
	if _, err := os.Stat(segPath(dir, 9)); err != nil {
		t.Fatalf("open segment removed: %v", err)
	}
	s.Close()
	s2, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if s2.Anchor() != 10 || s2.NextLSN() != 11 {
		t.Fatalf("reopen anchor %d next %d", s2.Anchor(), s2.NextLSN())
	}
	// Through 10, the closed segment 5-8 goes too; only the open 9-10 stays.
	entries, _ := filepath.Glob(filepath.Join(dir, segPrefix+"*"))
	if len(entries) != 1 || filepath.Base(entries[0]) != filepath.Base(segPath(dir, 9)) {
		t.Fatalf("segments on disk: %v", entries)
	}
}

// Concurrent Syncs while entries are applied and segments rotate: every
// Sync returns an end that is really durable, i.e. at least what was
// applied before it began.
func TestConcurrentSyncsCoverWhatWasAppliedBeforeThem(t *testing.T) {
	rec := int64(recHeader + 4096 + recTrailer)
	s, err := Open(t.TempDir(), Options{SegmentBytes: 8 * rec})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				_, _, before := s.Boundaries()
				end, err := s.Sync()
				if err != nil || end < before {
					errs <- fmt.Errorf("sync end %d < applied-before %d (%v)", end, before, err)
					return
				}
			}
		}()
	}
	mustApply(t, s, 1, 200)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if end, err := s.Sync(); err != nil || end != 200 {
		t.Fatalf("final sync %d %v", end, err)
	}
}

// R1b: receivers on one shared stream; one fsync covers every receiver's
// pending records, and each receiver's durable end is its own.
func TestSharedStreamSyncCoversEveryReceiver(t *testing.T) {
	l, err := OpenShared(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	a, b := l.Volume(0, 10, 64, 4096), l.Volume(1, 0, 64, 4096)
	for i := uint64(1); i <= 5; i++ {
		if err := a.ApplyEntry(1, block(1), 10+i); err != nil {
			t.Fatal(err)
		}
		if err := b.ApplyEntry(2, block(2), i); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.ApplyEntry(1, block(1), 17); !errors.Is(err, storage.ErrInstallLSNGap) {
		t.Fatalf("gap: %v", err)
	}
	if end, err := b.Sync(); err != nil || end != 5 {
		t.Fatalf("b sync %d %v", end, err)
	}
	if l.syncedSeq != 10 { // b's fsync covered a's records too
		t.Fatalf("synced records %d, want 10", l.syncedSeq)
	}
	if R, _, _ := a.Boundaries(); R != 10 { // but a's durable end moves only on its own Sync
		t.Fatalf("a R=%d before its own sync", R)
	}
	if end, err := a.Sync(); err != nil || end != 15 {
		t.Fatalf("a sync %d %v", end, err)
	}
}

// Prealloc mode: segments are reserved at creation; a reopen finds the end
// at the first zero header, appends continue there, and a scan reads every
// entry across the rotation.
func TestPreallocSegmentsReopenAndContinue(t *testing.T) {
	dir := t.TempDir()
	rec := int64(recHeader + 4096 + recTrailer)
	s, err := Open(dir, Options{SegmentBytes: 4 * rec, Prealloc: true})
	if err != nil {
		t.Fatal(err)
	}
	mustApply(t, s, 1, 6) // 1-4 closed, 5-6 open
	if end, err := s.Sync(); err != nil || end != 6 {
		t.Fatalf("sync %d %v", end, err)
	}
	s.Close()
	s, err = Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.NextLSN() != 7 {
		t.Fatalf("next after reopen %d, want 7", s.NextLSN())
	}
	s.prealloc = true // as the owner reopens it
	mustApply(t, s, 7, 9)
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	var got []uint64
	if err := s.ScanLBAs(1, func(e storage.RecoveryEntry) error { got = append(got, e.LSN); return nil }); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(got) != "[1 2 3 4 5 6 7 8 9]" {
		t.Fatalf("scan %v", got)
	}
}
