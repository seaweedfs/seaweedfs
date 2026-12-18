package storage

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

// Review of record 7n: reds.

func newReviewStore(t *testing.T) (path, markerDir string, s *WALStore) {
	t.Helper()
	path = filepath.Join(t.TempDir(), "v1.bin")
	markerDir = t.TempDir()
	s, err := CreateWALStoreWithOptions(path, 32, 4096, WALStoreOptions{FaultMarkerDir: markerDir})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	return path, markerDir, s
}

// P0: the dirty mark's unlink succeeded but its directory sync failed. The
// store must not believe the mark is still on disk: the next append re-marks
// before it is admitted.
func TestReviewDirtyMarkUnlinkedThenDirSyncFailedReMarksBeforeTheNextAppend(t *testing.T) {
	path, markerDir, s := newReviewStore(t)
	defer s.Close()
	mark := DirtyMarkPath(markerDir, path)
	if _, err := s.Write(0, make([]byte, 4096)); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(mark); err != nil {
		t.Fatalf("setup: no dirty mark after an append: %v", err)
	}
	old := dirtyMarkDirSync
	defer func() { dirtyMarkDirSync = old }()
	dirtyMarkDirSync = func(string) error { return errors.New("injected directory sync EIO") }
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	dirtyMarkDirSync = old
	if _, err := os.Stat(mark); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("setup: the mark was not unlinked by the Sync at the head: %v", err)
	}
	if _, err := s.Write(1, make([]byte, 4096)); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(mark); err != nil {
		t.Fatalf("an append was admitted with no dirty mark on disk (the unlinked mark was still believed present): %v", err)
	}
}

// P1: same-boot is undecidable when this boot's identity cannot be read, or
// when a mark holds no valid identity: the open refuses, both directions.
func TestReviewUnknownBootIdentityRefusesTheOpen(t *testing.T) {
	old := bootIDSource
	defer func() { bootIDSource = old }()
	for _, tc := range []struct {
		name    string
		mark    string
		current func() (string, error)
	}{
		{"this boot's identity unreadable", "8a3f2c1e-0000-4000-8000-000000000001", func() (string, error) { return "", errors.New("injected: boot_id unreadable") }},
		{"the mark holds no identity", "", func() (string, error) { return "8a3f2c1e-0000-4000-8000-000000000001", nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bootIDSource = old
			path, markerDir, s := newReviewStore(t)
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			if err := writeDurable(DirtyMarkPath(markerDir, path), []byte(tc.mark)); err != nil {
				t.Fatal(err)
			}
			bootIDSource = tc.current
			s2, err := OpenWALStoreWithOptions(path, WALStoreOptions{FaultMarkerDir: markerDir})
			if err == nil {
				_ = s2.Close()
			}
			if !errors.Is(err, ErrBootIdentityUnknown) {
				t.Fatalf("open: %v; want ErrBootIdentityUnknown (a mark of unknown boot is not stale)", err)
			}
		})
	}
}

// P1: a dirty mark is never written without a valid boot identity: the
// start refuses and stops the process. Since (D) a create or a writable
// open already refuses an unknown boot before any file or mark, so the
// store is created and opened under a known boot, and the boot identity
// becomes unreadable before the first write (the dirty mark's own read).
func TestReviewUnknownBootIdentityRefusesToWriteADirtyMark(t *testing.T) {
	old := bootIDSource
	defer func() { bootIDSource = old }()
	var stopped atomic.Bool
	path := filepath.Join(t.TempDir(), "v1.bin")
	s, err := CreateWALStoreWithOptions(path, 32, 4096, WALStoreOptions{
		FaultMarkerDir: t.TempDir(),
		FailStop:       func(error) { stopped.Store(true) },
	})
	if err != nil {
		t.Fatalf("create under a known boot: %v", err)
	}
	if _, err = s.Recover(); err == nil {
		bootIDSource = func() (string, error) { return "", errors.New("injected: boot_id unreadable") }
		_, err = s.Write(0, make([]byte, 4096))
	}
	_ = s.Close()
	if !errors.Is(err, ErrBootIdentityUnknown) || !stopped.Load() {
		t.Fatalf("dirty mark with an unknown boot identity: err %v, FailStop %v; want ErrBootIdentityUnknown and FailStop", err, stopped.Load())
	}
}

// Since (D): a create with an unknown boot refuses before any file or mark
// (the create precondition), so no dirty mark can be written there either.
func TestReviewUnknownBootIdentityRefusesTheCreate(t *testing.T) {
	old := bootIDSource
	defer func() { bootIDSource = old }()
	bootIDSource = func() (string, error) { return "", errors.New("injected: boot_id unreadable") }
	markers := t.TempDir()
	path := filepath.Join(t.TempDir(), "v1.bin")
	s, err := CreateWALStoreWithOptions(path, 32, 4096, WALStoreOptions{FaultMarkerDir: markers})
	if err == nil {
		_ = s.Close()
	}
	if !errors.Is(err, ErrBootIdentityUnknown) {
		t.Fatalf("create with an unknown boot: %v; want ErrBootIdentityUnknown", err)
	}
	if entries, _ := os.ReadDir(markers); len(entries) != 0 {
		t.Fatalf("the refused create wrote %d marker-directory entries", len(entries))
	}
}

// P1 (C3, Close precondition): the dirty mark set at a reopen is removed at
// Close only after a COMPLETED, successful recovery. A failed Recover leaves
// the frontiers at zero, which reads as "synced = head"; the mark must stay.
func TestReviewCloseAfterAFailedRecoverKeepsTheDirtyMark(t *testing.T) {
	path, markerDir, s := newReviewStore(t)
	if _, err := s.Write(0, make([]byte, 4096)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2, err := OpenWALStoreWithOptions(path, WALStoreOptions{FaultMarkerDir: markerDir})
	if err != nil {
		t.Fatal(err)
	}
	// A scan error before the frontiers are initialized, with no sticky I/O
	// fault: a context cancelled after the mark fails the recovery's scan.
	// Cancelled after the start's dirty mark, at recoverV3's entry hook.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s2.v3.testRecoverAfterBump = cancel
	if _, err := s2.RecoverContext(ctx); err == nil {
		t.Fatal("setup: Recover succeeded despite the cancelled context")
	} else {
		t.Logf("setup: Recover failed as intended: %v", err)
	}
	if _, err := os.Stat(DirtyMarkPath(markerDir, path)); err != nil {
		t.Fatalf("setup: the reopen's recovery did not set the dirty mark: %v", err)
	}
	_ = s2.Close()
	if _, err := os.Stat(DirtyMarkPath(markerDir, path)); err != nil {
		t.Fatalf("Close after a failed Recover removed the dirty mark: %v", err)
	}
}

// Control: a clean, recovered close removes the mark.
func TestReviewCloseAfterASuccessfulRecoverRemovesTheDirtyMark(t *testing.T) {
	path, markerDir, s := newReviewStore(t)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2, err := OpenWALStoreWithOptions(path, WALStoreOptions{FaultMarkerDir: markerDir})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s2.Recover(); err != nil {
		t.Fatal(err)
	}
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(DirtyMarkPath(markerDir, path)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a clean recovered close kept the dirty mark: %v", err)
	}
}

// P1 (C6, resume binding): a clear record in a clear phase must carry a
// valid version and a non-empty UUID matching the store; a missing or a
// foreign UUID is refused before the record is rewritten. Independent of
// StoreGeneration.
func TestReviewResumeRequiresTheRecordToNameThisStore(t *testing.T) {
	for _, tc := range []struct {
		name string
		rec  string
	}{
		// Each record binds an earlier boot (A) and the clear runs in B, so the
		// record checks, not the boot binding, decide (C7 B).
		{"missing UUID", `{"version":1,"phase":"locked","orig_boot":"` + bootA + `","last_boot":"` + bootA + `"}`},
		{"foreign UUID", `{"version":1,"phase":"locked","store_uuid":"00000000000000000000000000000001","orig_boot":"` + bootA + `","last_boot":"` + bootA + `"}`},
		{"unknown version", `{"version":7,"phase":"locked","store_uuid":"%s","orig_boot":"` + bootA + `","last_boot":"` + bootA + `"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path, markerDir, s := newReviewStore(t)
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			inBoot(t, bootB)
			uuid, err := StoreIdentity(path)
			if err != nil {
				t.Fatal(err)
			}
			rec := tc.rec
			if tc.name == "unknown version" {
				rec = fmt.Sprintf(rec, hex.EncodeToString(uuid[:]))
			}
			mp := FaultMarkerPath(markerDir, path)
			if err := writeDurable(mp, []byte(rec)); err != nil {
				t.Fatal(err)
			}
			_, err = ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path})
			if !errors.Is(err, ErrClearRecordMismatch) {
				t.Fatalf("resume with a record (%s): %v; want ErrClearRecordMismatch", tc.name, err)
			}
			if raw, _ := os.ReadFile(mp); string(raw) != rec {
				t.Fatalf("the refused resume rewrote the record: %s", raw)
			}
		})
	}
}

// Round 2 P1: a boot identity is the canonical boot UUID shape (or, off
// Linux, the development sentinel). A truncated or garbage identity, in a
// stored mark or from the source, refuses: it is never read as another boot.
func TestReviewBootIdentityMustBeCanonical(t *testing.T) {
	const good = "8a3f2c1e-0000-4000-8000-000000000001"
	old := bootIDSource
	defer func() { bootIDSource = old }()
	for _, tc := range []struct {
		name, mark, source string
	}{
		{"truncated UUID in the mark", "8a3f2c1e-0000-4000", good},
		{"garbage token in the mark", "x", good},
		{"truncated UUID from the source", good, "8a3f2c1e-0000"},
		{"garbage token from the source", good, "x"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bootIDSource = old
			path, markerDir, s := newReviewStore(t)
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			if err := writeDurable(DirtyMarkPath(markerDir, path), []byte(tc.mark)); err != nil {
				t.Fatal(err)
			}
			src := tc.source
			bootIDSource = func() (string, error) { return src, nil }
			s2, err := OpenWALStoreWithOptions(path, WALStoreOptions{FaultMarkerDir: markerDir})
			if err == nil {
				_ = s2.Close()
			}
			if !errors.Is(err, ErrBootIdentityUnknown) {
				t.Fatalf("open: %v; want ErrBootIdentityUnknown", err)
			}
		})
	}
	t.Run("control: a canonical mark of another boot is stale", func(t *testing.T) {
		bootIDSource = old
		path, markerDir, s := newReviewStore(t)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if err := writeDurable(DirtyMarkPath(markerDir, path), []byte("8a3f2c1e-0000-4000-8000-000000000002")); err != nil {
			t.Fatal(err)
		}
		bootIDSource = func() (string, error) { return good, nil }
		s2, err := OpenWALStoreWithOptions(path, WALStoreOptions{FaultMarkerDir: markerDir})
		if err != nil {
			t.Fatalf("a canonical mark of an earlier boot refused the open: %v", err)
		}
		_ = s2.Close()
	})
}
