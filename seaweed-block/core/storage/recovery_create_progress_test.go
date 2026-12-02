package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// A sized step counts each slice only after its sync: a failed step reports
// the slices before it and never the bytes written but not synced.
func TestSyncedSlicesCountOnlySyncedSlices(t *testing.T) {
	var reports []uint64
	ctx := WithRecoveryProgress(context.Background(), func(phase RecoveryPhase, done uint64) {
		if phase != RecoveryCreate {
			t.Fatalf("phase %d", phase)
		}
		reports = append(reports, done)
	})
	injected := errors.New("injected sync failure")
	calls := 0
	err := syncedSlices(5*fenceSliceBytes, func(off, n uint64) error {
		calls++
		if calls == 3 {
			return injected // the write of slice 3 happened, its sync did not
		}
		return nil
	}, newRecoveryReporter(ctx, RecoveryCreate))
	if !errors.Is(err, injected) {
		t.Fatalf("err = %v", err)
	}
	if len(reports) != 2 || reports[1] != 2*fenceSliceBytes {
		t.Fatalf("reports %v; want the two synced slices, 8 MiB", reports)
	}
}

// A new store's prezero reports each synced slice as RecoveryCreate, up to
// the file's whole size, through the options production passes on create.
func TestPrezeroReportsEachSyncedSlice(t *testing.T) {
	t.Setenv("SWBLOCK_ALLOCATION", "prezero")
	if _, err := configuredAllocationMode(); err != nil {
		t.Skipf("prezero unavailable here: %v", err)
	}
	var reports []uint64
	path := filepath.Join(t.TempDir(), "volume")
	s, err := CreateWALStoreWithOptions(path, 4096, 4096, WALStoreOptions{RecoveryProgress: func(phase RecoveryPhase, done uint64) {
		if phase != RecoveryCreate {
			return
		}
		if len(reports) > 0 && done <= reports[len(reports)-1] {
			t.Fatalf("non-monotone create progress %v then %d", reports, done)
		}
		reports = append(reports, done)
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	want := uint64(fi.Size())
	slices := (want + fenceSliceBytes - 1) / fenceSliceBytes
	if len(reports) == 0 || reports[len(reports)-1] != want || uint64(len(reports)) != slices {
		t.Fatalf("create reports %v; want %d slices ending at the file size %d", reports, slices, want)
	}
}

// Recovery reports the fence's bytes as RecoveryFence once they are synced:
// a reopened store's recovery fences its whole unused WAL region.
func TestRecoveryReportsTheSyncedFence(t *testing.T) {
	const wal = 1 << 20
	path := filepath.Join(t.TempDir(), "volume")
	created, err := createWALStoreV3ForTest(path, 256, 4096, wal, WModeStrict)
	if err != nil {
		t.Fatal(err)
	}
	if err := created.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := openUnmappedWALStoreV3ForTest(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var fenced uint64
	ctx := WithRecoveryProgress(context.Background(), func(phase RecoveryPhase, done uint64) {
		if phase == RecoveryFence {
			fenced = done
		}
	})
	if _, err := s.RecoverContext(ctx); err != nil {
		t.Fatal(err)
	}
	if fenced != wal {
		t.Fatalf("fence progress %d; want the whole WAL region %d", fenced, wal)
	}
}

// A fence slice held in its fsync reports nothing until the sync returns;
// once released, recovery finishes (the caller joins it) and every slice
// has been reported.
func TestRecoveryFenceHeldSyncReportsAfterRelease(t *testing.T) {
	const wal = 3 * fenceSliceBytes
	path := filepath.Join(t.TempDir(), "volume")
	created, err := createWALStoreV3ForTest(path, 256, 4096, wal, WModeStrict)
	if err != nil {
		t.Fatal(err)
	}
	if err := created.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := openUnmappedWALStoreV3ForTest(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	held, release := make(chan struct{}), make(chan struct{})
	first := true
	s.testAfterFenceFsync = func() {
		if first {
			first = false
			close(held)
			<-release
		}
	}
	reports := make(chan uint64, 8)
	ctx := WithRecoveryProgress(context.Background(), func(phase RecoveryPhase, done uint64) {
		if phase == RecoveryFence {
			reports <- done
		}
	})
	done := make(chan error, 1)
	go func() { _, err := s.RecoverContext(ctx); done <- err }()
	<-held
	select {
	case n := <-reports:
		t.Fatalf("a held slice reported %d bytes before its sync returned", n)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("recovery after the held sync: %v", err)
	}
	close(reports)
	var got []uint64
	for n := range reports {
		got = append(got, n)
	}
	if len(got) != 3 || got[2] != wal {
		t.Fatalf("fence reports %v; want 3 slices ending at %d", got, uint64(wal))
	}
}
