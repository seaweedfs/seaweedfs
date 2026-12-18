package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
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
	// The create pre-zeroes the store's computed size; the (D) intent cell
	// lives on its own page past it (D2 PLACE), outside the pre-zeroed span.
	cellAt, err := intentCellOffset(path)
	if err != nil {
		t.Fatal(err)
	}
	if uint64(fi.Size()) != uint64(cellAt)+slotSizeV3 {
		t.Fatalf("file size %d; want the computed size %d plus the cell page", fi.Size(), cellAt)
	}
	want := uint64(cellAt)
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
	const bound = 10 * time.Second // every wait in this test is bounded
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
	held, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	releaseHold := func() { releaseOnce.Do(func() { close(release) }) }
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
	// The test owns its recovery worker: on every exit it releases the hold,
	// joins the worker (bounded), and only then closes the store; a worker
	// that does not return is reported and the store is left open rather
	// than closed under it.
	done := make(chan error, 1)
	var recoverErr error
	joined := false
	join := func() bool {
		if joined {
			return true
		}
		select {
		case recoverErr = <-done:
			joined = true
		case <-time.After(bound):
		}
		return joined
	}
	go func() { _, err := s.RecoverContext(ctx); done <- err }()
	defer func() {
		releaseHold()
		if !join() {
			t.Errorf("recovery did not return within %s of its release; the store is not closed", bound)
			return
		}
		_ = s.Close()
	}()
	select {
	case <-held:
	case <-time.After(bound):
		t.Fatalf("no fence slice reached its fsync within %s", bound)
	}
	select {
	case n := <-reports:
		t.Fatalf("a held slice reported %d bytes before its sync returned", n)
	case <-time.After(100 * time.Millisecond):
	}
	releaseHold()
	if !join() {
		t.Fatalf("recovery did not return within %s of its release", bound)
	}
	if recoverErr != nil {
		t.Fatalf("recovery after the held sync: %v", recoverErr)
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

// The real prezero reports a slice only after that slice's sync returned,
// and a failed sync stops it with only the earlier slices reported.
func TestPrezeroReportsAfterEachSyncAndStopsAtAFailedOne(t *testing.T) {
	t.Setenv("SWBLOCK_ALLOCATION", "prezero")
	if _, err := configuredAllocationMode(); err != nil {
		t.Skipf("prezero unavailable here: %v", err)
	}
	saved := prezeroSync
	t.Cleanup(func() { prezeroSync = saved })
	var events []string
	syncs := 0
	failAt := 0 // 0: never
	prezeroSync = func(f *os.File) error {
		syncs++
		events = append(events, "sync")
		if syncs == failAt {
			return errors.New("injected prezero sync failure")
		}
		return f.Sync()
	}
	observe := func(phase RecoveryPhase, done uint64) {
		if phase == RecoveryCreate {
			events = append(events, "report")
		}
	}
	s, err := CreateWALStoreWithOptions(filepath.Join(t.TempDir(), "ordered"), 4096, 4096, WALStoreOptions{RecoveryProgress: observe})
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	if len(events) < 4 {
		t.Fatalf("events %v: want at least two slices", events)
	}
	for i, e := range events {
		if want := map[bool]string{true: "sync", false: "report"}[i%2 == 0]; e != want {
			t.Fatalf("events %v: position %d is %q, want %q (each report follows its slice's sync)", events, i, e, want)
		}
	}
	events, syncs, failAt = nil, 0, 2
	if _, err := CreateWALStoreWithOptions(filepath.Join(t.TempDir(), "failed"), 4096, 4096, WALStoreOptions{RecoveryProgress: observe}); err == nil {
		t.Fatal("a prezero whose second sync failed created the store")
	}
	if want := []string{"sync", "report", "sync"}; strings.Join(events, ",") != strings.Join(want, ",") {
		t.Fatalf("events %v, want %v: only the first slice reported", events, want)
	}
}

// Creating a store recovers it once before it is returned; that recovery's
// fence reports its synced slices through the create options' observer
// (the production path: the provider passes RecoveryProgress on create).
func TestCreateRecoveryReportsTheFenceThroughTheOptions(t *testing.T) {
	var fenced uint64
	s, err := CreateWALStoreWithOptions(filepath.Join(t.TempDir(), "volume"), 4096, 4096, WALStoreOptions{RecoveryProgress: func(phase RecoveryPhase, done uint64) {
		if phase == RecoveryFence {
			fenced = done
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if fenced == 0 {
		t.Fatal("the create's recovery fenced the WAL but reported no RecoveryFence progress")
	}
}
