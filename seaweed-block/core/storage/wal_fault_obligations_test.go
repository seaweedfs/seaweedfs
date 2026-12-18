package storage

import (
	"bytes"
	"errors"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
)

// The durable fault obligations (the LocalWAL
// poison model): one test per storage obligation, each named for it. The device
// identity obligation (3) is tested in core/lifecycle, core/frontend/nvme and
// core/frontend/iscsi.

func dirtyMarkPresent(t *testing.T, markerDir, path string) bool {
	t.Helper()
	_, err := os.Stat(DirtyMarkPath(markerDir, path))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	return err == nil
}

// Obligation 1: the clear takes the volume's exclusion lock first, then checks
// UNDER the lock that a fault indication exists (the durable marker or this
// boot's dirty mark); without one it is an idempotent no-op that changes
// nothing.
func TestObligation1ClearLocksFirstThenNeedsAFaultIndication(t *testing.T) {
	t.Run("refused while the store is open", func(t *testing.T) {
		s, path, markerDir := newMarkedStore(t)
		s.syncWALFile = func() error { return syscall.EIO }
		if _, err := s.Write(0, makeBlock(4096, 0x61)); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Sync(); err == nil {
			t.Fatal("Sync succeeded with a failing fsync")
		}
		// The store is still open and holds the volume's lock.
		if _, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path}); !errors.Is(err, ErrWALStoreLocked) {
			t.Fatalf("ClearFault on an open store: %v; want ErrWALStoreLocked", err)
		}
		if !markerPresent(t, markerDir, path) {
			t.Fatal("a refused clear removed the fault marker")
		}
	})
	t.Run("no fault indication is a no-op", func(t *testing.T) {
		s, path, markerDir := newMarkedStore(t)
		if _, err := s.Write(0, makeBlock(4096, 0x62)); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		before, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path})
		if err != nil {
			t.Fatalf("ClearFault without a fault indication: %v; want a no-op", err)
		}
		if res.Cleared {
			t.Fatal("ClearFault reported a clear with no marker and no dirty mark")
		}
		after, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(before, after) {
			t.Fatal("a no-op clear changed the store file")
		}
	})
}

// Obligation 2: EVERY descriptor that consumes a WAL fsync error persists the
// fault marker on the root filesystem before it aborts or reports; otherwise the
// error is consumed and lost to every later descriptor.
func TestObligation2EveryFsyncErrorConsumerPersistsTheMarkerFirst(t *testing.T) {
	t.Run("the serving WAL sync", func(t *testing.T) {
		s, path, markerDir := newMarkedStore(t)
		s.syncWALFile = func() error { return syscall.EIO }
		if _, err := s.Write(0, makeBlock(4096, 0x63)); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Sync(); err == nil {
			t.Fatal("Sync succeeded with a failing fsync")
		}
		if !markerPresent(t, markerDir, path) {
			t.Fatal("the WAL sync reported its fsync error without a fault marker")
		}
	})
	t.Run("the flusher's extent sync", func(t *testing.T) {
		s, path, markerDir := newMarkedStore(t)
		if _, err := s.Write(0, makeBlock(4096, 0x64)); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Sync(); err != nil {
			t.Fatal(err)
		}
		s.syncExtentFile = func() error { return syscall.EIO }
		if err := s.flusher.flushOnce(); err == nil {
			t.Fatal("a flush pass succeeded with a failing extent fsync")
		}
		if !markerPresent(t, markerDir, path) {
			t.Fatal("the flusher reported its fsync error without a fault marker")
		}
	})
	t.Run("the start's replay sync", func(t *testing.T) {
		s, path, markerDir := newMarkedStore(t)
		if _, err := s.Write(0, makeBlock(4096, 0x65)); err != nil {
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
		defer s2.Close()
		// The start's own fsync: recovery's fence data sync (its seam is
		// testBeforeFenceFsync, inside syncFile), not the WAL group commit.
		var fenceSynced bool
		s2.testBeforeFenceFsync = func() error { fenceSynced = true; return syscall.EIO }
		s2.syncWALFile = func() error { return syscall.EIO }
		_, err = s2.Recover()
		if !fenceSynced {
			t.Fatal("Recover ran no fence fsync, so the test did not reach the start's replay sync")
		}
		if err == nil {
			t.Fatal("Recover succeeded with a failing fsync")
		}
		if !markerPresent(t, markerDir, path) {
			t.Fatal("the start reported its replay fsync error without a fault marker")
		}
	})
	t.Run("the clear tool's own sync", func(t *testing.T) {
		s, path, markerDir := newMarkedStore(t)
		if _, err := s.Write(0, makeBlock(4096, 0x66)); err != nil {
			t.Fatal(err)
		}
		// A crash with an unsynced append: this boot's dirty mark stays, no
		// fault marker exists, and the lock goes with the descriptor.
		_ = s.fd.Close()
		if markerPresent(t, markerDir, path) {
			t.Fatal("a fault marker exists before any fsync error")
		}
		// C7 (B): a dirty mark of this boot is first converted into a fault
		// record (no store work); the clear's own sync runs after a reboot.
		res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path})
		if err != nil || !res.Converted {
			t.Fatalf("dirty-only clear in its boot: %+v %v; want Converted", res, err)
		}
		inBoot(t, bootB)
		_, err = ClearFault(ClearFaultOptions{
			MarkerDir: markerDir, StorePath: path,
			syncStoreForTest: func() error { return syscall.EIO },
		})
		if err == nil {
			t.Fatal("ClearFault succeeded with a failing fsync")
		}
		if !markerPresent(t, markerDir, path) {
			t.Fatal("the clear aborted on its fsync error without persisting a fault marker")
		}
	})
}

// Obligation 4: the orderings. The marker is persisted before the error is
// reported; this boot's dirty mark is persisted before any append and before the
// start's replay sync; and it is cleared only when synced reaches the head,
// under the append lock.
func TestObligation4MarkerAndDirtyMarkOrderings(t *testing.T) {
	t.Run("marker before report", func(t *testing.T) {
		s, path, markerDir := newMarkedStore(t)
		var atFailure atomic.Bool
		s.syncWALFile = func() error {
			atFailure.Store(markerPresent(t, markerDir, path))
			return syscall.EIO
		}
		if _, err := s.Write(0, makeBlock(4096, 0x67)); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Sync(); err == nil {
			t.Fatal("Sync succeeded with a failing fsync")
		}
		if atFailure.Load() || !markerPresent(t, markerDir, path) {
			t.Fatalf("marker at the failing fsync=%v, at the report=%v; want false then true",
				atFailure.Load(), markerPresent(t, markerDir, path))
		}
	})
	t.Run("dirty mark before any append, cleared at synced = head", func(t *testing.T) {
		s, path, markerDir := newMarkedStore(t)
		if dirtyMarkPresent(t, markerDir, path) {
			t.Fatal("a dirty mark exists before any append")
		}
		if _, err := s.Write(0, makeBlock(4096, 0x68)); err != nil {
			t.Fatal(err)
		}
		if !dirtyMarkPresent(t, markerDir, path) {
			t.Fatal("an append returned without this boot's dirty mark")
		}
		if _, err := s.Sync(); err != nil {
			t.Fatal(err)
		}
		if dirtyMarkPresent(t, markerDir, path) {
			t.Fatal("the dirty mark survived a Sync that reached the head")
		}
		if _, err := s.Write(1, makeBlock(4096, 0x69)); err != nil {
			t.Fatal(err)
		}
		if !dirtyMarkPresent(t, markerDir, path) {
			t.Fatal("a later append returned without the dirty mark")
		}
	})
	t.Run("dirty mark before the start's replay sync", func(t *testing.T) {
		s, path, markerDir := newMarkedStore(t)
		if _, err := s.Write(0, makeBlock(4096, 0x6a)); err != nil {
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
		defer s2.Close()
		// The start's replay sync is recovery's fence fsync (its seam is
		// testBeforeFenceFsync), not the WAL group commit.
		var atReplaySync atomic.Bool
		var syncs atomic.Int32
		s2.testBeforeFenceFsync = func() error {
			if syncs.Add(1) == 1 {
				atReplaySync.Store(dirtyMarkPresent(t, markerDir, path))
			}
			return nil
		}
		if _, err := s2.Recover(); err != nil {
			t.Fatal(err)
		}
		if syncs.Load() == 0 {
			t.Fatal("Recover ran no fence fsync, so the test did not reach the start's replay sync")
		}
		if !atReplaySync.Load() {
			t.Fatal("the start's replay sync ran before this boot's dirty mark was persisted")
		}
	})
}
