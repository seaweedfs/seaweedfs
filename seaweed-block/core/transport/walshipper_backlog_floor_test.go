package transport

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/storage/memorywal"
)

// retentionBoundaryStores returns each store kind holding LSNs 1..5 with
// LSN 3 its first retained one: a scan from 3 is answered, a scan from 2
// is refused as recycled.
func retentionBoundaryStores(t *testing.T) map[string]storage.LogicalStorage {
	t.Helper()
	write := func(s storage.LogicalStorage, blockSize int) {
		for lba := uint32(0); lba < 5; lba++ {
			if _, err := s.Write(lba, make([]byte, blockSize)); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	mem := memorywal.NewStore(8, 64)
	write(mem, 64)
	mem.AdvanceWALTail(3)

	ws, err := storage.CreateWALStore(filepath.Join(t.TempDir(), "primary"), 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ws.Close() })
	ws.SetRecoveryRetentionLSNs(3) // checkpoint 5 retains from LSN 3
	write(ws, 4096)
	deadline := time.Now().Add(10 * time.Second)
	for ws.CheckpointLSN() < 5 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if cp := ws.CheckpointLSN(); cp != 5 {
		t.Fatalf("precondition: walstore checkpoint %d, want 5", cp)
	}

	stores := map[string]storage.LogicalStorage{"memorywal": mem, "walstore": ws}
	for name, s := range stores {
		var got []uint64
		if err := s.ScanLBAs(3, func(e storage.RecoveryEntry) error { got = append(got, e.LSN); return nil }); err != nil || !isLSNs345(got) {
			t.Fatalf("precondition %s: scan from 3 = %v, %v; want [3 4 5]", name, got, err)
		}
		if err := s.ScanLBAs(2, func(storage.RecoveryEntry) error { return nil }); !errors.Is(err, storage.ErrWALRecycled) {
			t.Fatalf("precondition %s: scan from 2 = %v, want ErrWALRecycled", name, err)
		}
	}
	return stores
}

func emittedLSNs(e *recordingEmit) []uint64 {
	var got []uint64
	for _, r := range e.Snapshot() {
		got = append(got, r.LSN)
	}
	return got
}

func isLSNs345(got []uint64) bool {
	return len(got) == 3 && got[0] == 3 && got[1] == 4 && got[2] == 5
}

// A session pinned one below the first retained LSN still has every LSN
// it needs: its cursor is the last LSN the replica holds, so the first
// one to send is cursor + 1. The backlog drain must ship from there, and
// a pin further below must still be refused.
func TestWalShipper_DrainBacklogFromPinOneBelowRecycleFloor(t *testing.T) {
	for _, tc := range []struct {
		name     string
		pin      uint64
		recycled bool
	}{
		{name: "one below the first retained", pin: 2},
		{name: "two below the first retained", pin: 1, recycled: true},
	} {
		for kind, primary := range retentionBoundaryStores(t) {
			t.Run(kind+"/"+tc.name, func(t *testing.T) {
				emit := newRecordingEmit()
				cfg := DefaultWalShipperConfig()
				cfg.IdleSleep = time.Millisecond
				s := NewWalShipperWithOptions("r1", HeadSourceFromStorage(primary), primary, emit.Func(), cfg)
				defer s.Stop()
				if err := s.StartSession(tc.pin); err != nil {
					t.Fatalf("StartSession(%d): %v", tc.pin, err)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				err := s.DrainBacklog(ctx)
				if tc.recycled {
					if !errors.Is(err, storage.ErrWALRecycled) {
						t.Fatalf("DrainBacklog from pin %d: err=%v, want ErrWALRecycled", tc.pin, err)
					}
					return
				}
				if err != nil {
					t.Fatalf("DrainBacklog from pin %d: %v", tc.pin, err)
				}
				if got := emittedLSNs(emit); !isLSNs345(got) {
					t.Fatalf("shipped LSNs %v, want [3 4 5]", got)
				}
			})
		}
	}
}

// The debt fill (CASE A) resumes from the same first unsent LSN.
func TestWalShipper_DebtFillFromCursorOneBelowRecycleFloor(t *testing.T) {
	for kind, primary := range retentionBoundaryStores(t) {
		t.Run(kind, func(t *testing.T) {
			emit := newRecordingEmit()
			cfg := DefaultWalShipperConfig()
			cfg.IdleSleep = time.Hour
			s := NewWalShipperWithOptions("r1", HeadSourceFromStorage(primary), primary, emit.Func(), cfg)
			defer s.Stop()
			if err := s.StartSession(2); err != nil {
				t.Fatal(err)
			}
			if err := s.drive(driveInput{has: false}); err != nil {
				t.Fatalf("debt fill from cursor 2: %v", err)
			}
			if got := emittedLSNs(emit); !isLSNs345(got) || s.Cursor() != 5 {
				t.Fatalf("debt fill shipped %v, cursor %d; want [3 4 5], 5", got, s.Cursor())
			}
		})
	}
}

// lowerBoundSkipper is a WAL-replay store whose scan skips the LSN asked for.
type lowerBoundSkipper struct{ *memorywal.Store }

func (s lowerBoundSkipper) ScanLBAs(fromLSN uint64, fn func(storage.RecoveryEntry) error) error {
	return s.Store.ScanLBAs(fromLSN+1, fn)
}

// The backlog drain never ships over a gap: a scan that skips the first
// unsent LSN is refused and nothing is sent.
func TestWalShipper_DrainBacklogRefusesAScanThatSkipsTheNextLSN(t *testing.T) {
	inner := memorywal.NewStore(8, 64)
	for lba := uint32(0); lba < 3; lba++ {
		if _, err := inner.Write(lba, make([]byte, 64)); err != nil {
			t.Fatal(err)
		}
	}
	primary := lowerBoundSkipper{inner}
	emit := newRecordingEmit()
	cfg := DefaultWalShipperConfig()
	cfg.IdleSleep = time.Millisecond
	s := NewWalShipperWithOptions("r1", HeadSourceFromStorage(primary), primary, emit.Func(), cfg)
	defer s.Stop()
	if err := s.StartSession(0); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.DrainBacklog(ctx); !errors.Is(err, storage.ErrWALIntegrityFault) {
		t.Fatalf("DrainBacklog over a scan that skips LSN 1: err=%v, want a gap refusal", err)
	}
	if got := emittedLSNs(emit); len(got) != 0 || s.Cursor() != 0 {
		t.Fatalf("shipped %v, cursor %d over the gap; want nothing, 0", got, s.Cursor())
	}
}
