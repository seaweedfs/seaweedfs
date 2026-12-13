package storage_test

import (
	"errors"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/storage/memorywal"
)

// skipLowerBound is a WAL-replay store whose scan skips the LSN it is asked
// for.
type skipLowerBound struct{ *memorywal.Store }

func (s skipLowerBound) ScanLBAs(fromLSN uint64, fn func(storage.RecoveryEntry) error) error {
	return s.Store.ScanLBAs(fromLSN+1, fn)
}

func fiveWrites(t *testing.T, s storage.LogicalStorage, blockSize int) {
	t.Helper()
	for lba := uint32(0); lba < 5; lba++ {
		if _, err := s.Write(lba, make([]byte, blockSize)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestScanFromRefusesAGapOnAWALReplayStore(t *testing.T) {
	inner := memorywal.NewStore(8, 64)
	fiveWrites(t, inner, 64)
	var got []uint64
	err := storage.ScanFrom(skipLowerBound{inner}, 2, func(e storage.RecoveryEntry) error {
		got = append(got, e.LSN)
		return nil
	})
	if !errors.Is(err, storage.ErrWALIntegrityFault) || len(got) != 0 {
		t.Fatalf("scan from 2 over a store that starts at 3: err=%v delivered %v; want a gap refusal, nothing delivered", err, got)
	}
	got = nil
	if err := storage.ScanFrom(inner, 2, func(e storage.RecoveryEntry) error {
		got = append(got, e.LSN)
		return nil
	}); err != nil || len(got) != 4 || got[0] != 2 || got[3] != 5 {
		t.Fatalf("contiguous scan from 2: err=%v delivered %v; want [2 3 4 5]", err, got)
	}
}

// BlockStore synthesizes every entry at its head LSN: not a gap.
func TestScanFromLeavesAStateConvergenceStoreUnchecked(t *testing.T) {
	bs := storage.NewBlockStore(8, 64)
	fiveWrites(t, bs, 64)
	n := 0
	if err := storage.ScanFrom(bs, 1, func(storage.RecoveryEntry) error { n++; return nil }); err != nil || n != 5 {
		t.Fatalf("BlockStore scan from 1: err=%v delivered %d entries; want 5", err, n)
	}
}
