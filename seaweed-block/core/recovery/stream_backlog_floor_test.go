package recovery

import (
	"bytes"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/storage/memorywal"
)

// boundaryStores returns each store kind holding LSNs 1..5 with LSN 3 its
// first retained one: a scan from 3 is answered, a scan from 2 refused.
func boundaryStores(t *testing.T) map[string]storage.LogicalStorage {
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
		n := 0
		if err := s.ScanLBAs(3, func(storage.RecoveryEntry) error { n++; return nil }); err != nil || n != 3 {
			t.Fatalf("precondition %s: scan from 3 = %d entries, %v; want 3", name, n, err)
		}
		if err := s.ScanLBAs(2, func(storage.RecoveryEntry) error { return nil }); !errors.Is(err, storage.ErrWALRecycled) {
			t.Fatalf("precondition %s: scan from 2 = %v, want ErrWALRecycled", name, err)
		}
	}
	return stores
}

// The backlog relay's fromLSN is the last LSN the replica holds, so it
// streams from fromLSN + 1: a session one below the first retained LSN is
// served, one further below is refused.
func TestSenderStreamBacklogFromOneBelowTheFirstRetainedLSN(t *testing.T) {
	for _, tc := range []struct {
		name     string
		fromLSN  uint64
		recycled bool
	}{
		{name: "one below", fromLSN: 2},
		{name: "two below", fromLSN: 1, recycled: true},
	} {
		for kind, primary := range boundaryStores(t) {
			t.Run(kind+"/"+tc.name, func(t *testing.T) {
				coord := NewPeerShipCoordinator()
				if err := coord.StartSession("r1", 1, tc.fromLSN, 5); err != nil {
					t.Fatal(err)
				}
				var wire bytes.Buffer
				s := NewSenderWithBacklogRelay(primary, coord, &wire, "r1")
				s.fromLSN = tc.fromLSN
				err := s.streamBacklog()
				if tc.recycled {
					if !errors.Is(err, storage.ErrWALRecycled) {
						t.Fatalf("streamBacklog from %d: err=%v, want ErrWALRecycled", tc.fromLSN, err)
					}
					return
				}
				if err != nil {
					t.Fatalf("streamBacklog from %d: %v", tc.fromLSN, err)
				}
				var got []uint64
				for wire.Len() > 0 {
					ft, p, err := readFrame(&wire)
					if err != nil || ft != frameWALEntry {
						t.Fatalf("frame %v, %v", ft, err)
					}
					_, _, lsn, _, err := decodeWALEntry(p)
					if err != nil {
						t.Fatal(err)
					}
					got = append(got, lsn)
				}
				if len(got) != 3 || got[0] != 3 || got[1] != 4 || got[2] != 5 {
					t.Fatalf("streamed LSNs %v, want [3 4 5]", got)
				}
			})
		}
	}
}

// lowerBoundSkipper is a WAL-replay store whose scan skips the LSN asked for.
type lowerBoundSkipper struct{ *memorywal.Store }

func (s lowerBoundSkipper) ScanLBAs(fromLSN uint64, fn func(storage.RecoveryEntry) error) error {
	return s.Store.ScanLBAs(fromLSN+1, fn)
}

// The backlog relay never streams over a gap.
func TestSenderStreamBacklogRefusesAScanThatSkipsTheNextLSN(t *testing.T) {
	inner := memorywal.NewStore(8, 64)
	for lba := uint32(0); lba < 3; lba++ {
		if _, err := inner.Write(lba, make([]byte, 64)); err != nil {
			t.Fatal(err)
		}
	}
	coord := NewPeerShipCoordinator()
	if err := coord.StartSession("r1", 1, 0, 3); err != nil {
		t.Fatal(err)
	}
	var wire bytes.Buffer
	s := NewSenderWithBacklogRelay(lowerBoundSkipper{inner}, coord, &wire, "r1")
	if err := s.streamBacklog(); !errors.Is(err, storage.ErrWALIntegrityFault) {
		t.Fatalf("streamBacklog over a scan that skips LSN 1: err=%v, want a gap refusal", err)
	}
	if wire.Len() != 0 {
		t.Fatalf("streamed %d bytes over the gap", wire.Len())
	}
}
