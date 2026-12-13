package transport

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/storage/memorywal"
)

// A catch-up never ships over a gap: when the store's scan skips FromLSN,
// the session fails and the replica receives nothing.
func TestCatchUpRefusesAScanThatSkipsTheFromLSN(t *testing.T) {
	inner := memorywal.NewStore(64, 4096)
	for lba := uint32(0); lba < 3; lba++ {
		if _, err := inner.Write(lba, make([]byte, 4096)); err != nil {
			t.Fatal(err)
		}
	}
	replica := memorywal.NewStore(64, 4096)
	listener, err := NewReplicaListener("127.0.0.1:0", replica)
	if err != nil {
		t.Fatal(err)
	}
	listener.Serve()
	t.Cleanup(func() { listener.Stop() })
	exec := NewBlockExecutor(lowerBoundSkipper{inner}, listener.Addr())

	result := runCatchUp(t, exec, 3)
	if result.Success {
		t.Fatalf("catch-up from 1 over a scan that starts at 2 succeeded (achieved %d)", result.AchievedLSN)
	}
	applied, err := replica.AppliedLSNs()
	if err != nil {
		t.Fatal(err)
	}
	if len(applied) != 0 {
		t.Fatalf("the replica received %v over the gap", applied)
	}
}

// gapAfterFirstStore refuses its first scan once on (so the seal's debt
// fill finds the cursor recycled), then answers from the LSN asked for but
// skips the LSN after it.
type gapAfterFirstStore struct {
	*memorywal.Store
	on    bool
	calls int
}

func (g *gapAfterFirstStore) ScanLBAs(fromLSN uint64, fn func(storage.RecoveryEntry) error) error {
	if !g.on {
		return g.Store.ScanLBAs(fromLSN, fn)
	}
	g.calls++
	if g.calls == 1 {
		return storage.ErrWALRecycled
	}
	return g.Store.ScanLBAs(fromLSN, func(e storage.RecoveryEntry) error {
		if e.LSN == fromLSN+1 {
			return nil
		}
		return fn(e)
	})
}

// The seal's resume is held to a contiguous scan, not only to its first
// entry: nothing above a gap is sent and the seal refuses.
func TestWalShipperSealResumeNeverShipsOverALaterGap(t *testing.T) {
	inner := memorywal.NewStore(8, 64)
	if _, err := inner.Write(0, bytes.Repeat([]byte{1}, 64)); err != nil {
		t.Fatal(err)
	}
	primary := &gapAfterFirstStore{Store: inner}
	emit := newRecordingEmit()
	cfg := DefaultWalShipperConfig()
	cfg.IdleSleep = time.Hour
	s := NewWalShipperWithOptions("r1", HeadSourceFromStorage(primary), primary, emit.Func(), cfg)
	defer s.Stop()
	if err := s.StartSession(0); err != nil {
		t.Fatal(err)
	}
	if err := s.DrainBacklog(context.Background()); err != nil {
		t.Fatal(err)
	}
	cursor := s.Cursor()
	primary.on = true
	for lba := uint32(1); lba < 4; lba++ {
		if _, err := inner.Write(lba, bytes.Repeat([]byte{byte(lba + 1)}, 64)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.SealSession(); err == nil {
		t.Fatalf("sealed although LSN %d was skipped by the store's scan (cursor now %d)", cursor+2, s.Cursor())
	}
	for _, e := range emit.Snapshot() {
		if e.LSN > cursor+1 {
			t.Fatalf("the seal sent LSN %d above the gap at %d", e.LSN, cursor+2)
		}
	}
}
