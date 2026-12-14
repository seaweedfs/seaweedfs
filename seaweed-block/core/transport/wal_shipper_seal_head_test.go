package transport

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/storage/memorywal"
)

// The primary's store makes a write readable before the shipper is told of
// it (OnLocalWrite runs after the store's Write returns). The dual-lane base
// lane reads the live store, so a write readable at the seal can be in the
// base; the seal must wait until the log lane has sent it, or the replica
// answers the barrier below bytes it holds. Here the write is in the store
// and its NotifyAppend never ran: the seal ships it before sealing.
func TestWalShipperSealDrainsToTheStoresHead(t *testing.T) {
	primary := memorywal.NewStore(8, 64)
	for lba := uint32(0); lba < 3; lba++ {
		if _, err := primary.Write(lba, bytes.Repeat([]byte{byte(lba + 1)}, 64)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := primary.Sync(); err != nil {
		t.Fatal(err)
	}
	emit := newRecordingEmit()
	cfg := DefaultWalShipperConfig()
	cfg.IdleSleep = time.Hour // no timer drain: only the seal may ship the write
	s := NewWalShipperWithOptions("r1", HeadSourceFromStorage(primary), primary, emit.Func(), cfg)
	defer s.Stop()
	if err := s.StartSession(0); err != nil {
		t.Fatal(err)
	}
	if err := s.DrainBacklog(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Readable in the store; the shipper has not been told.
	data := bytes.Repeat([]byte{0xEE}, 64)
	lsn, err := primary.Write(4, data)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SealSession(); err != nil {
		t.Fatalf("SealSession: %v", err)
	}
	if got := s.Cursor(); got < lsn {
		t.Fatalf("sealed with cursor %d below the store's write %d", got, lsn)
	}
	sent := emit.Snapshot()
	if len(sent) == 0 || sent[len(sent)-1].LSN != lsn || !bytes.Equal(sent[len(sent)-1].Data, data) {
		t.Fatalf("the seal did not ship the store's write %d before sealing; sent %d records", lsn, len(sent))
	}
}

// recyclingStore scans normally until recycled is set, then reports the
// WAL recycled under any cursor.
type recyclingStore struct {
	*memorywal.Store
	recycled atomic.Bool
}

func (r *recyclingStore) ScanLBAs(fromLSN uint64, fn func(storage.RecoveryEntry) error) error {
	if r.recycled.Load() {
		return storage.ErrWALRecycled
	}
	return r.Store.ScanLBAs(fromLSN, fn)
}

// A seal that cannot reach the store's head (the WAL was recycled under the
// cursor) refuses: the session fails instead of answering below the store.
func TestWalShipperSealRefusesBelowAnUnreachableHead(t *testing.T) {
	primary := &recyclingStore{Store: memorywal.NewStore(8, 64)}
	if _, err := primary.Write(0, bytes.Repeat([]byte{1}, 64)); err != nil {
		t.Fatal(err)
	}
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
	if _, err := primary.Write(1, bytes.Repeat([]byte{2}, 64)); err != nil {
		t.Fatal(err)
	}
	primary.recycled.Store(true)
	if err := s.SealSession(); err == nil {
		t.Fatalf("sealed with cursor %d below a head it could not reach", s.Cursor())
	}
	// Not sealed: a later NotifyAppend is not refused as sealed.
	if _, err := s.NotifyAppend(1, 2, bytes.Repeat([]byte{2}, 64)); err == ErrWalShipperSessionSealed {
		t.Fatal("a refused seal left the session sealed")
	}
}

// The barrier's eligibility after a successful seal is the sealed cut's:
// a write after the seal (not in the base, which finished before it) leaves
// a fully sent cut eligible even with no live frame in the session.
func TestWalShipperSealKeepsEligibilityAfterALaterWrite(t *testing.T) {
	primary := memorywal.NewStore(8, 64)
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
	cut, err := primary.Write(0, bytes.Repeat([]byte{1}, 64))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SealSession(); err != nil {
		t.Fatal(err)
	}
	if got := s.Cursor(); got != cut {
		t.Fatalf("seal cursor=%d, want the sealed cut %d", got, cut)
	}
	later, err := primary.Write(1, bytes.Repeat([]byte{2}, 64))
	if err != nil {
		t.Fatal(err)
	}
	_, live, eligible, cursor, head := s.ProbeBarrierEligibility()
	if !eligible {
		t.Fatalf("write %d after the seal vetoed the sent cut %d: cursor=%d head=%d liveTail=%t", later, cut, cursor, head, live)
	}
}

// skippingStore, once on, refuses a scan that starts at or below cursorAt
// (as an inclusive store does at an installed BASE) and, above it, skips its
// lower bound (as an exclusive store does). Off, it is the inclusive store.
type skippingStore struct {
	*memorywal.Store
	on       bool
	cursorAt uint64
}

func (r *skippingStore) ScanLBAs(fromLSN uint64, fn func(storage.RecoveryEntry) error) error {
	if !r.on {
		return r.Store.ScanLBAs(fromLSN, fn)
	}
	if fromLSN <= r.cursorAt {
		return storage.ErrWALRecycled
	}
	return r.Store.ScanLBAs(fromLSN+1, fn) // exclusive: LSN fromLSN itself is skipped
}

// The seal's resume from the first unsent LSN is accepted only if the scan
// starts there: a store that skips it leaves a gap, and the seal refuses
// without sending anything past the cursor.
func TestWalShipperSealResumeNeverSkipsTheNextLSN(t *testing.T) {
	inner := memorywal.NewStore(8, 64)
	if _, err := inner.Write(0, bytes.Repeat([]byte{1}, 64)); err != nil {
		t.Fatal(err)
	}
	primary := &skippingStore{Store: inner}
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
	sent := len(emit.Snapshot())
	cursor := s.Cursor()
	primary.on, primary.cursorAt = true, cursor
	for lba := uint32(1); lba < 3; lba++ {
		if _, err := inner.Write(lba, bytes.Repeat([]byte{byte(lba + 1)}, 64)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.SealSession(); err == nil {
		t.Fatalf("sealed although LSN %d was skipped by the store's scan (cursor now %d)", cursor+1, s.Cursor())
	}
	if got := s.Cursor(); got != cursor {
		t.Fatalf("cursor moved %d -> %d past an unsent LSN", cursor, got)
	}
	if got := len(emit.Snapshot()); got != sent {
		t.Fatalf("the refused seal sent %d records", got-sent)
	}
}

// inclusiveAboveStore refuses a scan that starts at or below baseAt (as the
// v3 store does at an installed BASE) and scans inclusively above it.
type inclusiveAboveStore struct {
	*memorywal.Store
	baseAt uint64
}

func (r *inclusiveAboveStore) ScanLBAs(fromLSN uint64, fn func(storage.RecoveryEntry) error) error {
	if fromLSN <= r.baseAt {
		return storage.ErrWALRecycled
	}
	return r.Store.ScanLBAs(fromLSN-1, fn)
}

// A write that lands in the store after the seal read the head is not in the
// sealed cut. Both seal passes ship up to that head and no further, so a
// failure to ship the later write does not refuse a fully sent cut.
func TestWalShipperSealStopsAtTheSampledHead(t *testing.T) {
	for _, tc := range []struct {
		name  string
		store func(*memorywal.Store) storage.LogicalStorage
	}{
		{"drain", func(m *memorywal.Store) storage.LogicalStorage { return m }},
		{"resume", func(m *memorywal.Store) storage.LogicalStorage { return &inclusiveAboveStore{Store: m} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inner := memorywal.NewStore(8, 64)
			head := &fixedHeadSource{}
			emit := newRecordingEmit()
			cfg := DefaultWalShipperConfig()
			cfg.IdleSleep = time.Hour
			s := NewWalShipperWithOptions("r1", head, tc.store(inner), emit.Func(), cfg)
			defer s.Stop()
			if err := s.StartSession(0); err != nil {
				t.Fatal(err)
			}
			if err := s.DrainBacklog(context.Background()); err != nil {
				t.Fatal(err)
			}
			cut, err := inner.Write(0, bytes.Repeat([]byte{1}, 64))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := inner.Write(1, bytes.Repeat([]byte{2}, 64)); err != nil {
				t.Fatal(err)
			}
			head.Set(cut)
			emit.mu.Lock()
			emit.failAt, emit.failWith = 2, errors.New("emit failed")
			emit.mu.Unlock()
			if err := s.SealSession(); err != nil {
				t.Fatalf("seal refused the fully sent cut %d: %v", cut, err)
			}
			if got := s.Cursor(); got != cut {
				t.Fatalf("seal cursor=%d, want the sampled head %d", got, cut)
			}
			if sent := emit.Snapshot(); len(sent) != 1 || sent[0].LSN != cut {
				t.Fatalf("seal sent %d records, want only LSN %d", len(sent), cut)
			}
		})
	}
}

// refusingBlockStore refuses a scan that starts at or below refuseAt once on
// (as the v3 store does at an installed BASE).
type refusingBlockStore struct {
	*storage.BlockStore
	on       bool
	refuseAt uint64
}

func (r *refusingBlockStore) ScanLBAs(fromLSN uint64, fn func(storage.RecoveryEntry) error) error {
	if r.on && fromLSN <= r.refuseAt {
		return storage.ErrWALRecycled
	}
	return r.BlockStore.ScanLBAs(fromLSN, fn)
}

// A state-convergence store (BlockStore) gives every entry of a scan the
// store's head LSN. The backlog drain, the seal's drain and its resume send
// every entry at that LSN, not only the first: otherwise the seal accepts a
// cut whose blocks the replica does not hold.
func TestWalShipperSendsEveryEntryAtTheFrontierLSN(t *testing.T) {
	const blocks = 3
	write := func(t *testing.T, store *storage.BlockStore) {
		for lba := uint32(0); lba < blocks; lba++ {
			if _, err := store.Write(lba, bytes.Repeat([]byte{byte(lba + 1)}, 64)); err != nil {
				t.Fatal(err)
			}
		}
	}
	sentEveryBlock := func(t *testing.T, store *storage.BlockStore, sent []emitRecord) {
		t.Helper()
		last := map[uint32][]byte{}
		for _, r := range sent {
			last[r.LBA] = r.Data
		}
		for lba := uint32(0); lba < blocks; lba++ {
			want, err := store.Read(lba)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(last[lba], want) {
				t.Fatalf("LBA %d was not sent; sent %d records for %d blocks", lba, len(sent), blocks)
			}
		}
	}
	cfg := DefaultWalShipperConfig()
	cfg.IdleSleep = time.Hour

	t.Run("backlog", func(t *testing.T) {
		store := storage.NewBlockStore(8, 64)
		write(t, store)
		emit := newRecordingEmit()
		s := NewWalShipperWithOptions("r1", HeadSourceFromStorage(store), store, emit.Func(), cfg)
		defer s.Stop()
		if err := s.StartSession(0); err != nil {
			t.Fatal(err)
		}
		if err := s.DrainBacklog(context.Background()); err != nil {
			t.Fatal(err)
		}
		sentEveryBlock(t, store, emit.Snapshot())
	})

	t.Run("seal", func(t *testing.T) {
		store := storage.NewBlockStore(8, 64)
		emit := newRecordingEmit()
		s := NewWalShipperWithOptions("r1", HeadSourceFromStorage(store), store, emit.Func(), cfg)
		defer s.Stop()
		if err := s.StartSession(0); err != nil {
			t.Fatal(err)
		}
		if err := s.DrainBacklog(context.Background()); err != nil {
			t.Fatal(err)
		}
		write(t, store)
		if err := s.SealSession(); err != nil {
			t.Fatalf("SealSession: %v", err)
		}
		sentEveryBlock(t, store, emit.Snapshot())
	})

	t.Run("resume", func(t *testing.T) {
		store := storage.NewBlockStore(8, 64)
		write(t, store)
		primary := &refusingBlockStore{BlockStore: store}
		head := &fixedHeadSource{}
		head.Set(blocks - 1)
		emit := newRecordingEmit()
		s := NewWalShipperWithOptions("r1", head, primary, emit.Func(), cfg)
		defer s.Stop()
		if err := s.StartSession(blocks - 1); err != nil {
			t.Fatal(err)
		}
		if err := s.DrainBacklog(context.Background()); err != nil {
			t.Fatal(err)
		}
		primary.on, primary.refuseAt = true, blocks-1
		head.Set(blocks)
		if err := s.SealSession(); err != nil {
			t.Fatalf("SealSession: %v", err)
		}
		sentEveryBlock(t, store, emit.Snapshot())
	})
}
