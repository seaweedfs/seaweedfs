package transport

import (
	"bytes"
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/storage/memorywal"
)

// scanCounter counts the reads of the log.
type scanCounter struct {
	*memorywal.Store
	scans int
	fail  error // what a read ends with, if it is set
}

func (s *scanCounter) ScanLBAs(fromLSN uint64, fn func(storage.RecoveryEntry) error) error {
	s.scans++
	if s.fail != nil {
		return s.fail
	}
	return s.Store.ScanLBAs(fromLSN, fn)
}

// liveBytes is what the write at lsn holds.
func liveBytes(lsn uint64) []byte { return bytes.Repeat([]byte{byte(lsn)}, 64) }

// liveShipper is a steady shipper whose store holds n writes that it was not
// told of yet. Its timer never fires.
func liveShipper(t *testing.T, n uint64) (*WalShipper, *scanCounter, *recordingEmit) {
	t.Helper()
	store := &scanCounter{Store: memorywal.NewStore(64, 64)}
	emit := newRecordingEmit()
	s := NewWalShipperWithOptions("r1", HeadSourceFromStorage(store), store, emit.Func(), WalShipperConfig{IdleSleep: time.Hour})
	t.Cleanup(s.Stop)
	if err := s.Activate(0); err != nil {
		t.Fatal(err)
	}
	for lsn := uint64(1); lsn <= n; lsn++ {
		if got, err := store.Write(uint32(lsn), liveBytes(lsn)); err != nil || got != lsn {
			t.Fatalf("write %d: lsn %d, %v", lsn, got, err)
		}
	}
	return s, store, emit
}

// Writes that are in flight together are all in the log before the first of
// them is offered. Each is sent from the bytes it comes with. The log is not
// read for them, nor for one that is offered again.
func TestWalShipper_WritesInFlightAreSentWithoutReadingTheLog(t *testing.T) {
	const n = 32
	s, store, emit := liveShipper(t, n)
	var want []uint64
	for lsn := uint64(1); lsn <= n; lsn++ {
		if wrote, err := s.NotifyAppend(uint32(lsn), lsn, liveBytes(lsn)); err != nil || !wrote {
			t.Fatalf("write %d: sent %v, %v", lsn, wrote, err)
		}
		if wrote, err := s.NotifyAppend(uint32(lsn), lsn, liveBytes(lsn)); err != nil || wrote {
			t.Fatalf("write %d again: sent %v, %v", lsn, wrote, err)
		}
		want = append(want, lsn)
	}
	for _, r := range emit.Snapshot() {
		if !bytes.Equal(r.Data, liveBytes(r.LSN)) || uint64(r.LBA) != r.LSN {
			t.Fatalf("lsn %d was sent with the bytes %x for block %d", r.LSN, r.Data[0], r.LBA)
		}
	}
	if got := emittedLSNs(emit); !slices.Equal(got, want) || store.scans != 0 {
		t.Fatalf("sent %v, with %d reads of the log; want 1 to %d, and none", got, store.scans, n)
	}
}

// In a session's backlog the log is read, in order, also for the entry that
// is offered: a live frame says that the replica has reached the tail.
func TestWalShipper_ABacklogIsSentFromTheLog(t *testing.T) {
	s, store, emit := liveShipper(t, 3)
	if err := s.StartSession(0); err != nil {
		t.Fatal(err)
	}
	if _, err := s.NotifyAppend(1, 1, liveBytes(1)); err != nil {
		t.Fatal(err)
	}
	_, live, _, _, _ := s.ProbeBarrierEligibility()
	if got := emittedLSNs(emit); !slices.Equal(got, []uint64{1, 2, 3}) || store.scans != 1 || live {
		t.Fatalf("sent %v with %d reads of the log, live tail %v; want 1 to 3 with one, and none", got, store.scans, live)
	}
}
