package transport

import (
	"errors"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/storage/logonly"
	"github.com/seaweedfs/seaweed-block/core/storage/memorywal"
)

// POC (throwaway): today's replica listener over a log-only store, fed by
// the production executor's Ship and Barrier. The barrier's achieved LSN
// is the log-only store's durable end, a trim through it keeps the
// listener serving, and a trim past the durable end is refused.
func TestLogOnlyReceiverUnderTheProductionListener(t *testing.T) {
	store, err := logonly.Open(t.TempDir(), logonly.Options{Anchor: 0, NumBlocks: 64, BlockSize: 4096, SegmentBytes: 64 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	listener, err := NewReplicaListener("127.0.0.1:0", store)
	if err != nil {
		t.Fatal(err)
	}
	listener.Serve()
	defer listener.Stop()

	primary := memorywal.NewStore(64, 4096)
	e := NewBlockExecutor(primary, listener.Addr())
	defer e.Stop()
	lineage := shipTestLineage()
	if err := e.registerShipSessionForTest(lineage); err != nil {
		t.Fatal(err)
	}
	ship := func(n int) uint64 {
		t.Helper()
		var lsn uint64
		for i := 0; i < n; i++ {
			data := make([]byte, 4096)
			data[0] = byte(i)
			l, err := primary.Write(uint32(i%64), data)
			if err != nil {
				t.Fatal(err)
			}
			if err := e.Ship("r1", lineage, uint32(i%64), l, data); err != nil {
				t.Fatalf("ship %d: %v", l, err)
			}
			lsn = l
		}
		return lsn
	}

	last := ship(40)
	ack, err := e.Barrier("r1", lineage, last)
	if err != nil {
		t.Fatal(err)
	}
	if R, _, H := store.Boundaries(); ack.AchievedLSN != last || R != last || H != last {
		t.Fatalf("barrier achieved %d, store R=%d H=%d, want %d", ack.AchievedLSN, R, H, last)
	}
	if err := store.TrimThrough(last + 1); !errors.Is(err, logonly.ErrTrimBeyondDurable) {
		t.Fatalf("trim past the durable end: %v", err)
	}
	before := store.DiskBytes()
	if err := store.TrimThrough(last - 5); err != nil {
		t.Fatal(err)
	}
	if store.DiskBytes() >= before {
		t.Fatalf("trim freed nothing: %d -> %d bytes", before, store.DiskBytes())
	}

	last = ship(30)
	ack, err = e.Barrier("r1", lineage, last)
	if err != nil {
		t.Fatal(err)
	}
	if R, S, _ := store.Boundaries(); ack.AchievedLSN != last || R != last || S <= 1 {
		t.Fatalf("after trim: achieved %d, R=%d S=%d, want %d with S above 1", ack.AchievedLSN, R, S, last)
	}
}

// POC: a receiver that joins at P (everything through P is durable
// elsewhere) is brought to the primary's head by the production catch-up,
// started as the engine starts it, at the receiver's durable end + 1
// (P+1). Entries at or below P are never shipped to it, and its scan
// refuses them. (Steady Ship alone does not join at P: the shipper drains
// from its own cursor, entry 1, which the receiver refuses.)
func TestLogOnlyReceiverJoinsAtPThroughCatchUp(t *testing.T) {
	primary := memorywal.NewStore(64, 4096)
	const p = 25
	var head uint64
	for i := 0; i < p+10; i++ {
		data := make([]byte, 4096)
		data[0] = byte(i)
		l, err := primary.Write(uint32(i%64), data)
		if err != nil {
			t.Fatal(err)
		}
		head = l
	}
	store, err := logonly.Open(t.TempDir(), logonly.Options{Anchor: p, NumBlocks: 64, BlockSize: 4096})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	listener, err := NewReplicaListener("127.0.0.1:0", store)
	if err != nil {
		t.Fatal(err)
	}
	listener.Serve()
	defer listener.Stop()
	e := NewBlockExecutor(primary, listener.Addr())
	defer e.Stop()
	closeCh := make(chan adapter.SessionCloseResult, 1)
	e.SetOnSessionClose(func(r adapter.SessionCloseResult) { closeCh <- r })
	R0, _, _ := store.Boundaries()
	if err := e.StartCatchUp("r1", 1, 1, 1, R0+1, head); err != nil {
		t.Fatal(err)
	}
	var r adapter.SessionCloseResult
	select {
	case r = <-closeCh:
	case <-time.After(10 * time.Second):
		t.Fatal("catch-up did not close")
	}
	if !r.Success || r.AchievedLSN != head {
		t.Fatalf("catch-up: success=%v achieved=%d reason=%q, want %d", r.Success, r.AchievedLSN, r.FailReason, head)
	}
	R, S, H := store.Boundaries()
	if R != head || S != p+1 || H != head {
		t.Fatalf("R=%d S=%d H=%d; want R=H=%d S=%d", R, S, H, head, p+1)
	}
	if err := store.ScanLBAs(p, func(storage.RecoveryEntry) error { return nil }); !errors.Is(err, storage.ErrWALRecycled) {
		t.Fatalf("scan at P: %v", err)
	}
}
