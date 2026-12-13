package replication

import (
	"bytes"
	"context"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/transport"
)

// epochStartVolume is a primary volume (no peers) whose store holds lsns
// 1..n, LBA 0 written with lba0 unless it is nil, with the epoch table rows.
func epochStartVolume(t *testing.T, n int, lba0 []byte, rows []transport.EpochRow) (*ReplicationVolume, *storage.BlockStore) {
	t.Helper()
	const blockSize = 4096
	store := storage.NewBlockStore(64, blockSize)
	for i := 0; i < n; i++ {
		lba, data := uint32(i+1), bytes.Repeat([]byte{0xA0 + byte(i)}, blockSize)
		if i == 0 && lba0 != nil {
			lba, data = 0, lba0
		}
		if _, err := store.Write(lba, data); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.Sync(); err != nil {
		t.Fatal(err)
	}
	table, _ := transport.LoadEpochTable("", "vol-epoch-start")
	if err := table.Replace(rows); err != nil {
		t.Fatal(err)
	}
	v := NewReplicationVolume("vol-epoch-start", store)
	v.SetEpochTable(table)
	t.Cleanup(func() { _ = v.Close() })
	if err := v.RebaseShipToStore(); err != nil {
		t.Fatal(err)
	}
	return v, store
}

// After a promotion the epoch's row is reserved at the next LSN with no
// entry: the start entry takes that LSN and rewrites LBA 0 with its own
// bytes; a second call for the same epoch writes nothing; every Sync covers
// the entry.
func TestWriteEpochStartRewritesLBA0AtTheReservedRow(t *testing.T) {
	lba0 := bytes.Repeat([]byte{0x5a}, 4096)
	v, store := epochStartVolume(t, 3, lba0, []transport.EpochRow{{Epoch: 1, FirstLSN: 1}, {Epoch: 2, FirstLSN: 4}})
	lsn, err := v.WriteEpochStart(context.Background(), 2)
	if err != nil || lsn != 4 {
		t.Fatalf("WriteEpochStart = %d, %v; want lsn 4 (the epoch's reserved row)", lsn, err)
	}
	if got, _ := store.Read(0); !bytes.Equal(got, lba0) {
		t.Fatalf("LBA 0 changed by the start entry (first byte %#x, want %#x)", got[0], lba0[0])
	}
	if _, _, h := store.Boundaries(); h != 4 {
		t.Fatalf("store head %d; want 4", h)
	}
	if again, err := v.WriteEpochStart(context.Background(), 2); err != nil || again != 0 {
		t.Fatalf("second WriteEpochStart = %d, %v; want nothing written", again, err)
	}
	v.mu.Lock()
	floor := v.epochStartLSN
	v.mu.Unlock()
	if floor != 4 {
		t.Fatalf("Sync floor %d; want 4", floor)
	}
}

// An empty store (a volume's creation) inherits nothing: nothing is
// written, and no Sync floor is set, even with the epoch's row reserved at
// LSN 1 (the first guest write takes it).
func TestWriteEpochStartOnAnEmptyStoreWritesNothing(t *testing.T) {
	v, store := epochStartVolume(t, 0, nil, []transport.EpochRow{{Epoch: 1, FirstLSN: 1}})
	lsn, err := v.WriteEpochStart(context.Background(), 1)
	if err != nil || lsn != 0 {
		t.Fatalf("WriteEpochStart = %d, %v; want nothing written on an empty store", lsn, err)
	}
	if _, _, h := store.Boundaries(); h != 0 {
		t.Fatalf("store head %d; want 0", h)
	}
	v.mu.Lock()
	floor := v.epochStartLSN
	v.mu.Unlock()
	if floor != 0 {
		t.Fatalf("Sync floor %d; want 0", floor)
	}
}

// LBA 0 never written: the start entry writes zeros and LBA 0 still reads
// zeros. (The store has no trim; a trimmed block is one that reads zeros.)
func TestWriteEpochStartOnANeverWrittenLBA0WritesZeros(t *testing.T) {
	v, store := epochStartVolume(t, 2, nil, []transport.EpochRow{{Epoch: 1, FirstLSN: 1}, {Epoch: 3, FirstLSN: 3}})
	lsn, err := v.WriteEpochStart(context.Background(), 3)
	if err != nil || lsn != 3 {
		t.Fatalf("WriteEpochStart = %d, %v; want lsn 3", lsn, err)
	}
	if got, _ := store.Read(0); !bytes.Equal(got, make([]byte, 4096)) {
		t.Fatalf("LBA 0 is not zeros after the start entry")
	}
}

// A restart into the same epoch after it wrote: the epoch's row is at or
// below the durable end, so nothing is written, but that entry is the Sync
// floor (a Sync still has to cover it on K replicas).
func TestWriteEpochStartAfterARestartWithAnEntryOfTheEpoch(t *testing.T) {
	v, store := epochStartVolume(t, 4, nil, []transport.EpochRow{{Epoch: 1, FirstLSN: 1}, {Epoch: 2, FirstLSN: 3}})
	lsn, err := v.WriteEpochStart(context.Background(), 2)
	if err != nil || lsn != 0 {
		t.Fatalf("WriteEpochStart = %d, %v; want nothing written", lsn, err)
	}
	if _, _, h := store.Boundaries(); h != 4 {
		t.Fatalf("store head %d; want 4 (nothing written)", h)
	}
	v.mu.Lock()
	floor := v.epochStartLSN
	v.mu.Unlock()
	if floor != 3 {
		t.Fatalf("Sync floor %d; want 3 (the epoch's first entry)", floor)
	}
}

// The restart twin of a crash between the row and its entry: the row is
// durable above the recovered end and no entry exists. The entry is written
// at the reserved LSN; if the next LSN is not the reserved one, the
// admission is refused instead of serving inherited entries alone.
func TestWriteEpochStartCompletesOrRefusesAReservedRow(t *testing.T) {
	v, _ := epochStartVolume(t, 3, nil, []transport.EpochRow{{Epoch: 1, FirstLSN: 1}, {Epoch: 2, FirstLSN: 4}})
	if lsn, err := v.WriteEpochStart(context.Background(), 2); err != nil || lsn != 4 {
		t.Fatalf("WriteEpochStart = %d, %v; want lsn 4 at the reserved row", lsn, err)
	}
	w, _ := epochStartVolume(t, 3, nil, []transport.EpochRow{{Epoch: 1, FirstLSN: 1}, {Epoch: 2, FirstLSN: 9}})
	if lsn, err := w.WriteEpochStart(context.Background(), 2); err == nil {
		t.Fatalf("WriteEpochStart = %d with the row reserved at 9 and the next lsn 4; want a refusal", lsn)
	}
}
