package transport

import (
	"bytes"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A catch-up within the epoch the replica's table already ends in: every
// entry after the replica's end belongs to that epoch, so the history is
// known without the primary's final rows. The replica applies every entry up
// to the session's frontier, then the primary dies before the final barrier.
// The replica holds the primary's whole history and must stay a survivor:
// its table valid, naming that epoch at its end (it reported TableInvalid,
// LastDataEpoch 0, and was never Ready, so no promotion counted it). Real
// file-backed WAL stores on both ends.
func TestACatchUpWithinTheTablesEpochSurvivesThePrimaryDyingBeforeTheFinalBarrier(t *testing.T) {
	const blockSize = 4096
	dir := t.TempDir()
	primary, err := storage.CreateWALStore(filepath.Join(dir, "p.wal"), 64, blockSize)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = primary.Close() })
	replica, err := storage.CreateWALStore(filepath.Join(dir, "r.wal"), 64, blockSize)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = replica.Close() })

	// Epoch 1 throughout: the primary writes 1..10, the replica holds 1..5.
	block := func(i int) []byte { return bytes.Repeat([]byte{byte(0x10 + i)}, blockSize) }
	for i := 1; i <= 10; i++ {
		lsn, err := primary.Write(uint32(i), block(i))
		if err != nil {
			t.Fatal(err)
		}
		if i <= 5 {
			if err := replica.ApplyEntry(uint32(i), block(i), lsn); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := primary.Sync(); err != nil {
		t.Fatal(err)
	}
	if _, err := replica.Sync(); err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(dir, "v1.epoch-table")
	theirs, err := LoadEpochTable(path, "v1")
	if err != nil {
		t.Fatal(err)
	}
	if err := theirs.Replace([]EpochRow{{Epoch: 1, FirstLSN: 1}}); err != nil {
		t.Fatal(err)
	}
	listener, err := NewReplicaListener("127.0.0.1:0", replica)
	if err != nil {
		t.Fatal(err)
	}
	listener.SetEpochTable(theirs)
	listener.Serve()
	t.Cleanup(func() { listener.Stop() })

	// The catch-up at the table's epoch, from R+1 = 6 to the frontier 10.
	lineage := RecoveryLineage{SessionID: 3, Epoch: 1, EndpointVersion: 1, FrontierHint: 10}
	conn, err := net.Dial("tcp", listener.Addr())
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteMsg(conn, MsgRecoveryLaneStart, EncodeRecoveryLaneStart(lineage, 5)); err != nil {
		t.Fatal(err)
	}
	for lsn := uint64(6); lsn <= 10; lsn++ {
		data, err := primary.Read(uint32(lsn))
		if err != nil {
			t.Fatal(err)
		}
		if err := WriteMsg(conn, MsgShipEntry, EncodeShipEntry(ShipEntry{Lineage: lineage, LBA: uint32(lsn), LSN: lsn, Data: data})); err != nil {
			t.Fatal(err)
		}
	}
	var end uint64
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if end, err = replica.Sync(); err == nil && end == 10 {
			break
		}
	}
	if end != 10 {
		t.Fatalf("the catch-up's entries did not all land: replica end %d, want 10", end)
	}
	_ = conn.Close() // the primary dies before the final barrier

	for i := 6; i <= 10; i++ {
		got, err := replica.Read(uint32(i))
		if err != nil || !bytes.Equal(got, block(i)) {
			t.Fatalf("replica LBA %d after the catch-up: err=%v; want the primary's block", i, err)
		}
	}
	want := EpochRow{Epoch: 1, FirstLSN: 1}
	reloaded, err := LoadEpochTable(path, "v1")
	if err != nil {
		t.Fatal(err)
	}
	if reloaded.Invalid() || reloaded.LastDataRowAt(end) != want {
		t.Fatalf("replica holding the primary's whole epoch-1 history to %d after the primary died: table invalid=%t row=%v; want valid, row %v (an invalid table is never Ready, so no promotion counts this survivor)",
			end, reloaded.Invalid(), reloaded.LastDataRowAt(end), want)
	}
}
