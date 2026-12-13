package transport

import (
	"bytes"
	"encoding/binary"
	"log"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// catchUpRig is a primary holding lsns 1..10 and a replica holding 1..5, on
// real file-backed WAL stores, the replica served by a listener whose epoch
// table [(1, 1)] is persisted at path.
type catchUpRig struct {
	primary, replica *storage.WALStore
	listener         *ReplicaListener
	theirs           *EpochTable
	path             string
}

func catchUpBlock(i int) []byte { return bytes.Repeat([]byte{byte(0x10 + i)}, 4096) }

func newCatchUpRig(t *testing.T) *catchUpRig {
	t.Helper()
	dir := t.TempDir()
	primary, err := storage.CreateWALStore(filepath.Join(dir, "p.wal"), 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = primary.Close() })
	primary.SetRecoveryRetentionLSNs(10)
	replica, err := storage.CreateWALStore(filepath.Join(dir, "r.wal"), 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = replica.Close() })
	for i := 1; i <= 10; i++ {
		lsn, err := primary.Write(uint32(i), catchUpBlock(i))
		if err != nil {
			t.Fatal(err)
		}
		if i <= 5 {
			if err := replica.ApplyEntry(uint32(i), catchUpBlock(i), lsn); err != nil {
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
	return &catchUpRig{primary: primary, replica: replica, listener: listener, theirs: theirs, path: path}
}

// interruptedCatchUp ships the catch-up from R+1 = 6 to the frontier 10 at
// epoch, waits until every entry has landed, and closes the connection
// before the final barrier (the primary dies); it returns the replica's end.
func (c *catchUpRig) interruptedCatchUp(t *testing.T, epoch uint64, sender []EpochRow) uint64 {
	t.Helper()
	conn, _, end := c.shipCatchUp(t, epoch, sender)
	_ = conn.Close() // the primary dies before the final barrier
	return end
}

// shipCatchUp ships the catch-up from R+1 = 6 to the frontier 10 at epoch,
// its lane start carrying the sender's rows as the production sender's does
// (nil = a sender without a table), and waits until every entry has landed
// with the primary's data; it returns the open connection, the session's
// lineage and the replica's end.
func (c *catchUpRig) shipCatchUp(t *testing.T, epoch uint64, sender []EpochRow) (net.Conn, RecoveryLineage, uint64) {
	t.Helper()
	lineage := RecoveryLineage{SessionID: 3, Epoch: epoch, EndpointVersion: 1, FrontierHint: 10}
	conn, err := net.Dial("tcp", c.listener.Addr())
	if err != nil {
		t.Fatal(err)
	}
	start := EncodeRecoveryLaneStart(lineage, 5)
	if sender != nil {
		start = EncodeRecoveryLaneStartWithRows(lineage, 5, sender)
	}
	if err := WriteMsg(conn, MsgRecoveryLaneStart, start); err != nil {
		t.Fatal(err)
	}
	for lsn := uint64(6); lsn <= 10; lsn++ {
		data, err := c.primary.Read(uint32(lsn))
		if err != nil {
			t.Fatal(err)
		}
		if err := WriteMsg(conn, MsgShipEntry, EncodeShipEntry(ShipEntry{Lineage: lineage, LBA: uint32(lsn), LSN: lsn, Data: data})); err != nil {
			t.Fatal(err)
		}
	}
	var end uint64
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if end, err = c.replica.Sync(); err == nil && end == 10 {
			break
		}
	}
	if end != 10 {
		t.Fatalf("the catch-up's entries did not all land: replica end %d, want 10", end)
	}
	for i := 6; i <= 10; i++ {
		got, err := c.replica.Read(uint32(i))
		if err != nil || !bytes.Equal(got, catchUpBlock(i)) {
			t.Fatalf("replica LBA %d after the catch-up: err=%v; want the primary's block", i, err)
		}
	}
	return conn, lineage, end
}

func (c *catchUpRig) reloaded(t *testing.T) *EpochTable {
	t.Helper()
	tb, err := LoadEpochTable(c.path, "v1")
	if err != nil {
		t.Fatal(err)
	}
	return tb
}

// A catch-up within the epoch the replica's table already ends in: every
// entry after the replica's end belongs to that epoch, so the history is
// known without the primary's final rows. The replica applies every entry up
// to the session's frontier, then the primary dies before the final barrier.
// The replica holds the primary's whole history and must stay a survivor:
// its table valid, naming that epoch at its end (an invalid table is never
// Ready, so no promotion would count it).
func TestACatchUpWithinTheTablesEpochSurvivesThePrimaryDyingBeforeTheFinalBarrier(t *testing.T) {
	c := newCatchUpRig(t)
	end := c.interruptedCatchUp(t, 1, []EpochRow{{Epoch: 1, FirstLSN: 1}})
	want := EpochRow{Epoch: 1, FirstLSN: 1}
	if tb := c.reloaded(t); tb.Invalid() || tb.LastDataRowAt(end) != want {
		t.Fatalf("replica holding the primary's whole epoch-1 history to %d after the primary died: table invalid=%t row=%v; want valid, row %v",
			end, tb.Invalid(), tb.LastDataRowAt(end), want)
	}
}

// A catch-up within the table's last epoch whose final barrier names another
// first LSN for that epoch: the replica's and the primary's lineage disagree
// for the epoch, so the replica cannot prove its table. It must not ack, and
// the table must end invalid (diverged), never left valid.
func TestACatchUpBarrierWithAnotherFirstLSNForTheEpochInvalidatesTheTable(t *testing.T) {
	c := newCatchUpRig(t)
	conn, lineage, end := c.shipCatchUp(t, 1, []EpochRow{{Epoch: 1, FirstLSN: 1}})
	defer conn.Close()
	req := append(EncodeLineage(lineage), EncodeEpochRows([]EpochRow{{Epoch: 1, FirstLSN: 3}})...)
	if err := WriteMsg(conn, MsgBarrierReq, req); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if typ, _, err := ReadMsg(conn); err == nil && typ == MsgBarrierResp {
		t.Fatal("a barrier naming another first LSN for the table's epoch was acknowledged")
	}
	if tb := c.reloaded(t); !tb.Invalid() {
		t.Fatalf("after a barrier naming epoch 1 at LSN 3 over the replica's (1, 1), to %d: table invalid=false row=%v; want invalid", end, tb.LastDataRowAt(end))
	}
}

// The lane start's rows are a snapshot. After the sender sent matching
// epoch-1 rows (frontier hint 10), the primary starts epoch 2 at LSN 11
// before its scan; the sender, feeding all available WAL, ships 6..11 and
// dies before the final barrier. The replica durably holds 11, an epoch-2
// entry: it must not reload a valid table naming epoch 1 at 11.
func TestAKeptCatchUpThatShipsAnEntryOfALaterEpochDoesNotLeaveAValidTable(t *testing.T) {
	c := newCatchUpRig(t)
	lineage := RecoveryLineage{SessionID: 3, Epoch: 1, EndpointVersion: 1, FrontierHint: 10}
	conn, err := net.Dial("tcp", c.listener.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := WriteMsg(conn, MsgRecoveryLaneStart, EncodeRecoveryLaneStartWithRows(lineage, 5, []EpochRow{{Epoch: 1, FirstLSN: 1}})); err != nil {
		t.Fatal(err)
	}
	// Epoch 2 starts at 11 on the primary before the scan.
	primaryTable, _ := LoadEpochTable("", "v1")
	if err := primaryTable.Replace([]EpochRow{{Epoch: 1, FirstLSN: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := primaryTable.Note(2, 11); err != nil {
		t.Fatal(err)
	}
	if lsn, err := c.primary.Write(11, catchUpBlock(11)); err != nil || lsn != 11 {
		t.Fatalf("primary write at epoch 2: lsn %d, err %v; want 11", lsn, err)
	}
	if _, err := c.primary.Sync(); err != nil {
		t.Fatal(err)
	}
	// The scan feeds everything available: 6..11.
	if err := storage.ScanFrom(c.primary, 6, func(e storage.RecoveryEntry) error {
		return WriteMsg(conn, MsgShipEntry, EncodeShipEntry(ShipEntry{Lineage: lineage, LBA: e.LBA, LSN: e.LSN, Data: e.Data}))
	}); err != nil {
		t.Fatal(err)
	}
	var end uint64
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if end, err = c.replica.Sync(); err == nil && end >= 11 {
			break
		}
	}
	_ = conn.Close() // the sender dies before the final barrier
	tb := c.reloaded(t)
	if end >= 11 && !tb.Invalid() && tb.LastDataRowAt(end) == (EpochRow{Epoch: 1, FirstLSN: 1}) {
		t.Fatalf("the replica holds %d (11 is an epoch-2 entry) and reloads a valid table naming epoch 1 there: row %v", end, tb.LastDataRowAt(end))
	}
	t.Logf("replica end %d, table invalid=%t row=%v", end, tb.Invalid(), tb.LastDataRowAt(end))
}

// The crossing twin: a catch-up at an epoch above the table's last row may
// ship entries of an epoch the table cannot name, so it invalidates the table
// at its start; interrupted before the final barrier, the table stays invalid
// (fail closed). This is the case the in-epoch rule does not cover: the
// replica is not a survivor until a later recovery completes.
// The replica names the crossing in one line, so a stall from this case can
// be told apart from any other.
func TestACatchUpCrossingIntoANewEpochStaysInvalidWhenInterrupted(t *testing.T) {
	logs := captureLog(t)
	c := newCatchUpRig(t)
	end := c.interruptedCatchUp(t, 2, []EpochRow{{Epoch: 1, FirstLSN: 1}, {Epoch: 2, FirstLSN: 6}})
	if tb := c.reloaded(t); !tb.Invalid() || tb.LastDataRowAt(end) != (EpochRow{}) {
		t.Fatalf("an interrupted crossing catch-up to %d: table invalid=%t row=%v; want invalid, no last data row", end, tb.Invalid(), tb.LastDataRowAt(end))
	}
	const want = "replica: catch-up start invalidates the epoch table (session epoch crosses): session epoch 2, table last row {1 1}, sender last row {2 6}, after lsn 5"
	if got := logs(); !strings.Contains(got, want) {
		t.Fatalf("the replica's log lacks the crossing line %q:\n%s", want, got)
	}
}

// captureLog sends the standard logger to a buffer for the test and returns
// a reader of what was logged.
func captureLog(t *testing.T) func() string {
	t.Helper()
	var mu sync.Mutex
	var buf bytes.Buffer
	prev := log.Writer()
	log.SetOutput(writerFunc(func(p []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return buf.Write(p)
	}))
	t.Cleanup(func() { log.SetOutput(prev) })
	return func() string {
		mu.Lock()
		defer mu.Unlock()
		return buf.String()
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// The lane start's rows are an optional trailer, both ways: a lane start
// with rows read by the older rule (lineage from the first 32 bytes, the
// start LSN from bytes 32-40, the rest ignored) gives the same lineage and
// LSN as the 40-byte one; and a 40-byte lane start from an older sender into
// this replica, at the table's own epoch, proves nothing and invalidates.
func TestTheLaneStartRowsAreAnOptionalTrailer(t *testing.T) {
	lineage := RecoveryLineage{SessionID: 3, Epoch: 1, EndpointVersion: 1, FrontierHint: 10}
	old := EncodeRecoveryLaneStart(lineage, 5)
	withRows := EncodeRecoveryLaneStartWithRows(lineage, 5, []EpochRow{{Epoch: 1, FirstLSN: 1}})
	if len(old) != 40 || len(withRows) <= 40 || !bytes.Equal(withRows[:40], old) {
		t.Fatalf("lane start: %d bytes, with rows %d bytes; want the 40-byte start as the prefix", len(old), len(withRows))
	}
	want, _ := DecodeLineage(old)
	got, err := DecodeLineage(withRows)
	if err != nil || got != want || binary.BigEndian.Uint64(withRows[32:40]) != 5 {
		t.Fatalf("the older rule reads lineage %+v (err %v) and start %d; want %+v and 5", got, err, binary.BigEndian.Uint64(withRows[32:40]), want)
	}

	c := newCatchUpRig(t)
	end := c.interruptedCatchUp(t, 1, nil)
	if tb := c.reloaded(t); !tb.Invalid() {
		t.Fatalf("a 40-byte lane start at the table's epoch, to %d: table valid, row %v; want invalid", end, tb.LastDataRowAt(end))
	}
}

// A catch-up whose session carries the table's last epoch but whose sender's
// table already holds a later row (epoch 2 from LSN 6): the shipped range
// crosses into epoch 2 although the session epoch does not say so. The lane
// start's rows show it, so the table is invalidated before the first entry;
// interrupted before the final barrier, it stays invalid. A lane start
// without rows (a sender without a table) proves nothing and invalidates
// too.
func TestACatchUpWhoseSenderHoldsALaterRowInvalidatesAtItsStart(t *testing.T) {
	for _, tc := range []struct {
		name   string
		sender []EpochRow
	}{
		{"sender row epoch 2 at 6", []EpochRow{{Epoch: 1, FirstLSN: 1}, {Epoch: 2, FirstLSN: 6}}},
		{"sender row epoch 1 at 3", []EpochRow{{Epoch: 1, FirstLSN: 3}}},
		{"no rows sent", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCatchUpRig(t)
			end := c.interruptedCatchUp(t, 1, tc.sender)
			if tb := c.reloaded(t); !tb.Invalid() {
				t.Fatalf("an interrupted epoch-1 catch-up from a sender with rows %v, to %d: table valid, row %v; want invalid", tc.sender, end, tb.LastDataRowAt(end))
			}
		})
	}
}

// A completed catch-up, through the production executor, leaves the table
// valid and naming the primary's row at the frontier: within the table's
// epoch (the table is kept) and crossing into a new one (the table is
// replaced by the primary's rows at the final barrier).
func TestACompletedCatchUpLeavesTheTableValid(t *testing.T) {
	for _, tc := range []struct {
		name  string
		epoch uint64
		rows  []EpochRow
		want  EpochRow
	}{
		{"within epoch 1", 1, []EpochRow{{Epoch: 1, FirstLSN: 1}}, EpochRow{Epoch: 1, FirstLSN: 1}},
		{"crossing into epoch 2", 2, []EpochRow{{Epoch: 1, FirstLSN: 1}, {Epoch: 2, FirstLSN: 6}}, EpochRow{Epoch: 2, FirstLSN: 6}},
		{"session epoch 1, sender already in epoch 2", 1, []EpochRow{{Epoch: 1, FirstLSN: 1}, {Epoch: 2, FirstLSN: 6}}, EpochRow{Epoch: 2, FirstLSN: 6}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCatchUpRig(t)
			own, _ := LoadEpochTable("", "v1")
			if err := own.Replace(tc.rows); err != nil {
				t.Fatal(err)
			}
			exec := NewBlockExecutor(c.primary, c.listener.Addr())
			exec.SetEpochTable(own)
			closeCh := make(chan adapter.SessionCloseResult, 1)
			exec.SetOnSessionClose(func(r adapter.SessionCloseResult) { closeCh <- r })
			if err := exec.StartCatchUp("r1", 3, tc.epoch, 1, 6, 10); err != nil {
				t.Fatal(err)
			}
			select {
			case r := <-closeCh:
				if !r.Success {
					t.Fatalf("catch-up failed: %+v", r)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("catch-up did not close")
			}
			end, err := c.replica.Sync()
			if err != nil {
				t.Fatal(err)
			}
			if end != 10 {
				t.Fatalf("replica end %d after the catch-up, want 10", end)
			}
			if tb := c.reloaded(t); tb.Invalid() || tb.LastDataRowAt(end) != tc.want {
				t.Fatalf("after a completed catch-up to %d: table invalid=%t row=%v; want valid, row %v", end, tb.Invalid(), tb.LastDataRowAt(end), tc.want)
			}
		})
	}
}
