package replication

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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

// A store with no entry at all (a volume's creation) inherits nothing:
// nothing is written, and no Sync floor is set, even with the epoch's row
// reserved at LSN 1 (the first guest write takes it).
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

// An entry written but not yet synced is inherited too (a later Sync could
// acknowledge it): the store is not empty, so the start entry is written.
// (A guard: WriteEpochStart syncs the store first, so a durable-end test
// would see this entry as well.)
func TestWriteEpochStartAfterAnUnsyncedEntryWrites(t *testing.T) {
	v, store := epochStartVolume(t, 0, nil, []transport.EpochRow{{Epoch: 1, FirstLSN: 1}, {Epoch: 2, FirstLSN: 2}})
	data := bytes.Repeat([]byte{0x77}, 4096)
	first, err := store.Write(5, data)
	if err != nil {
		t.Fatal(err)
	}
	if err := v.Observe(context.Background(), 5, first, data); err != nil { // as every guest write is
		t.Fatal(err)
	}
	lsn, err := v.WriteEpochStart(context.Background(), 2)
	if err != nil || lsn != 2 {
		t.Fatalf("WriteEpochStart = %d, %v; want lsn 2 after an unsynced entry", lsn, err)
	}
}

// The checkpoint stays below the epoch-start entry while it is not
// acknowledged, through any number of flushes: a survivor that attaches
// after a flush finds the entry in the WAL. Once the entry can be acknowledged (here:
// the acknowledgement rule needs no peer), the volume's own barrier releases
// the hold with no guest Sync.
func TestWriteEpochStartHoldsTheCheckpointUntilAcknowledged(t *testing.T) {
	store, err := storage.CreateWALStore(filepath.Join(t.TempDir(), "p.wal"), 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	for i := 1; i <= 3; i++ {
		if _, err := store.Write(uint32(i), bytes.Repeat([]byte{byte(i)}, 4096)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.Sync(); err != nil {
		t.Fatal(err)
	}
	table, _ := transport.LoadEpochTable("", "vol-epoch-hold")
	if err := table.Replace([]transport.EpochRow{{Epoch: 1, FirstLSN: 1}, {Epoch: 2, FirstLSN: 4}}); err != nil {
		t.Fatal(err)
	}
	v := NewReplicationVolume("vol-epoch-hold", store)
	v.SetDurabilityMode(DurabilitySyncQuorum) // with no peer, nothing is acknowledged
	v.SetEpochTable(table)
	t.Cleanup(func() { _ = v.Close() })
	if err := v.RebaseShipToStore(); err != nil {
		t.Fatal(err)
	}
	lsn, err := v.WriteEpochStart(context.Background(), 2)
	if err != nil || lsn != 4 {
		t.Fatalf("WriteEpochStart = %d, %v; want lsn 4", lsn, err)
	}
	// The flusher checkpoints the inherited entries, and never the entry
	// while it is unacknowledged.
	deadline := time.Now().Add(10 * time.Second)
	for store.CheckpointLSN() < lsn-1 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if cp := store.CheckpointLSN(); cp < lsn-1 {
		t.Fatalf("checkpoint %d: the flusher did not reach the inherited entries below %d in 10s", cp, lsn)
	}
	for end := time.Now().Add(time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if cp := store.CheckpointLSN(); cp >= lsn {
			t.Fatalf("checkpoint %d reached the unacknowledged epoch-start entry %d", cp, lsn)
		}
	}
	// The entry becomes acknowledgeable; no guest Sync is issued.
	v.SetDurabilityMode(DurabilityBestEffort)
	deadline = time.Now().Add(10 * time.Second)
	for store.CheckpointLSN() < lsn && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if cp := store.CheckpointLSN(); cp < lsn {
		t.Fatalf("checkpoint %d still below the acknowledged epoch-start entry %d", cp, lsn)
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
	w, wstore := epochStartVolume(t, 3, nil, []transport.EpochRow{{Epoch: 1, FirstLSN: 1}, {Epoch: 2, FirstLSN: 9}})
	if lsn, err := w.WriteEpochStart(context.Background(), 2); err == nil {
		t.Fatalf("WriteEpochStart = %d with the row reserved at 9 and the next lsn 4; want a refusal", lsn)
	}
	// The refusal comes before anything is written: no entry, the ship order
	// unmoved.
	if _, _, h := wstore.Boundaries(); h != 3 {
		t.Fatalf("store head %d after the refusal; want 3 (nothing appended)", h)
	}
	if n := wstore.NextLSN(); n != 4 {
		t.Fatalf("next lsn %d after the refusal; want 4", n)
	}
}

// readRacer is a store whose Read of LBA 0 lets a guest write to LBA 0 land
// (once) between that read and whatever follows it.
type readRacer struct {
	*storage.BlockStore
	guest   []byte
	fired   bool
	observe func(lsn uint64, data []byte) // the backend observes every guest write
}

func (r *readRacer) Read(lba uint32) ([]byte, error) {
	data, err := r.BlockStore.Read(lba)
	if lba == 0 && r.guest != nil && !r.fired {
		r.fired = true
		lsn, werr := r.BlockStore.Write(0, r.guest)
		if werr != nil {
			return nil, werr
		}
		if r.observe != nil {
			r.observe(lsn, r.guest)
		}
	}
	return data, err
}

// A guest write to LBA 0 racing the epoch-start entry on a serving primary
// (a fencing round that continues it at the next epoch) must survive: the
// entry is one atomic store step, not a read followed by a write.
func TestTheEpochStartEntryKeepsARacingGuestWrite(t *testing.T) {
	store := &readRacer{BlockStore: storage.NewBlockStore(64, 4096), guest: bytes.Repeat([]byte{0x9e}, 4096)}
	for i := 0; i < 3; i++ {
		if _, err := store.BlockStore.Write(uint32(i), bytes.Repeat([]byte{byte(0xa0 + i)}, 4096)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.Sync(); err != nil {
		t.Fatal(err)
	}
	table, _ := transport.LoadEpochTable("", "vol-epoch-race")
	if err := table.Replace([]transport.EpochRow{{Epoch: 1, FirstLSN: 1}, {Epoch: 2, FirstLSN: 4}}); err != nil {
		t.Fatal(err)
	}
	v := NewReplicationVolume("vol-epoch-race", store)
	v.SetEpochTable(table)
	t.Cleanup(func() { _ = v.Close() })
	store.observe = func(lsn uint64, data []byte) { _ = v.Observe(context.Background(), 0, lsn, data) }
	if err := v.RebaseShipToStore(); err != nil {
		t.Fatal(err)
	}
	if _, err := v.WriteEpochStart(context.Background(), 2); err != nil && !store.fired {
		t.Fatalf("WriteEpochStart: %v", err)
	}
	got, _ := store.BlockStore.Read(0)
	if store.fired && !bytes.Equal(got, store.guest) {
		t.Fatalf("the guest write to LBA 0 that landed between the epoch start's read and its append was overwritten (LBA 0 reads %#x, want %#x)", got[0], store.guest[0])
	}
}

// holdRecorder is a store with checkpoint holds (a set, as the WALStore's)
// that can be read back: hold is the effective one, the smallest.
type holdRecorder struct {
	*storage.BlockStore
	mu          sync.Mutex
	holds       []uint64
	hold        atomic.Uint64
	failRewrite bool
}

func (h *holdRecorder) HoldCheckpointBelow(lsn uint64) uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.holds = append(h.holds, lsn)
	h.publish()
	return 0
}

func (h *holdRecorder) ReleaseCheckpointHold(lsn uint64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	kept := h.holds[:0]
	for _, x := range h.holds {
		if x > lsn {
			kept = append(kept, x)
		}
	}
	removed := len(kept) != len(h.holds)
	h.holds = kept
	h.publish()
	return removed
}

func (h *holdRecorder) CancelCheckpointHold(lsn uint64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for i, x := range h.holds {
		if x == lsn {
			h.holds = append(h.holds[:i], h.holds[i+1:]...)
			h.publish()
			return true
		}
	}
	return false
}

// RewriteBlock fails when failRewrite is set (an epoch start whose append
// is refused), otherwise it is the BlockStore's.
func (h *holdRecorder) RewriteBlock(ctx context.Context, lba uint32, expect uint64) (uint64, []byte, error) {
	if h.failRewrite {
		return 0, nil, errors.New("rewrite refused")
	}
	return h.BlockStore.RewriteBlock(ctx, lba, expect)
}

func (h *holdRecorder) publish() {
	low := uint64(0)
	for _, x := range h.holds {
		if low == 0 || x < low {
			low = x
		}
	}
	h.hold.Store(low)
}

// A release decided for epoch e that runs after the same process started
// e+1 (a fencing round that continues the primary at e+1) must not clear
// e+1's hold: only the hold it set is released.
func TestALateReleaseOfAnEpochStartHoldKeepsTheNextEpochsHold(t *testing.T) {
	store := &holdRecorder{BlockStore: storage.NewBlockStore(64, 4096)}
	for i := 1; i <= 3; i++ {
		if _, err := store.Write(uint32(i), bytes.Repeat([]byte{byte(i)}, 4096)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.Sync(); err != nil {
		t.Fatal(err)
	}
	table, _ := transport.LoadEpochTable("", "vol-epoch-release")
	if err := table.Replace([]transport.EpochRow{{Epoch: 1, FirstLSN: 1}, {Epoch: 2, FirstLSN: 4}, {Epoch: 3, FirstLSN: 5}}); err != nil {
		t.Fatal(err)
	}
	v := NewReplicationVolume("vol-epoch-release", store)
	v.SetDurabilityMode(DurabilitySyncQuorum) // no peer: the background barrier releases nothing
	v.SetEpochTable(table)
	t.Cleanup(func() { _ = v.Close() })
	if err := v.RebaseShipToStore(); err != nil {
		t.Fatal(err)
	}
	e, err := v.WriteEpochStart(context.Background(), 2)
	if err != nil || e != 4 {
		t.Fatalf("WriteEpochStart(2) = %d, %v; want lsn 4", e, err)
	}
	next, err := v.WriteEpochStart(context.Background(), 3)
	if err != nil || next != 5 {
		t.Fatalf("WriteEpochStart(3) = %d, %v; want lsn 5", next, err)
	}
	// Epoch 2's entry is not acknowledged yet: the effective hold stays at
	// its entry (the smallest outstanding), epoch 3's is held too.
	if got := store.hold.Load(); got != e {
		t.Fatalf("hold %d after epoch 3's start entry with epoch 2's unacknowledged; want %d (the smallest outstanding)", got, e)
	}
	v.releaseCheckpointHold(e) // epoch 2's release, decided before epoch 3 started
	if got := store.hold.Load(); got != next {
		t.Fatalf("hold %d after epoch 2's late release; want epoch 3's hold %d kept", got, next)
	}
	v.releaseCheckpointHold(next)
	if got := store.hold.Load(); got != 0 {
		t.Fatalf("hold %d after epoch 3's own release; want 0", got)
	}
}

// After a replicated admission (an epoch-start entry), a sync mode with no
// peer attached acknowledges nothing: zero acknowledgements are not K.
func TestASyncWithNoPeerAfterAnEpochStartIsRefused(t *testing.T) {
	v, _ := epochStartVolume(t, 3, nil, []transport.EpochRow{{Epoch: 1, FirstLSN: 1}, {Epoch: 2, FirstLSN: 4}})
	v.SetDurabilityMode(DurabilitySyncQuorum)
	if lsn, err := v.WriteEpochStart(context.Background(), 2); err != nil || lsn != 4 {
		t.Fatalf("WriteEpochStart = %d, %v; want lsn 4", lsn, err)
	}
	if err := v.Sync(context.Background(), 0); err == nil {
		t.Fatal("a sync_quorum Sync with no peer was acknowledged after the epoch-start entry")
	}
}

// An acknowledgement of a barrier issued to the old membership must not
// release the epoch-start hold: not after a replacement (generation 0
// included), and not while a replacement is in progress.
func TestAnAcknowledgementFromAnOldMembershipKeepsTheHold(t *testing.T) {
	store := &holdRecorder{BlockStore: storage.NewBlockStore(64, 4096)}
	for i := 1; i <= 3; i++ {
		if _, err := store.Write(uint32(i), bytes.Repeat([]byte{byte(i)}, 4096)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.Sync(); err != nil {
		t.Fatal(err)
	}
	table, _ := transport.LoadEpochTable("", "vol-epoch-membership")
	if err := table.Replace([]transport.EpochRow{{Epoch: 1, FirstLSN: 1}, {Epoch: 2, FirstLSN: 4}}); err != nil {
		t.Fatal(err)
	}
	v := NewReplicationVolume("vol-epoch-membership", store)
	v.SetDurabilityMode(DurabilitySyncQuorum)
	v.SetEpochTable(table)
	t.Cleanup(func() { _ = v.Close() })
	if err := v.RebaseShipToStore(); err != nil {
		t.Fatal(err)
	}
	start, err := v.WriteEpochStart(context.Background(), 2)
	if err != nil || start != 4 {
		t.Fatalf("WriteEpochStart = %d, %v; want lsn 4", start, err)
	}
	v.mu.Lock()
	old := v.membershipSerial
	v.mu.Unlock()

	// A replacement in progress (between its start and its end, while old
	// peers are detached): the barrier that went to the old peers returns.
	v.mu.Lock()
	v.membershipUpdating = true
	v.mu.Unlock()
	v.releaseAfterAck(start, DurabilitySyncQuorum, 1, old)
	if got := store.hold.Load(); got != start {
		t.Fatalf("hold %d after an acknowledgement during a replacement; want %d kept", got, start)
	}
	v.mu.Lock()
	v.membershipUpdating = false
	v.mu.Unlock()

	// A completed replacement at generation 0 (the peer cannot be reached;
	// its admission does not matter here).
	if err := v.UpdateReplicaSet(0, []ReplicaTarget{targetFor("r9", "127.0.0.1:1", 2, 1)}); err != nil {
		t.Fatalf("UpdateReplicaSet: %v", err)
	}
	v.releaseAfterAck(start, DurabilitySyncQuorum, 1, old)
	if got := store.hold.Load(); got != start {
		t.Fatalf("hold %d after an acknowledgement from the membership before a generation-0 replacement; want %d kept", got, start)
	}

	// The control: an acknowledgement from the current membership releases.
	v.mu.Lock()
	current := v.membershipSerial
	v.mu.Unlock()
	v.releaseAfterAck(start, DurabilitySyncQuorum, 1, current)
	if got := store.hold.Load(); got != 0 {
		t.Fatalf("hold %d after an acknowledgement from the current membership; want released", got)
	}
}

// A provisional hold withdrawn without an acknowledgement (a later epoch's
// start whose append is refused) must not take an earlier, unacknowledged
// epoch's hold with it.
func TestARefusedEpochStartKeepsAnEarlierEpochsHold(t *testing.T) {
	store := &holdRecorder{BlockStore: storage.NewBlockStore(64, 4096)}
	for i := 1; i <= 3; i++ {
		if _, err := store.Write(uint32(i), bytes.Repeat([]byte{byte(i)}, 4096)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.Sync(); err != nil {
		t.Fatal(err)
	}
	table, _ := transport.LoadEpochTable("", "vol-epoch-cancel")
	if err := table.Replace([]transport.EpochRow{{Epoch: 1, FirstLSN: 1}, {Epoch: 2, FirstLSN: 4}}); err != nil {
		t.Fatal(err)
	}
	v := NewReplicationVolume("vol-epoch-cancel", store)
	v.SetDurabilityMode(DurabilitySyncQuorum) // no peer: nothing acknowledged
	v.SetEpochTable(table)
	t.Cleanup(func() { _ = v.Close() })
	if err := v.RebaseShipToStore(); err != nil {
		t.Fatal(err)
	}
	e, err := v.WriteEpochStart(context.Background(), 2)
	if err != nil || e != 4 {
		t.Fatalf("WriteEpochStart(2) = %d, %v; want lsn 4", e, err)
	}
	store.failRewrite = true
	if lsn, err := v.WriteEpochStart(context.Background(), 3); err == nil {
		t.Fatalf("WriteEpochStart(3) = %d with the rewrite refused; want a refusal", lsn)
	}
	if got := store.hold.Load(); got != e {
		t.Fatalf("hold %d after epoch 3's refused start; want epoch 2's unacknowledged hold %d kept", got, e)
	}
}

// A Sync's release of the epoch-start hold does not wait for an epoch start
// in progress (which holds the start lock across store I/O): the guest's
// Sync returns on its own deadline.
func TestReleasingTheHoldDoesNotWaitForAnEpochStartInProgress(t *testing.T) {
	v, _ := epochStartVolume(t, 3, nil, []transport.EpochRow{{Epoch: 1, FirstLSN: 1}, {Epoch: 2, FirstLSN: 4}})
	v.SetDurabilityMode(DurabilitySyncQuorum)
	if _, err := v.WriteEpochStart(context.Background(), 2); err != nil {
		t.Fatal(err)
	}
	v.mu.Lock()
	membership := v.membershipSerial
	v.mu.Unlock()
	v.startMu.Lock() // an epoch start in progress, stalled in store I/O
	defer v.startMu.Unlock()
	done := make(chan struct{})
	go func() {
		v.releaseAfterAck(4, DurabilitySyncQuorum, 1, membership)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("the release waited for the epoch start in progress")
	}
}

// A release landing right after an epoch start is published must find its
// hold (the hold is installed before the publication, on every path): no
// hold is left at or below an acknowledged epoch start. The restart branch
// (the epoch's entry already in the store) and the written entry.
func TestAReleaseRightAfterThePublicationLeavesNoHold(t *testing.T) {
	for _, c := range []struct {
		name string
		rows []transport.EpochRow
	}{
		{"restart with the entry", []transport.EpochRow{{Epoch: 1, FirstLSN: 1}, {Epoch: 2, FirstLSN: 3}}},
		{"entry written", []transport.EpochRow{{Epoch: 1, FirstLSN: 1}, {Epoch: 2, FirstLSN: 5}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			store := &holdRecorder{BlockStore: storage.NewBlockStore(64, 4096)}
			for i := 1; i <= 4; i++ {
				if _, err := store.Write(uint32(i), bytes.Repeat([]byte{byte(i)}, 4096)); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := store.Sync(); err != nil {
				t.Fatal(err)
			}
			table, _ := transport.LoadEpochTable("", "vol-epoch-publish")
			if err := table.Replace(c.rows); err != nil {
				t.Fatal(err)
			}
			v := NewReplicationVolume("vol-epoch-publish", store)
			v.SetDurabilityMode(DurabilitySyncQuorum)
			v.SetEpochTable(table)
			t.Cleanup(func() { _ = v.Close() })
			if err := v.RebaseShipToStore(); err != nil {
				t.Fatal(err)
			}
			v.testAfterEpochStartPublish = func() {
				v.mu.Lock()
				start, serial := v.epochStartLSN, v.membershipSerial
				v.mu.Unlock()
				v.releaseAfterAck(start, DurabilitySyncQuorum, 1, serial) // an acknowledgement right now
			}
			if _, err := v.WriteEpochStart(context.Background(), 2); err != nil {
				t.Fatal(err)
			}
			v.mu.Lock()
			start, acked := v.epochStartLSN, v.epochStartAcked
			v.mu.Unlock()
			if !acked {
				t.Fatal("the acknowledgement right after the publication did not count")
			}
			if got := store.hold.Load(); got != 0 && got <= start {
				t.Fatalf("hold %d left at or below the acknowledged epoch start %d", got, start)
			}
		})
	}
}
