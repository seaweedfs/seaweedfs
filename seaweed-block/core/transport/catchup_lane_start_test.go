package transport

import (
	"bytes"
	"context"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/engine"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// catchUpStores builds a production WALStore primary with five writes and a
// WALStore replica holding the first `held` of them, both synced, and a
// replica listener with an epoch table (the replica checks the catch-up's
// start only then). The primary retains its WAL history, so a flusher cycle
// cannot recycle the range the catch-up scans.
func catchUpStores(t *testing.T, held int) (*storage.WALStore, *storage.WALStore, *ReplicaListener, *EpochTable) {
	t.Helper()
	dir := t.TempDir()
	primary, err := storage.CreateWALStore(filepath.Join(dir, "primary.bin"), 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = primary.Close() })
	primary.SetRecoveryRetentionLSNs(5)
	replica, err := storage.CreateWALStore(filepath.Join(dir, "replica.bin"), 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = replica.Close() })
	for i := 0; i < 5; i++ {
		data := bytes.Repeat([]byte{byte(0x40 + i)}, 4096)
		lsn, err := primary.Write(uint32(i), data)
		if err != nil {
			t.Fatal(err)
		}
		if i < held {
			if err := replica.ApplyEntry(uint32(i), data, lsn); err != nil {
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
	listener, err := NewReplicaListener("127.0.0.1:0", replica)
	if err != nil {
		t.Fatal(err)
	}
	table, _ := LoadEpochTable("", "v1")
	_ = table.Replace([]EpochRow{{Epoch: 1, FirstLSN: 1}})
	listener.SetEpochTable(table)
	listener.Serve()
	t.Cleanup(func() { listener.Stop() })
	return primary, replica, listener, table
}

// epochOneExecutor is a primary executor with the primary's epoch table
// (one row, epoch 1 from LSN 1), as a blockvolume primary always has.
func epochOneExecutor(t *testing.T, primary *storage.WALStore, addr string) *BlockExecutor {
	t.Helper()
	own, _ := LoadEpochTable("", "v1")
	if err := own.Replace([]EpochRow{{Epoch: 1, FirstLSN: 1}}); err != nil {
		t.Fatal(err)
	}
	exec := NewBlockExecutor(primary, addr)
	exec.SetEpochTable(own)
	return exec
}

// TestCatchUpFromTheEngineFromLSNCompletesOnAWALStoreReplica: the engine
// emits FromLSN = R + 1, the first LSN to send. A WALStore replica with an
// epoch table, durable end R = 3, must take the catch-up (its lane start
// states the LSN it starts after, R), receive LSN 4 and 5 once each, and
// end at the primary's head with the primary's data and a valid table.
func TestCatchUpFromTheEngineFromLSNCompletesOnAWALStoreReplica(t *testing.T) {
	primary, replica, listener, table := catchUpStores(t, 3)
	exec := epochOneExecutor(t, primary, listener.Addr())
	r := runCatchUpFrom(t, exec, 4, 5)
	if !r.Success {
		t.Fatalf("catch-up from the engine's FromLSN 4 (R = 3) failed: %+v", r)
	}
	end, err := replica.Sync()
	if err != nil {
		t.Fatal(err)
	}
	if end != 5 {
		t.Fatalf("replica durable end %d after the catch-up, want 5", end)
	}
	if table.Invalid() {
		t.Fatal("the replica's epoch table is invalid after an acknowledged catch-up")
	}
	for lba := uint32(0); lba < 5; lba++ {
		want, _ := primary.Read(lba)
		got, err := replica.Read(lba)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("replica LBA %d = %#x, primary %#x", lba, got[0], want[0])
		}
	}
}

// TestCatchUpRefusedWhenTheReplicaEndIsNotTheEnginesR: the start stays
// conditional. The engine believes R = 3 (FromLSN 4) but the replica's
// durable end is 2: the replica refuses, the session fails, and the
// replica is unchanged.
func TestCatchUpRefusedWhenTheReplicaEndIsNotTheEnginesR(t *testing.T) {
	primary, replica, listener, _ := catchUpStores(t, 2)
	exec := epochOneExecutor(t, primary, listener.Addr())
	if r := runCatchUpFrom(t, exec, 4, 5); r.Success {
		t.Fatalf("catch-up after 3 succeeded on a replica ending at 2: %+v", r)
	}
	end, err := replica.Sync()
	if err != nil {
		t.Fatal(err)
	}
	if end != 2 {
		t.Fatalf("refused catch-up moved the replica's durable end to %d, want 2", end)
	}
}

// TestCatchUpFromAProbeOfAReplicaWithUnsyncedEntries: a replica that lost its
// connection holds 4, which no flush has covered. The catch-up planned from
// the probe's R must start where the replica ends.
func TestCatchUpFromAProbeOfAReplicaWithUnsyncedEntries(t *testing.T) {
	primary, replica, listener, _ := catchUpStores(t, 3)
	data, err := primary.Read(3)
	if err != nil {
		t.Fatal(err)
	}
	if err := replica.ApplyEntry(3, data, 4); err != nil {
		t.Fatal(err)
	}
	exec := epochOneExecutor(t, primary, listener.Addr())
	p := exec.Probe("r1", "", "", 1, 1, 1)
	if !p.Success || p.ReplicaFlushedLSN != 4 {
		t.Errorf("probe of a replica that ends at 4: %+v", p)
	}
	if r := runCatchUpFrom(t, exec, p.ReplicaFlushedLSN+1, p.PrimaryHeadLSN); !r.Success || r.AchievedLSN != 5 {
		t.Fatalf("catch-up from the probe's R: %+v; want 5 achieved", r)
	}
}

// heldSyncStore holds its first Sync until release is closed: a slow disk.
type heldSyncStore struct {
	storage.LogicalStorage
	once    sync.Once
	release chan struct{}
	done    chan error
}

func (s *heldSyncStore) Sync() (uint64, error) {
	first := false
	s.once.Do(func() { first = true })
	if !first {
		return s.LogicalStorage.Sync()
	}
	<-s.release
	lsn, err := s.LogicalStorage.Sync()
	s.done <- err
	return lsn, err
}

// TestAProbeThatTimesOutLeavesTheReplicasSyncRunning: the probe's limit ends
// the primary's wait only. The replica's sync still finishes, and the next
// probe reports the end it made durable.
func TestAProbeThatTimesOutLeavesTheReplicasSyncRunning(t *testing.T) {
	primary, replica, _, _ := catchUpStores(t, 3)
	data, err := primary.Read(3)
	if err != nil {
		t.Fatal(err)
	}
	if err := replica.ApplyEntry(3, data, 4); err != nil {
		t.Fatal(err)
	}
	slow := &heldSyncStore{LogicalStorage: replica, release: make(chan struct{}), done: make(chan error, 1)}
	listener := &ReplicaListener{store: slow, listener: waits.Listen(t), stopCh: make(chan struct{}), conns: make(map[net.Conn]struct{})}
	listener.Serve()
	t.Cleanup(listener.Stop)
	release := sync.OnceFunc(func() { close(slow.release) })
	t.Cleanup(release)

	exec := epochOneExecutor(t, primary, listener.Addr())
	if p := exec.Probe("r1", "", "", 1, 1, 1); p.Success {
		t.Fatalf("a probe was answered before the replica's sync ended: %+v", p)
	}
	if r, _, _ := replica.Boundaries(); r != 3 {
		t.Fatalf("synced LSN %d while the sync is held, want 3", r)
	}
	release()
	if err := <-slow.done; err != nil {
		t.Fatal(err)
	}
	if r, _, _ := replica.Boundaries(); r != 4 {
		t.Fatalf("synced LSN %d after the timed-out probe's sync, want 4", r)
	}
	if p := exec.Probe("r1", "", "", 1, 1, 2); !p.Success || p.ReplicaFlushedLSN != 4 {
		t.Fatalf("the next probe: %+v; want R = 4", p)
	}
}

// TestCatchUpWithoutTheSendersRowsIsNotAcked: a sender without an epoch
// table sends a final barrier without rows. The replica's table stays
// invalid from the lane start, so the replica must not acknowledge the
// catch-up: an ack would count toward quorum while the replica refuses
// live entries until a rebuild.
func TestCatchUpWithoutTheSendersRowsIsNotAcked(t *testing.T) {
	primary, _, listener, table := catchUpStores(t, 3)
	exec := NewBlockExecutor(primary, listener.Addr()) // no epoch table
	if r := runCatchUpFrom(t, exec, 4, 5); r.Success {
		t.Fatalf("a catch-up whose barrier carried no epoch rows was acknowledged: %+v", r)
	}
	if !table.Invalid() {
		t.Fatal("the replica's epoch table is valid after a catch-up without the primary's rows")
	}
}

// TestAReplicaThatMissesEntriesOfTheCheckpointIsCaughtUp: the checkpoint has
// released all entries of the primary, as it does within a moment of each
// write. A replica that lacks three of them is sent these three.
func TestAReplicaThatMissesEntriesOfTheCheckpointIsCaughtUp(t *testing.T) {
	primary, replica, listener, _ := catchUpStores(t, 3)
	// The checkpoint of entry 6 keeps none, whatever the one of entry 5 kept.
	primary.SetRecoveryRetentionLSNs(0)
	if _, err := primary.Write(5, bytes.Repeat([]byte{0x45}, 4096)); err != nil {
		t.Fatal(err)
	}
	if _, err := primary.Sync(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := waits.Deadline(t, t.Context(), 10*time.Second)
	defer cancel()
	if err := waits.Poll(ctx, "the checkpoint covers the log", 5*time.Millisecond, func(context.Context) (bool, error) { return primary.CheckpointLSN() == 6, nil }); err != nil {
		t.Fatal(err)
	}
	exec := epochOneExecutor(t, primary, listener.Addr())
	p := exec.Probe("r1", "", "", 1, 1, 1)
	if got := engine.ClassifyProgress(engine.ReplicaProgressFact{ReplicaR: p.ReplicaFlushedLSN, ReplicaRKnown: true, PrimaryS: p.PrimaryTailLSN, PrimaryH: p.PrimaryHeadLSN, PrimaryBoundsKnown: true}); !p.Success || got != engine.DecisionCatchUp {
		t.Fatalf("a replica that ends at 3 of 6: %v, want a catch-up; probe %+v", got, p)
	}
	if r := runCatchUpFrom(t, exec, p.ReplicaFlushedLSN+1, p.PrimaryHeadLSN); !r.Success || r.AchievedLSN != 6 {
		t.Fatalf("catch-up from the probe's R: %+v; want 6 achieved", r)
	}
	for lba := range uint32(6) {
		want, err := primary.Read(lba)
		if got, rerr := replica.Read(lba); err != nil || rerr != nil || !bytes.Equal(got, want) {
			t.Fatalf("block %d of the replica: %x, %v; want %x, %v", lba, got[:1], rerr, want[:1], err)
		}
	}
}
