package replication

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/engine"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/transport"
)

// A survivor that attaches to a promoted primary only after the flusher has
// checkpointed past the inherited entries must be caught up, not rebuilt:
// the default recovery mode refuses a rebuild, and a Sync could then never
// be acknowledged after the failover. Real stores on both sides:
//
//  1. Both hold lsns 1..3 of epoch 1; the primary is promoted at epoch 2
//     and writes its epoch-start entry (lsn 4) with no peer attached.
//  2. The flusher runs for over a second (a forced flush).
//  3. The survivor is probed: the engine's decision from (R, S, H) must be
//     catch-up.
//  4. It is caught up and attached; with no guest Sync, the volume's own
//     barrier acknowledges the entry and the checkpoint passes it; a guest
//     Sync is then acknowledged too.
//
// Skipped until the catch-up start contract is settled in its own change:
// the engine emits FromLSN = R + 1 while the recovery lane states the LSN
// the catch-up starts after (the replica requires its durable end) and the
// sender scans from that LSN inclusive, so against a WAL store replica the
// catch-up is refused either way.
func TestAPeerAttachingAfterAFlushIsCaughtUpBehindTheEpochStartEntry(t *testing.T) {
	t.Skip("parked: the catch-up start contract (engine FromLSN vs the recovery lane's start) is fixed separately")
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
	for i := 1; i <= 3; i++ {
		data := bytes.Repeat([]byte{byte(0xA0 + i)}, blockSize)
		lsn, err := primary.Write(uint32(i), data)
		if err != nil {
			t.Fatal(err)
		}
		if err := replica.ApplyEntry(uint32(i), data, lsn); err != nil {
			t.Fatal(err)
		}
	}
	for _, s := range []storage.LogicalStorage{primary, replica} {
		if _, err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	replicaTable, _ := transport.LoadEpochTable("", "vol-late-peer")
	if err := replicaTable.Replace([]transport.EpochRow{{Epoch: 1, FirstLSN: 1}}); err != nil {
		t.Fatal(err)
	}
	listener, err := transport.NewReplicaListener("127.0.0.1:0", replica)
	if err != nil {
		t.Fatal(err)
	}
	listener.SetEpochTable(replicaTable)
	listener.Serve()
	t.Cleanup(func() { listener.Stop() })
	addr := listener.Addr()

	// 1. Promoted at 2, the epoch-start entry with no peer attached.
	primaryTable, _ := transport.LoadEpochTable("", "vol-late-peer")
	if err := primaryTable.Replace([]transport.EpochRow{{Epoch: 1, FirstLSN: 1}, {Epoch: 2, FirstLSN: 4}}); err != nil {
		t.Fatal(err)
	}
	v := NewReplicationVolume("vol-late-peer", primary)
	v.SetDurabilityMode(DurabilitySyncQuorum)
	v.SetEpochTable(primaryTable)
	t.Cleanup(func() { _ = v.Close() })
	if err := v.RebaseShipToStore(); err != nil {
		t.Fatal(err)
	}
	start, err := v.WriteEpochStart(context.Background(), 2)
	if err != nil || start != 4 {
		t.Fatalf("WriteEpochStart = %d, %v; want lsn 4", start, err)
	}

	// 2. The flusher checkpoints what it may.
	deadline := time.Now().Add(10 * time.Second)
	for primary.CheckpointLSN() == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(1200 * time.Millisecond)
	if primary.CheckpointLSN() == 0 {
		t.Fatal("the flusher checkpointed nothing in 10s")
	}

	// 3. The survivor's (R, S, H) through a real probe; the engine decides.
	exec := transport.NewBlockExecutor(primary, addr)
	exec.SetEpochTable(primaryTable)
	pr := exec.Probe("r2", addr, addr, 99, 2, 1)
	if !pr.Success {
		t.Fatalf("probe failed: %s", pr.FailReason)
	}
	decision := engine.ClassifyProgress(engine.RecoveryFactsObserved{
		ReplicaID: "r2", EndpointVersion: 1,
		R: pr.ReplicaFlushedLSN, S: pr.PrimaryTailLSN, H: pr.PrimaryHeadLSN,
	}.ProgressFact())
	t.Logf("checkpoint %d; probe R=%d S=%d H=%d -> %s", primary.CheckpointLSN(), pr.ReplicaFlushedLSN, pr.PrimaryTailLSN, pr.PrimaryHeadLSN, decision)
	if decision != engine.DecisionCatchUp {
		t.Fatalf("decision %s for a survivor at the inherited end; want catch_up (a rebuild is refused in the default recovery mode)", decision)
	}

	// 4. Caught up, attached, and a Sync is acknowledged.
	closed := make(chan adapter.SessionCloseResult, 1)
	exec.SetOnSessionStart(func(adapter.SessionStartResult) {})
	exec.SetOnSessionClose(func(r adapter.SessionCloseResult) { closed <- r })
	// The lane states the LSN the catch-up starts after: the survivor's R.
	if err := exec.StartCatchUp("r2", 100, 2, 1, pr.ReplicaFlushedLSN, pr.PrimaryHeadLSN); err != nil {
		t.Fatalf("StartCatchUp: %v", err)
	}
	select {
	case r := <-closed:
		if !r.Success || r.AchievedLSN < start {
			t.Fatalf("catch-up closed %+v; want success through %d", r, start)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("catch-up did not close in 10s")
	}
	if err := v.UpdateReplicaSet(1, []ReplicaTarget{targetFor("r2", addr, 2, 1)}); err != nil {
		t.Fatalf("UpdateReplicaSet: %v", err)
	}
	v.mu.Lock()
	state := v.peers["r2"].State()
	v.mu.Unlock()
	if state != ReplicaHealthy {
		t.Fatalf("peer state %s after the catch-up; want healthy", state)
	}
	deadline = time.Now().Add(10 * time.Second)
	for primary.CheckpointLSN() < start && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if cp := primary.CheckpointLSN(); cp < start {
		t.Fatalf("checkpoint %d still below the epoch-start entry %d with the survivor holding it and no guest Sync", cp, start)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := v.Sync(ctx, 0); err != nil {
		t.Fatalf("Sync after the catch-up: %v", err)
	}
}
