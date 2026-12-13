package replication

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/engine"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/transport"
)

// A survivor that attaches to a promoted primary after the flusher has
// checkpointed everything it inherited must be caught up, not rebuilt: the
// default recovery mode refuses a rebuild, and a Sync could then never be
// acknowledged after the failover. Real stores on both sides:
//
//  1. Both hold lsns 1..3 of epoch 1; the primary has checkpointed all three
//     (an idle survivor: its WAL's oldest retained LSN is 4), is promoted at
//     epoch 2 and writes its epoch-start entry (lsn 4) with no peer attached.
//  2. The flusher runs; the hold keeps the checkpoint below the entry.
//  3. The survivor attaches (behind the frontier, not counted) and is probed
//     through its peer's executor: the engine's decision from (R, S, H) must
//     be catch-up.
//  4. The catch-up the engine commands (FromLSN = R + 1) completes as the
//     host completes it; with no guest Sync the volume's own barrier
//     acknowledges the entry and the checkpoint passes it; a guest Sync is
//     acknowledged too.
//
// Skipped until two separate changes land: the catch-up lane start (the
// engine's FromLSN is the first LSN to send, the lane states the one before)
// and the recovery classifier's boundary (with R + 1 retained, S = R + 1 is
// a catch-up, not a rebuild).
func TestAPeerAttachingAfterAFlushIsCaughtUpBehindTheEpochStartEntry(t *testing.T) {
	t.Skip("parked: needs the catch-up lane start fix and the recovery classifier's retained-tail boundary (a survivor at R with S = R + 1 retained is caught up)")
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
	// The common promotion: an idle survivor has checkpointed everything it
	// holds (checkpoint = its end, the WAL's oldest retained LSN one past it).
	for end := time.Now().Add(10 * time.Second); primary.CheckpointLSN() < 3 && time.Now().Before(end); {
		time.Sleep(20 * time.Millisecond)
	}
	if cp := primary.CheckpointLSN(); cp != 3 {
		t.Fatalf("checkpoint %d before the promotion; want 3 (everything inherited)", cp)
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

	// 3. The survivor attaches (behind the frontier, it is not counted) and
	// is probed through its peer's executor; the engine decides from
	// (R, S, H).
	if err := v.UpdateReplicaSet(1, []ReplicaTarget{targetFor("r2", addr, 2, 1)}); err != nil {
		t.Fatalf("UpdateReplicaSet: %v", err)
	}
	v.mu.Lock()
	peer, exec := v.peers["r2"], v.executors["r2"]
	v.mu.Unlock()
	if peer == nil || exec == nil {
		t.Fatal("the survivor was not attached")
	}
	pr := exec.Probe("r2", addr, addr, 90, 2, 1)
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

	// 4. The catch-up the engine commands (FromLSN = R + 1), completed as the
	// host completes it (the peer's live session is refreshed above it);
	// with no guest Sync, the volume's own barrier then acknowledges the
	// entry and the checkpoint passes it; a guest Sync is acknowledged too.
	const session = 100
	req := RuntimeRecoveryRequest{
		ReplicaID: "r2", TargetDataAddr: addr, SessionID: session, Epoch: 2, EndpointVersion: 1,
		FromLSN: pr.ReplicaFlushedLSN + 1, FrontierHintLSN: pr.PrimaryHeadLSN,
	}
	if err := v.StartRuntimeRecovery(context.Background(), req); err != nil {
		t.Fatalf("StartRuntimeRecovery: %v", err)
	}
	var st RuntimeRecoveryStatus
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if st, err = v.RuntimeRecoveryStatus(context.Background(), req); err == nil && st.State != "" && st.State != "running" && st.State != "pending" {
			break
		}
	}
	t.Logf("catch-up status %+v", st)
	if st.AchievedLSN < start {
		t.Fatalf("catch-up status %+v; want completed through %d", st, start)
	}
	if err := peer.RefreshLiveShipSessionAfter(session, st.AchievedLSN, "recovery session completed"); err != nil {
		t.Fatalf("RefreshLiveShipSessionAfter: %v", err)
	}
	healCtx, healCancel := context.WithTimeout(context.Background(), 5*time.Second)
	peer.HealIfInSync(healCtx, "recovery session completed")
	healCancel()
	if state := peer.State(); state != ReplicaHealthy {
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
