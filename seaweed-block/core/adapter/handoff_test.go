package adapter_test

import (
	"bytes"
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/engine"
	"github.com/seaweedfs/seaweed-block/core/recovery"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/transport"
)

// These tests prove the P12 bounded replicated-durable-slice
// contract: given an external reassignment (epoch+1), the old
// primary's stale execution is rejected, the new primary converges,
// and the replica's data matches the new primary.
//
// The tests drive two real adapters + real transport against a
// shared replica — no mocks. This is the product-level proof that
// the lower institutions (lineage gate, session lifecycle, data
// sync) compose into a working handoff mechanism.

func setupReplica(t *testing.T) (*storage.BlockStore, *transport.ReplicaListener, string) {
	t.Helper()
	replica := storage.NewBlockStore(64, 4096)
	ln, err := transport.NewReplicaListener("127.0.0.1:0", replica)
	if err != nil {
		t.Fatal(err)
	}
	ln.Serve()
	t.Cleanup(func() { ln.Stop() })
	// The replica's dual-lane port: a legacy executor refuses rebuilds,
	// and every handoff here starts with one (the replica is empty).
	dl, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		recovery.NewReplicaBridge(replica).AcceptDualLaneLoop(ctx, dl)
	}()
	t.Cleanup(func() { cancel(); _ = dl.Close(); <-done })
	return replica, ln, dl.Addr().String()
}

// newExecutor is a dual-lane executor from primary to the replica at addr
// (its dual-lane port at dualLaneAddr), stopped when the test ends.
func newExecutor(t *testing.T, primary storage.LogicalStorage, addr, dualLaneAddr string) *transport.BlockExecutor {
	exec := transport.NewBlockExecutorWithDualLane(primary, addr, dualLaneAddr,
		recovery.NewPeerShipCoordinator(), recovery.ReplicaID("r1"))
	t.Cleanup(exec.Stop)
	return exec
}

func writeBlocks(store *storage.BlockStore, lbas []uint32, tag byte) {
	for _, lba := range lbas {
		d := make([]byte, 4096)
		d[0] = tag
		d[1] = byte(lba)
		store.Write(lba, d)
	}
	store.Sync()
}

func waitProjection(t *testing.T, a *adapter.VolumeReplicaAdapter, want engine.Mode, timeout time.Duration) {
	t.Helper()
	deadline := time.After(timeout)
	for {
		p := a.Projection()
		if p.Mode == want {
			return
		}
		select {
		case <-deadline:
			t.Fatalf("timeout waiting for mode=%s, last=%s phase=%s decision=%s",
				want, p.Mode, p.SessionPhase, p.RecoveryDecision)
		default:
			time.Sleep(20 * time.Millisecond)
		}
	}
}

func waitRecoveryCompleted(t *testing.T, a *adapter.VolumeReplicaAdapter, timeout time.Duration) engine.ReplicaProjection {
	t.Helper()
	deadline := time.After(timeout)
	for {
		p := a.Projection()
		if p.SessionPhase == engine.PhaseCompleted {
			return p
		}
		select {
		case <-deadline:
			t.Fatalf("timeout waiting for completed recovery, last=%s phase=%s decision=%s",
				p.Mode, p.SessionPhase, p.RecoveryDecision)
		default:
			time.Sleep(20 * time.Millisecond)
		}
	}
}

func waitRecoveredHealthy(t *testing.T, a *adapter.VolumeReplicaAdapter, replicaID string, timeout time.Duration) {
	t.Helper()
	p := waitRecoveryCompleted(t, a, timeout)
	if p.Mode == engine.ModeHealthy {
		return
	}
	// G9C: recovery-window close proves base+WAL+barrier closure, but
	// supporting replica_ready waits for one post-close durable progress
	// fact to prove the live feed still owns this replica.
	a.OnDurableAck(adapter.DurableAckResult{
		ReplicaID:       replicaID,
		EndpointVersion: p.EndpointVersion,
		TransportEpoch:  p.Epoch,
		DurableLSN:      p.R,
		PrimaryTailLSN:  p.S,
		PrimaryHeadLSN:  p.H,
	})
	waitProjection(t, a, engine.ModeHealthy, timeout)
}

// TestHandoff_OldPrimaryToNewPrimary_Converges proves the core P12
// route end-to-end:
//
//  1. Primary A (epoch=1) replicates data to replica R, reaches healthy
//  2. Primary B (epoch=2) receives assignment for the same replica
//  3. B probes R, decides recovery, executes, converges to healthy
//  4. Replica R's data matches B's data (the "new truth")
//
// This does NOT test stale-traffic interleaving (that's the next
// test); it proves the happy path of the handoff mechanism.
func TestHandoff_OldPrimaryToNewPrimary_Converges(t *testing.T) {
	replica, ln, dlAddr := setupReplica(t)

	// --- Primary A (epoch=1) ---
	primaryA := storage.NewBlockStore(64, 4096)
	writeBlocks(primaryA, []uint32{0, 1, 2}, 0xAA)

	execA := newExecutor(t, primaryA, ln.Addr(), dlAddr)
	adapterA := adapter.NewVolumeReplicaAdapter(execA)

	adapterA.OnAssignment(adapter.AssignmentInfo{
		VolumeID: "vol1", ReplicaID: "r1",
		Epoch: 1, EndpointVersion: 1,
		DataAddr: ln.Addr(), CtrlAddr: ln.Addr(),
	})
	waitRecoveredHealthy(t, adapterA, "r1", 3*time.Second)

	// Verify replica has A's data.
	for _, lba := range []uint32{0, 1, 2} {
		rd, _ := replica.Read(lba)
		if rd[0] != 0xAA {
			t.Fatalf("after A: replica LBA %d = 0x%02x, want 0xAA", lba, rd[0])
		}
	}

	// --- Primary B (epoch=2) ---
	primaryB := storage.NewBlockStore(64, 4096)
	writeBlocks(primaryB, []uint32{0, 1, 2, 3}, 0xBB)

	execB := newExecutor(t, primaryB, ln.Addr(), dlAddr)
	adapterB := adapter.NewVolumeReplicaAdapter(execB)

	adapterB.OnAssignment(adapter.AssignmentInfo{
		VolumeID: "vol1", ReplicaID: "r1",
		Epoch: 2, EndpointVersion: 2,
		DataAddr: ln.Addr(), CtrlAddr: ln.Addr(),
	})
	waitRecoveredHealthy(t, adapterB, "r1", 3*time.Second)

	// Verify replica has B's data (the "new truth").
	for _, lba := range []uint32{0, 1, 2, 3} {
		rd, _ := replica.Read(lba)
		if rd[0] != 0xBB {
			t.Fatalf("after B: replica LBA %d = 0x%02x, want 0xBB", lba, rd[0])
		}
	}
}

// TestHandoff_StaleOldPrimaryTraffic_Rejected proves that after a
// new primary B establishes its lineage (epoch=2) on the replica,
// any in-flight or delayed traffic from old primary A (epoch=1) is
// rejected at the data plane. No stale data can leak into the
// replica's state after the epoch bump.
func TestHandoff_StaleOldPrimaryTraffic_Rejected(t *testing.T) {
	replica, ln, dlAddr := setupReplica(t)

	// Primary A writes and replicates at epoch=1.
	primaryA := storage.NewBlockStore(64, 4096)
	writeBlocks(primaryA, []uint32{0, 1}, 0xAA)

	execA := newExecutor(t, primaryA, ln.Addr(), dlAddr)
	adapterA := adapter.NewVolumeReplicaAdapter(execA)
	adapterA.OnAssignment(adapter.AssignmentInfo{
		VolumeID: "vol1", ReplicaID: "r1",
		Epoch: 1, EndpointVersion: 1,
		DataAddr: ln.Addr(), CtrlAddr: ln.Addr(),
	})
	waitRecoveredHealthy(t, adapterA, "r1", 3*time.Second)

	// Primary B starts at epoch=2 with MORE data so recovery is
	// required (R < H). B's mutating traffic must establish
	// epoch=2 lineage on the replica — without this, the replica's
	// lineage gate would still be at epoch=1 because probes are
	// lineage-free.
	primaryB := storage.NewBlockStore(64, 4096)
	writeBlocks(primaryB, []uint32{0, 1, 2, 3}, 0xBB)

	execB := newExecutor(t, primaryB, ln.Addr(), dlAddr)
	adapterB := adapter.NewVolumeReplicaAdapter(execB)
	adapterB.OnAssignment(adapter.AssignmentInfo{
		VolumeID: "vol1", ReplicaID: "r1",
		Epoch: 2, EndpointVersion: 2,
		DataAddr: ln.Addr(), CtrlAddr: ln.Addr(),
	})
	waitRecoveredHealthy(t, adapterB, "r1", 3*time.Second)

	// Now simulate stale A traffic: manually send a ship entry at
	// epoch=1 to the replica. It must be rejected because B already
	// bumped the activeLineage to epoch=2.
	conn, err := net.Dial("tcp", ln.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	staleData := make([]byte, 4096)
	staleData[0] = 0xFF // poison: if this lands, data is corrupted
	stalePayload := transport.EncodeShipEntry(transport.ShipEntry{
		Lineage: transport.RecoveryLineage{
			SessionID: 999, Epoch: 1, EndpointVersion: 1, TargetLSN: 100,
		},
		LBA:  0,
		LSN:  100,
		Data: staleData,
	})
	// Write may succeed (replica reads the frame before rejecting)
	// or may fail (replica closed the conn). Either is fine — the
	// assertion is that the data didn't land.
	_ = transport.WriteMsg(conn, transport.MsgShipEntry, stalePayload)
	time.Sleep(100 * time.Millisecond)

	rd, _ := replica.Read(0)
	if rd[0] == 0xFF {
		t.Fatal("stale epoch=1 traffic corrupted replica after epoch=2 handoff")
	}
	if rd[0] != 0xBB {
		t.Fatalf("replica LBA 0 = 0x%02x, want 0xBB (new primary's data)", rd[0])
	}
}

// TestHandoff_RejoinAfterNewPrimary_DataConsistent proves the
// durability boundary: after handoff, the replica's complete data
// set matches the new primary block-for-block. This is the
// "rejoin convergence" claim — everything the new primary has is
// on the replica, and nothing stale from the old primary leaked.
func TestHandoff_RejoinAfterNewPrimary_DataConsistent(t *testing.T) {
	replica, ln, dlAddr := setupReplica(t)

	// A writes a subset.
	primaryA := storage.NewBlockStore(64, 4096)
	writeBlocks(primaryA, []uint32{0, 1, 2, 3, 4}, 0xAA)
	execA := newExecutor(t, primaryA, ln.Addr(), dlAddr)
	adapterA := adapter.NewVolumeReplicaAdapter(execA)
	adapterA.OnAssignment(adapter.AssignmentInfo{
		VolumeID: "vol1", ReplicaID: "r1",
		Epoch: 1, EndpointVersion: 1,
		DataAddr: ln.Addr(), CtrlAddr: ln.Addr(),
	})
	waitRecoveredHealthy(t, adapterA, "r1", 3*time.Second)

	// B writes a different, larger set.
	primaryB := storage.NewBlockStore(64, 4096)
	writeBlocks(primaryB, []uint32{0, 1, 2, 3, 4, 5, 6, 7}, 0xBB)
	execB := newExecutor(t, primaryB, ln.Addr(), dlAddr)
	adapterB := adapter.NewVolumeReplicaAdapter(execB)
	adapterB.OnAssignment(adapter.AssignmentInfo{
		VolumeID: "vol1", ReplicaID: "r1",
		Epoch: 2, EndpointVersion: 2,
		DataAddr: ln.Addr(), CtrlAddr: ln.Addr(),
	})
	waitRecoveredHealthy(t, adapterB, "r1", 3*time.Second)

	// Every LBA that B wrote must match on the replica.
	allB, snapshotErr := primaryB.AllBlocks()
	if snapshotErr != nil {
		t.Fatal(snapshotErr)
	}
	for lba, expected := range allB {
		got, err := replica.Read(lba)
		if err != nil {
			t.Fatalf("replica read LBA %d: %v", lba, err)
		}
		if !bytes.Equal(got, expected) {
			t.Fatalf("replica LBA %d diverges from new primary: got[0]=0x%02x want[0]=0x%02x",
				lba, got[0], expected[0])
		}
	}
}

// TestHandoff_OldPrimaryDemoted_NoResurrection proves that if the
// old primary receives ReplicaRemoved while a recovery session is
// still in flight, the session is invalidated and late callbacks
// (OnSessionStart, OnSessionClose with success) from the old
// executor cannot resurrect a healthy projection or re-enter
// a running/completed phase.
//
// This is the real resurrection test: the removal happens mid-
// session, and the late callbacks arrive AFTER the removal. Both
// must be rejected by the engine's session-ID mismatch guard. The
// session is held mid-base (its read of one LBA waits) so the removal
// cannot race its completion, and the late callbacks carry the ID of
// the session that was actually running.
func TestHandoff_OldPrimaryDemoted_NoResurrection(t *testing.T) {
	_, ln, dlAddr := setupReplica(t)

	primaryA := storage.NewBlockStore(64, 4096)
	writeBlocks(primaryA, []uint32{0, 1, 2, 3}, 0xAA)
	// Recycle LSN 1: the empty replica's next LSN is no longer in the WAL
	// (R + 1 < S), so its recovery is a rebuild, not a catch-up.
	primaryA.AdvanceWALTail(2)
	held := &heldRead{LogicalStorage: primaryA, at: 2, entered: make(chan struct{}), release: make(chan struct{})}

	execA := &recordingExecutor{BlockExecutor: newExecutor(t, held, ln.Addr(), dlAddr)}
	// Runs before the executor's Stop, which waits for the held base lane.
	t.Cleanup(held.unblock)
	adapterA := adapter.NewVolumeReplicaAdapter(execA)

	adapterA.OnAssignment(adapter.AssignmentInfo{
		VolumeID: "vol1", ReplicaID: "r1",
		Epoch: 1, EndpointVersion: 1,
		DataAddr: ln.Addr(), CtrlAddr: ln.Addr(),
	})

	// The replica is empty: the probe starts a rebuild, and its base
	// lane stops at LBA 2 until released.
	select {
	case <-held.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the rebuild's base never reached the held LBA")
	}
	active := execA.started()
	if active == 0 {
		t.Fatal("no session started before the base read")
	}
	if p := adapterA.Projection(); p.SessionPhase != engine.PhaseRunning && p.SessionPhase != engine.PhaseStarting {
		t.Fatalf("session phase=%s with the base held, want an active session", p.SessionPhase)
	}

	// Master removes A while session `active` is running.
	adapterA.OnRemoval("r1", "reassigned")
	time.Sleep(50 * time.Millisecond)
	if got := execA.invalidated(); len(got) != 1 || got[0] != active {
		t.Fatalf("removal invalidated sessions %v, want [%d]", got, active)
	}

	p := adapterA.Projection()
	if p.Mode == engine.ModeHealthy {
		t.Fatal("removed adapter must not stay healthy")
	}
	held.unblock()

	// Now inject late callbacks for the session that was running, as if
	// the old executor just finished it. These must be rejected because
	// ReplicaRemoved cleared the session (SessionID is now 0 in engine
	// state).
	adapterA.OnSessionStart(adapter.SessionStartResult{
		ReplicaID: "r1",
		SessionID: active,
	})
	p = adapterA.Projection()
	if p.SessionPhase == engine.PhaseRunning {
		t.Fatal("late OnSessionStart after removal resurrected running phase")
	}
	if p.Mode == engine.ModeHealthy {
		t.Fatal("late OnSessionStart after removal resurrected healthy mode")
	}

	// Inject a late SessionClosedCompleted for the same old session.
	adapterA.OnSessionClose(adapter.SessionCloseResult{
		ReplicaID:   "r1",
		SessionID:   active,
		Success:     true,
		AchievedLSN: 100,
	})
	p = adapterA.Projection()
	if p.Mode == engine.ModeHealthy {
		t.Fatal("late OnSessionClose(success) after removal resurrected healthy mode")
	}
	if p.SessionPhase == engine.PhaseCompleted {
		t.Fatal("late OnSessionClose(success) after removal set completed phase")
	}
}

// heldRead holds the read of one LBA until released, so a test can act
// while a rebuild's base lane is mid-way.
type heldRead struct {
	storage.LogicalStorage
	at          uint32
	entered     chan struct{}
	release     chan struct{}
	enterOnce   sync.Once
	releaseOnce sync.Once
}

func (s *heldRead) Read(lba uint32) ([]byte, error) {
	if lba == s.at {
		s.enterOnce.Do(func() {
			close(s.entered)
			<-s.release
		})
	}
	return s.LogicalStorage.Read(lba)
}

func (s *heldRead) unblock() { s.releaseOnce.Do(func() { close(s.release) }) }

// recordingExecutor records the session IDs the executor reports started
// and the ones the adapter invalidates.
type recordingExecutor struct {
	*transport.BlockExecutor
	mu         sync.Mutex
	startIDs   []uint64
	invalidIDs []uint64
}

func (e *recordingExecutor) SetOnSessionStart(fn adapter.OnSessionStart) {
	e.BlockExecutor.SetOnSessionStart(func(r adapter.SessionStartResult) {
		e.mu.Lock()
		e.startIDs = append(e.startIDs, r.SessionID)
		e.mu.Unlock()
		fn(r)
	})
}

func (e *recordingExecutor) InvalidateSession(replicaID string, sessionID uint64, reason string) {
	e.mu.Lock()
	e.invalidIDs = append(e.invalidIDs, sessionID)
	e.mu.Unlock()
	e.BlockExecutor.InvalidateSession(replicaID, sessionID, reason)
}

func (e *recordingExecutor) started() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.startIDs) == 0 {
		return 0
	}
	return e.startIDs[len(e.startIDs)-1]
}

func (e *recordingExecutor) invalidated() []uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]uint64(nil), e.invalidIDs...)
}
