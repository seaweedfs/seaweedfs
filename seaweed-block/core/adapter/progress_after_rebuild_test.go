package adapter_test

import (
	"bytes"
	"context"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/engine"
	"github.com/seaweedfs/seaweed-block/core/recovery"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/transport"
)

// After a dual-lane rebuild completes at A, the engine can ask for a
// catch-up from below A: the durable-ack stall starts at DurableAckR+1, a
// maximum over ack facts that the rebuild's completion does not raise, and
// a failed catch-up's retries reuse that start. The replica's store never
// lets such a record change a byte; these tests measure progress: the
// replica must reach in sync within a bound, and the catch-up starts and
// extra rebuilds it took are counted, not hidden.

const (
	progressBlocks    = 64
	progressBlockSize = 4096
	progressBound     = 20 * time.Second
)

// progressCluster is one primary, one replica on real WALStores, a
// dual-lane executor and the adapter over it.
type progressCluster struct {
	primary, replica *storage.WALStore
	exec             *progressExecutor
	a                *adapter.VolumeReplicaAdapter
	addr             string
}

func newProgressCluster(t *testing.T) *progressCluster {
	t.Helper()
	walStore := func(name string) *storage.WALStore {
		s, err := storage.CreateWALStore(filepath.Join(t.TempDir(), name), progressBlocks, progressBlockSize)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	c := &progressCluster{primary: walStore("primary"), replica: walStore("replica")}
	c.write(t, 0, 8, 0x10)
	// Recycle LSN 1: the empty replica's next LSN is no longer in the WAL
	// (R + 1 < S), so its first recovery is a rebuild, not a catch-up.
	c.primary.AdvanceWALTail(2)
	ln, err := transport.NewReplicaListener("127.0.0.1:0", c.replica)
	if err != nil {
		t.Fatal(err)
	}
	ln.Serve()
	t.Cleanup(func() { ln.Stop() })
	c.addr = ln.Addr()
	dl, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		recovery.NewReplicaBridge(c.replica).AcceptDualLaneLoop(ctx, dl)
	}()
	t.Cleanup(func() { cancel(); _ = dl.Close(); <-done })
	inner := transport.NewBlockExecutorWithDualLane(c.primary, ln.Addr(), dl.Addr().String(),
		recovery.NewPeerShipCoordinator(), recovery.ReplicaID("r1"))
	t.Cleanup(inner.Stop)
	c.exec = &progressExecutor{BlockExecutor: inner}
	c.a = adapter.NewVolumeReplicaAdapter(c.exec)
	return c
}

// write writes n blocks from lba with tag bytes and syncs the primary.
func (c *progressCluster) write(t *testing.T, lba, n uint32, tag byte) {
	t.Helper()
	for i := uint32(0); i < n; i++ {
		if _, err := c.primary.Write(lba+i, bytes.Repeat([]byte{tag + byte(i)}, progressBlockSize)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.primary.Sync(); err != nil {
		t.Fatal(err)
	}
}

func (c *progressCluster) assign() {
	c.a.OnAssignment(adapter.AssignmentInfo{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1,
		DataAddr: c.addr, CtrlAddr: c.addr})
}

// staleAcks feeds three ack facts that report the replica at durable while
// the primary's head moves, which is what the durable-ack stall reads.
func (c *progressCluster) staleAcks(durable, tail uint64) {
	_, _, head := c.primary.Boundaries()
	for i := uint64(0); i < 3; i++ {
		c.a.OnDurableAck(adapter.DurableAckResult{ReplicaID: "r1", EndpointVersion: 1, TransportEpoch: 1,
			DurableLSN: durable, PrimaryTailLSN: tail, PrimaryHeadLSN: head - 2 + i})
	}
}

// inSync waits for the replica to be published healthy and hold the
// primary's bytes, within bound.
func (c *progressCluster) inSync(t *testing.T, label string, bound time.Duration) time.Duration {
	t.Helper()
	took, ok := c.reachesSync(t, bound)
	if !ok {
		t.Fatalf("%s: not in sync within %s: mode=%s commands=%v", label, bound, c.a.Projection().Mode, c.a.CommandLog())
	}
	return took
}

// reachesSync reports how long the replica took to be published healthy
// holding the primary's bytes, or false if it did not within bound.
func (c *progressCluster) reachesSync(t *testing.T, bound time.Duration) (time.Duration, bool) {
	t.Helper()
	start := time.Now()
	for time.Since(start) < bound {
		if c.a.Projection().Mode == engine.ModeHealthy && c.sameBlocks(t) {
			return time.Since(start), true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return bound, false
}

func (c *progressCluster) sameBlocks(t *testing.T) bool {
	t.Helper()
	for lba := uint32(0); lba < progressBlocks; lba++ {
		want, err := c.primary.Read(lba)
		if err != nil {
			t.Fatal(err)
		}
		got, err := c.replica.Read(lba)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			return false
		}
	}
	return true
}

func countKind(cmds []string, kind string) int {
	n := 0
	for _, c := range cmds {
		if c == kind {
			n++
		}
	}
	return n
}

// Production order: the rebuilt replica is published healthy only after a
// durable ack at or above A, and DurableAckR is the maximum over those
// facts, so stale acks that come later cannot start a catch-up below A.
func TestAdapter_ProgressAfterRebuild_StaleAcksAfterHealthy(t *testing.T) {
	c := newProgressCluster(t)
	c.assign()
	c.inSync(t, "the first rebuild", progressBound)
	_, _, rebuiltAt := c.primary.Boundaries()
	before := len(c.a.CommandLog())

	c.write(t, 8, 3, 0x30)
	// The primary retains from the middle of what the rebuild sent.
	c.staleAcks(0, rebuiltAt/2)
	took := c.inSync(t, "after stale acks", progressBound)

	after := c.a.CommandLog()[before:]
	fromLSNs := c.exec.catchUpFromLSNs()
	extraRebuilds := countKind(after, "StartRebuild")
	t.Logf("rebuilt at %d; catch-ups from %v; extra rebuilds %d; in sync after %s; commands %s",
		rebuiltAt, fromLSNs, extraRebuilds, took, strings.Join(after, ","))
	for _, f := range fromLSNs {
		if f <= rebuiltAt {
			t.Errorf("a catch-up started at %d, at or below the rebuilt LSN %d", f, rebuiltAt)
		}
	}
	if extraRebuilds != 0 {
		t.Errorf("extra rebuilds = %d, want 0", extraRebuilds)
	}
}

// The window: between the rebuild's close and its post-close durable ack,
// DurableAckR is still the pre-rebuild value. The executor's own acks are held
// back so stale acks arrive there: one below the primary's retention floor
// (the engine asks for a rebuild) and one within the WAL (the stall asks for
// a catch-up from below A). Either way the replica must reach in sync within
// the bound once acks flow again, with no rebuild after the first: a rebuild
// copies the whole volume. The catch-up starts, their failures and the
// extra rebuilds are reported as numbers.
func TestAdapter_ProgressAfterRebuild_StaleAcksInTheWindow(t *testing.T) {
	for _, tc := range []struct {
		name          string
		durable, tail func(rebuiltAt, tail uint64) uint64
	}{
		// The primary retains from the middle of what the rebuild sent:
		// an ack at 0 is below its retention, A is not.
		{"below retention",
			func(uint64, uint64) uint64 { return 0 },
			func(rebuiltAt, _ uint64) uint64 { return rebuiltAt / 2 }},
		// The ack reports the primary retaining from 1: an ack one below
		// A is within the WAL.
		{"within the WAL",
			func(rebuiltAt, _ uint64) uint64 { return rebuiltAt - 1 },
			func(uint64, uint64) uint64 { return 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newProgressCluster(t)
			c.exec.holdAcks(true)
			c.assign()
			start := time.Now()
			for c.exec.rebuildsClosed() == 0 {
				if time.Since(start) > progressBound {
					t.Fatalf("the first rebuild did not close: commands=%v", c.a.CommandLog())
				}
				time.Sleep(20 * time.Millisecond)
			}
			time.Sleep(50 * time.Millisecond) // the adapter applies the close
			_, tail, rebuiltAt := c.primary.Boundaries()
			if mode := c.a.Projection().Mode; mode == engine.ModeHealthy {
				t.Fatalf("precondition: published healthy at %d with the post-close ack held", rebuiltAt)
			}
			before := len(c.a.CommandLog())

			c.write(t, 8, 3, 0x30)
			stale, ackTail := tc.durable(rebuiltAt, tail), tc.tail(rebuiltAt, tail)
			if stale >= rebuiltAt {
				t.Fatalf("precondition: stale ack %d is not below the rebuilt LSN %d", stale, rebuiltAt)
			}
			c.staleAcks(stale, ackTail)
			asked := append([]string(nil), c.a.CommandLog()[before:]...)

			c.exec.holdAcks(false)
			took, synced := c.reachesSync(t, progressBound)

			after := c.a.CommandLog()[before:]
			fromLSNs := c.exec.catchUpFromLSNs()
			failed := c.exec.catchUpsFailed()
			extraRebuilds := countKind(after, "StartRebuild")
			t.Logf("PROGRESS rebuilt_at=%d stale_ack=%d first_asked=%v catchup_from_lsns=%v catchups_failed=%d extra_rebuilds=%d in_sync=%t after=%s mode=%s commands=%s",
				rebuiltAt, stale, asked, fromLSNs, failed, extraRebuilds, synced, took, c.a.Projection().Mode, strings.Join(after, ","))
			if !synced {
				t.Errorf("not in sync within %s after a rebuild at %d and a stale ack %d", progressBound, rebuiltAt, stale)
			}
			if extraRebuilds != 0 {
				t.Errorf("extra rebuilds = %d after a rebuild at %d, want 0 (stale ack %d; catch-ups from %v, %d failed)",
					extraRebuilds, rebuiltAt, stale, fromLSNs, failed)
			}
		})
	}
}

// progressExecutor records catch-up starts and session closes, and can hold
// back the executor's own durable acks until the gate opens.
type progressExecutor struct {
	*transport.BlockExecutor
	mu       sync.Mutex
	fromLSNs []uint64
	catchUps map[uint64]bool // sessionID -> catch-up
	failed   int
	rebuilt  int
	hold     bool
	held     []adapter.DurableAckResult
	ackFn    adapter.OnDurableAck
}

func (e *progressExecutor) StartCatchUp(replicaID string, sessionID, epoch, endpointVersion, fromLSN, frontierHint uint64) error {
	e.mu.Lock()
	e.fromLSNs = append(e.fromLSNs, fromLSN)
	if e.catchUps == nil {
		e.catchUps = make(map[uint64]bool)
	}
	e.catchUps[sessionID] = true
	e.mu.Unlock()
	return e.BlockExecutor.StartCatchUp(replicaID, sessionID, epoch, endpointVersion, fromLSN, frontierHint)
}

func (e *progressExecutor) SetOnSessionClose(fn adapter.OnSessionClose) {
	e.BlockExecutor.SetOnSessionClose(func(r adapter.SessionCloseResult) {
		e.mu.Lock()
		switch {
		case e.catchUps[r.SessionID] && !r.Success:
			e.failed++
		case !e.catchUps[r.SessionID] && r.Success:
			e.rebuilt++
		}
		e.mu.Unlock()
		fn(r)
	})
}

func (e *progressExecutor) SetOnDurableAck(fn adapter.OnDurableAck) {
	e.mu.Lock()
	e.ackFn = fn
	e.mu.Unlock()
	e.BlockExecutor.SetOnDurableAck(func(r adapter.DurableAckResult) {
		e.mu.Lock()
		if e.hold {
			e.held = append(e.held, r)
			e.mu.Unlock()
			return
		}
		e.mu.Unlock()
		fn(r)
	})
}

// holdAcks(false) delivers the acks held back, in order: a session's
// post-close ack is sent once, so dropping it would leave the replica
// unpublished.
func (e *progressExecutor) holdAcks(on bool) {
	e.mu.Lock()
	e.hold = on
	var held []adapter.DurableAckResult
	if !on {
		held, e.held = e.held, nil
	}
	fn := e.ackFn
	e.mu.Unlock()
	for _, r := range held {
		fn(r)
	}
}

func (e *progressExecutor) catchUpFromLSNs() []uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]uint64(nil), e.fromLSNs...)
}

func (e *progressExecutor) catchUpsFailed() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.failed
}

func (e *progressExecutor) rebuildsClosed() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.rebuilt
}
