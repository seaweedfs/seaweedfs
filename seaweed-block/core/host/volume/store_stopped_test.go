package volume

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/engine"
	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/replication"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// storeOfReplication is a replication slot that speaks for a real store; the
// test says whether the peers can take over.
type storeOfReplication struct {
	*stubReplication
	volume   *replication.ReplicationVolume
	takeOver *atomic.Bool
}

func (r storeOfReplication) LocalStoreStopped() error { return r.volume.LocalStoreStopped() }
func (r storeOfReplication) AnotherCanTakeOver(replicas int) bool {
	return r.takeOver.Load() && replicas == 2
}

// hostOverAStore is a host whose replica rB is healthy at epoch 2, over a real store.
func hostOverAStore(t *testing.T) (*Host, *storage.WALStore, *durable.StorageBackend, *atomic.Bool) {
	t.Helper()
	store, err := storage.CreateWALStore(filepath.Join(t.TempDir(), "store"), 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if _, err := store.Recover(); err != nil {
		t.Fatal(err)
	}
	h, _, rep := newStubbedHost(t, "vol1", "rB", &orderingRecorder{})
	takeOver := &atomic.Bool{}
	h.view = NewAdapterProjectionView(&mutableProjector{p: engine.ReplicaProjection{Mode: engine.ModeHealthy, Epoch: 2, EndpointVersion: 1}}, "vol1", "rB", h)
	h.replicationMu.Lock()
	h.setReplicationLocked(storeOfReplication{rep, replication.NewReplicationVolume("vol1", store), takeOver})
	h.replicationMu.Unlock()
	if err := h.SetSelfFence(&switchFencer{}); err != nil {
		t.Fatal(err)
	}
	b := durable.NewStorageBackend(store, h.view, frontend.Identity{VolumeID: "vol1", ReplicaID: "rB", Epoch: 2, EndpointVersion: 1})
	b.SetOperational(true, "test")
	return h, store, b, takeOver
}

var errDisk = errors.New("injected disk error")

// A failed write or sync of the local disk stops the store for good. The
// primary of a replicated volume then serves nothing, reports io_error and
// answers blockmaster's probe that it is not ready, which makes another replica
// the primary. The command that met the error gets the answer of the later ones:
// this replica is not the one to ask. While no other replica can take over, the
// guest gets the error, and its reads go on.
func TestAPrimaryWhoseDiskFailedStepsDown(t *testing.T) {
	ctx, block := context.Background(), make([]byte, 4096)
	write := func(b *durable.StorageBackend) error { _, err := b.Write(ctx, 0, block); return err }
	sync := func(b *durable.StorageBackend) error { return b.Sync(ctx) }
	failWrites := func(s *storage.WALStore) { s.FailWALWritesForTest(errDisk) }
	failSyncs := func(s *storage.WALStore) { s.WrapSyncForTest(func(func() error) error { return errDisk }) }
	for _, c := range []struct {
		name  string
		fail  func(*storage.WALStore)
		meet  func(*durable.StorageBackend) error
		steps bool // another replica can take over
	}{
		{"a write", failWrites, write, true},
		{"a sync", failSyncs, sync, true},
		{"a write, and nobody can take over", failWrites, write, false},
		{"a sync, and nobody can take over", failSyncs, sync, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			h, store, b, takeOver := hostOverAStore(t)
			status := NewStatusServer(h.view)
			status.SetDurableStatusSource(backendStatusSource{volumeID: "vol1", b: b})
			h.SetProbeRoleSource(status.ProbeRoles)
			takeOver.Store(c.steps)
			fact := selfFact(2)
			fact.ReplicaCount = 2
			fact.Peers = []*control.ReplicaDescriptor{{ReplicaId: "rC", Epoch: 2, EndpointVersion: 1, DataAddr: "127.0.0.1:3", CtrlAddr: "127.0.0.1:4"}}
			h.applyFixtureFact(fact)
			if err := write(b); err != nil {
				t.Fatalf("the write before the error: %v", err)
			}
			if s := reportSlot(t, h); !h.probeAnswer(1).GetPrimaryReady() || !s.Eligible {
				t.Fatalf("before the error: probe %v, slot %v; want a primary that serves", h.probeAnswer(1), s)
			}

			c.fail(store)
			err := c.meet(b)
			ready, slot, why := h.probeAnswer(2).GetPrimaryReady(), reportSlot(t, h), status.statusProjection().NotReadyReason
			_, readErr := b.Read(ctx, 0, make([]byte, 4096))
			if !c.steps {
				if !errors.Is(err, errDisk) || frontend.ClassifyBackendError(ctx, err) != frontend.BackendErrorPermanent {
					t.Errorf("the command that met the error: %v; want the disk error for the guest", err)
				}
				if !ready || !slot.Eligible || why != "" || readErr != nil {
					t.Errorf("ready %t, slot %v, status %q, read %v; want it to go on", ready, slot, why, readErr)
				}
				takeOver.Store(true) // a replica is back
				err = write(b)
				takeOver.Store(false) // and it does not matter any more: it may be fenced against this primary
				ready, slot, why = h.probeAnswer(3).GetPrimaryReady(), reportSlot(t, h), status.statusProjection().NotReadyReason
				_, readErr = b.Read(ctx, 0, make([]byte, 4096))
				if !errors.Is(err, frontend.ErrStalePrimary) {
					t.Errorf("a write once another replica can take over: %v; want %v", err, frontend.ErrStalePrimary)
				}
			} else if frontend.ClassifyBackendError(ctx, err) != frontend.BackendErrorStale || !errors.Is(err, frontend.ErrEffectUncertain) || !strings.Contains(err.Error(), errDisk.Error()) {
				t.Errorf("the command that met the error: %v; want the next primary asked, and the cause named", err)
			}
			if !errors.Is(readErr, frontend.ErrStalePrimary) {
				t.Errorf("a read after the error: %v; want %v", readErr, frontend.ErrStalePrimary)
			}
			if ready || slot.Eligible || slot.UnhealthyReason != UnhealthyIOError {
				t.Errorf("blockmaster is told: ready %t, eligible %t, reason %q; want not ready, not eligible, %s", ready, slot.Eligible, slot.UnhealthyReason, UnhealthyIOError)
			}
			if !strings.Contains(why, errDisk.Error()) {
				t.Errorf("status: %q; want the disk error", why)
			}
		})
	}
}

// A supporting replica whose disk failed is not a replica to promote.
func TestAReplicaWhoseDiskFailedIsNotReadyForPromotion(t *testing.T) {
	h, store, _, _ := hostOverAStore(t)
	status := NewStatusServer(h.view)
	h.SetProbeRoleSource(status.ProbeRoles)
	primary := selfFact(2)
	primary.ReplicaId, primary.ServerId = "rA", "another-server"
	h.applyFixtureFact(primary)
	if err := h.fenceSelf(selfRoleReplica, 2); err != nil {
		t.Fatal(err)
	}
	if s, role := reportSlot(t, h), status.statusProjection().ReplicationRole; !h.probeAnswer(1).GetReplicaReady() || !s.Eligible || role != ReplicationRoleReady {
		t.Fatalf("before the error: probe %v, slot %v, role %s; want a replica that is ready", h.probeAnswer(1), s, role)
	}
	store.FailWALWritesForTest(errDisk)
	if _, err := store.Write(0, make([]byte, 4096)); !errors.Is(err, errDisk) {
		t.Fatalf("a write of the store: %v; want %v", err, errDisk)
	}
	if s := reportSlot(t, h); h.probeAnswer(2).GetReplicaReady() || s.Eligible || s.UnhealthyReason != UnhealthyIOError {
		t.Errorf("after the error: ready %t, eligible %t, reason %q; want not ready, not eligible, %s", h.probeAnswer(2).GetReplicaReady(), s.Eligible, s.UnhealthyReason, UnhealthyIOError)
	}
	// An operator who looks for a replacement reads the status, not the probe.
	if role := status.statusProjection().ReplicationRole; role != ReplicationRoleNotReady {
		t.Errorf("status after the error: role %s, want %s", role, ReplicationRoleNotReady)
	}
}
