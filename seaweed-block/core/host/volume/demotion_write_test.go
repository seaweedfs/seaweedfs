package volume

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/engine"
	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/replication"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/transport"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// heldStore holds the next write of the guest just before the store takes
// it, as a stalled disk or a full log does.
type heldStore struct {
	*storage.WALStore
	hold atomic.Bool
	gate *waits.Gate
}

func (s *heldStore) WriteContext(ctx context.Context, lba uint32, data []byte) (uint64, error) {
	if s.hold.CompareAndSwap(true, false) {
		s.gate.Arrive()
	}
	return s.WALStore.WriteContext(ctx, lba, data)
}

// r1 is made a replica while a write that it admitted as the primary is on
// its way to the store. r2 numbers the entries now. The write must not take
// one of r2's LSNs: r1 would refuse the entry that r2 wrote there, and be in
// sync by (epoch, end) all the same.
func TestAWriteInFlightAtADemotionTakesNoLSNOfTheNextPrimary(t *testing.T) {
	const blockSize, blocks = 4096, 8
	block := func(b byte) []byte { return bytes.Repeat([]byte{b}, blockSize) }
	ctx, cancel := waits.Deadline(t, t.Context(), 30*time.Second)
	defer cancel()

	var stores [2]*storage.WALStore
	var tables [2]*transport.EpochTable
	for i := range stores {
		s, err := storage.CreateWALStore(filepath.Join(t.TempDir(), "v1.wal"), blocks, blockSize)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		for lba := uint32(0); lba < blocks; lba++ {
			if err := s.ApplyEntry(lba, block('a'), uint64(lba)+1); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := s.Sync(); err != nil {
			t.Fatal(err)
		}
		if tables[i], err = transport.LoadEpochTable("", "v1"); err != nil {
			t.Fatal(err)
		}
		if err := tables[i].Replace([]transport.EpochRow{{Epoch: 1, FirstLSN: 1}}); err != nil {
			t.Fatal(err)
		}
		stores[i] = s
	}

	// r1 is the primary at epoch 1 and serves.
	h, err := New(Config{MasterAddr: "127.0.0.1:1", ServerID: "s1", VolumeID: "v1", ReplicaID: "r1", DataAddr: "127.0.0.1:19403", CtrlAddr: "127.0.0.1:19404"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	listener, err := transport.NewReplicaListenerWithFloorAndApplyHook(closedLoopbackAddr(t), stores[0], "v1", "", replication.NewReplicaApplyGate(stores[0]))
	if err != nil {
		t.Fatal(err)
	}
	listener.SetEpochTable(tables[0])
	if err := h.SetSelfFence(listener); err != nil {
		t.Fatal(err)
	}
	r1 := replication.NewReplicationVolume("v1", stores[0])
	r1.UseLegacyExecutors()
	r1.SetEpochTable(tables[0])
	t.Cleanup(func() { _ = r1.Close() })
	if err := h.SetReplicationVolume(r1); err != nil {
		t.Fatal(err)
	}
	h.view = NewAdapterProjectionView(&mutableProjector{p: engine.ReplicaProjection{Mode: engine.ModeHealthy, Epoch: 1, EndpointVersion: 1}}, "v1", "r1", h)
	h.applyFact(primaryLine(1))
	listener.Serve()
	held := &heldStore{WALStore: stores[0], gate: waits.NewGate(t)}
	backend := durable.NewStorageBackend(held, h.view, frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1})
	backend.SetOperational(true, "test")
	held.hold.Store(true)
	wrote := make(chan error, 1)
	go func() {
		_, err := backend.Write(ctx, 5*blockSize, block('x'))
		wrote <- err
	}()
	if err := held.gate.Arrived(ctx, "the guest's write is admitted"); err != nil {
		t.Fatal(err)
	}

	// The master makes r2 the primary at epoch 2, and r1 a replica.
	h.applyFact(&control.AssignmentFact{
		VolumeId: "v1", ReplicaId: "r2", Epoch: 2, EndpointVersion: 1, DataAddr: "127.0.0.1:19503", CtrlAddr: "127.0.0.1:19504", ServerId: "s2", PeerSetGeneration: 2,
		Peers: []*control.ReplicaDescriptor{{ReplicaId: "r1", Epoch: 2, EndpointVersion: 1, DataAddr: "127.0.0.1:19403", CtrlAddr: "127.0.0.1:19404"}},
	})
	r2 := replication.NewReplicationVolume("v1", stores[1])
	r2.UseLegacyExecutors()
	r2.SetEpochTable(tables[1])
	r2.SetDurabilityMode(replication.DurabilitySyncQuorum)
	t.Cleanup(func() { _ = r2.Close(); listener.Stop() })
	var peer *replication.ReplicaPeer
	if err := r2.ConfigurePeerLifecycleHook(func(p *replication.ReplicaPeer) { peer = p }, func(string) {}); err != nil {
		t.Fatal(err)
	}
	if err := r2.UpdateReplicaSet(2, []replication.ReplicaTarget{{ReplicaID: "r1", DataAddr: listener.Addr(), ControlAddr: listener.Addr(), Epoch: 2, EndpointVersion: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := tables[1].Note(2, stores[1].NextLSN()); err != nil { // as its ingress does when it takes the role
		t.Fatal(err)
	}
	start, err := r2.WriteEpochStart(ctx, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := r2.Sync(ctx, start); err != nil {
		t.Fatalf("fixture: r1 does not take the first entry of epoch 2: %v", err)
	}

	held.gate.Release()
	writeErr, err := waits.Recv(ctx, "the guest's write ends", wrote)
	if err != nil {
		t.Fatal(err)
	}

	// A guest of r2 writes another block.
	lsn, err := stores[1].Write(6, block('n'))
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(r2.Observe(ctx, 6, lsn, block('n')), r2.Sync(ctx, lsn)); err != nil {
		t.Logf("r1 refuses the entry at %d: %v", lsn, err)
		NewPeerCommandExecutor(peer).PublishHealthy("r1") // what the next probe comes to: r1 ends at the same LSN
		if err := r2.Sync(ctx, lsn); err != nil {
			t.Fatalf("r1 is %s and does not acknowledge the write: %v", peer.State(), err)
		}
	}
	for lba := uint32(0); lba < blocks; lba++ {
		got, err := stores[0].Read(lba)
		if err != nil {
			t.Fatal(err)
		}
		want, err := stores[1].Read(lba)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("r1 acknowledged everything and is %s, but its block %d is %q; want %q", peer.State(), lba, got[:1], want[:1])
		}
	}
	if !errors.Is(writeErr, frontend.ErrStalePrimary) {
		t.Errorf("the write admitted before the demotion ended with: %v; want %v", writeErr, frontend.ErrStalePrimary)
	}
}
