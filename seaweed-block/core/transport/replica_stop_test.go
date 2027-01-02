package transport

import (
	"context"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// gatedSyncStore holds every Sync at a gate: a slow disk.
type gatedSyncStore struct {
	*storage.BlockStore
	gate *waits.Gate
}

func (s *gatedSyncStore) Sync() (uint64, error) {
	s.gate.Arrive()
	return s.BlockStore.Sync()
}

// stopInBackground calls Stop and returns a channel closed when it returned.
func stopInBackground(l *ReplicaListener) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		l.Stop()
	}()
	return done
}

// serveReplica serves store on a listener the test stops itself.
func serveReplica(t *testing.T, store storage.LogicalStorage) *ReplicaListener {
	t.Helper()
	l := &ReplicaListener{store: store, listener: waits.Listen(t), stopCh: make(chan struct{}), conns: make(map[net.Conn]struct{})}
	l.Serve()
	return l
}

// TestAReplicaStopsWhileItsPrimaryStaysConnected: a live primary keeps its
// connections open, so Stop must not wait for it to close them.
func TestAReplicaStopsWhileItsPrimaryStaysConnected(t *testing.T) {
	l := serveReplica(t, storage.NewBlockStore(64, 4096))
	conn := g2Dial(t, l.Addr()) // closed only after the test body
	if err := WriteMsg(conn, MsgProbeReq, EncodeProbeReq(ProbeRequest{Lineage: g2ProbeLineage})); err != nil {
		t.Fatal(err)
	}
	if typ, _, err := ReadMsg(conn); err != nil || typ != MsgProbeResp {
		t.Fatalf("probe: type=0x%02x err=%v", typ, err)
	}

	ctx, cancel := waits.Deadline(t, context.Background(), 10*time.Second)
	defer cancel()
	if err := waits.Closed(ctx, "Stop to return with the primary still connected", stopInBackground(l)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ReadMsg(conn); err == nil {
		t.Fatal("a stopped replica still answers on an old connection")
	}
}

// TestAStoppingReplicaFinishesTheBarrierItIsOn: Stop waits for the frame a
// handler is on, and the primary gets its reply.
func TestAStoppingReplicaFinishesTheBarrierItIsOn(t *testing.T) {
	gate := waits.NewGate(t)
	store := &gatedSyncStore{BlockStore: storage.NewBlockStore(64, 4096), gate: gate}
	l := serveReplica(t, store)
	conn := g2Dial(t, l.Addr())
	lineage := RecoveryLineage{SessionID: 1, Epoch: 1, EndpointVersion: 1, TargetLSN: 1}
	if err := WriteMsg(conn, MsgShipEntry, g2ShipPayload(lineage, 1)); err != nil {
		t.Fatal(err)
	}
	if err := WriteMsg(conn, MsgBarrierReq, EncodeLineage(lineage)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := waits.Deadline(t, context.Background(), 10*time.Second)
	defer cancel()
	if err := gate.Arrived(ctx, "the barrier's sync"); err != nil {
		t.Fatal(err)
	}

	stopped := stopInBackground(l)
	if err := waits.Closed(ctx, "the stop to begin", l.stopCh); err != nil {
		t.Fatal(err)
	}
	if err := waits.Absent(ctx, "Stop returned with a barrier under way", 100*time.Millisecond, func() bool {
		select {
		case <-stopped:
			return true
		default:
			return false
		}
	}); err != nil {
		t.Fatal(err)
	}
	gate.Release()
	typ, payload, err := ReadMsg(conn)
	if err != nil || typ != MsgBarrierResp {
		t.Fatalf("the barrier under way at Stop: type=0x%02x err=%v, want its reply", typ, err)
	}
	if resp, err := DecodeBarrierResp(payload); err != nil || resp.AchievedLSN != 1 {
		t.Fatalf("barrier reply %+v err=%v, want LSN 1", resp, err)
	}
	if err := waits.Closed(ctx, "Stop to return after the barrier", stopped); err != nil {
		t.Fatal(err)
	}
}

// TestAReplicaStoppedDuringARebuildStillNeedsOne: a rebuild that Stop cuts
// leaves the same mark on disk as one that a crash cuts.
func TestAReplicaStoppedDuringARebuildStillNeedsOne(t *testing.T) {
	path := filepath.Join(t.TempDir(), "v1.epoch-table")
	table, err := LoadEpochTable(path, "v1")
	if err != nil {
		t.Fatal(err)
	}
	if err := table.Replace([]EpochRow{{Epoch: 1, FirstLSN: 1}}); err != nil {
		t.Fatal(err)
	}
	l := &ReplicaListener{store: storage.NewBlockStore(64, 4096), listener: waits.Listen(t), stopCh: make(chan struct{}), conns: make(map[net.Conn]struct{})}
	l.SetEpochTable(table)
	l.Serve()
	conn := g2Dial(t, l.Addr())
	lineage := RecoveryLineage{SessionID: 1, Epoch: 2, EndpointVersion: 1, TargetLSN: 9}
	if err := WriteMsg(conn, MsgRebuildBlock, EncodeRebuildBlock(lineage, 0, make([]byte, 4096))); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := waits.Deadline(t, context.Background(), 10*time.Second)
	defer cancel()
	if err := waits.Poll(ctx, "the rebuild to begin", 5*time.Millisecond, func(context.Context) (bool, error) { return table.Invalid(), nil }); err != nil {
		t.Fatal(err)
	}

	if err := waits.Closed(ctx, "Stop to return during a rebuild", stopInBackground(l)); err != nil {
		t.Fatal(err)
	}
	again, err := LoadEpochTable(path, "v1")
	if err != nil {
		t.Fatal(err)
	}
	if !again.Invalid() {
		t.Fatal("after a restart the store passes for complete")
	}
}
