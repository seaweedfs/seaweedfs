package volume

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/replication"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/transport"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// The registry hands each added peer's engine this primary's frontier at the
// add as its start position, so a probe that finds the peer above it pins a
// rebuild instead of fencing it into healthy on length.
func TestPeerAdapterRegistry_DivergentTailAboveTheFrontierAtAddIsRebuilt(t *testing.T) {
	for _, c := range []struct {
		name     string
		frontier func() (uint64, error)
		want     string
	}{
		{"frontier known", func() (uint64, error) { return 90, nil }, "StartRebuild"},
		{"frontier unknown", func() (uint64, error) { return 0, errors.New("sync failed") }, "FenceAtEpoch"},
	} {
		t.Run(c.name, func(t *testing.T) {
			reg := NewPeerAdapterRegistry("vol1", "r1")
			reg.SetFrontier(c.frontier)
			reg.OnPeerAdded(newPeerForRegistryTest(t, "r2", 2, 1))
			// The frontier was read at the add; the probe loop primes the
			// adapter when the peer is first degraded.
			if !reg.PrimePending("r2") {
				t.Fatal("r2 was not pending")
			}
			adpt := reg.AdapterFor("r2")
			if adpt == nil {
				t.Fatal("no adapter for r2")
			}
			adpt.OnProbeResult(adapter.ProbeResult{
				ReplicaID: "r2", Success: true, EndpointVersion: 1, TransportEpoch: 2,
				ReplicaFlushedLSN: 100, PrimaryTailLSN: 10, PrimaryHeadLSN: 95,
			})
			if log := strings.Join(adpt.CommandLog(), " "); !strings.Contains(log, c.want) {
				t.Fatalf("commands %q; want %s", log, c.want)
			}
		})
	}
}

// A replica ends above the position at which the primary took its role, and
// lacks the primary's last entry. If the seed barrier found it in sync, the
// entries above the start came from this primary, and the catch-up brings the
// missing one. If it was away at the seed, they are a divergent tail.
func TestAReplicaInSyncAtTheSeedIsCaughtUpWhenItComesBack(t *testing.T) {
	for _, c := range []struct {
		name   string
		inSync bool
		want   string
		not    string
	}{
		{"in sync at the seed", true, "StartCatchUp", "StartRebuild"},
		{"away at the seed", false, "StartRebuild", "StartCatchUp"},
	} {
		t.Run(c.name, func(t *testing.T) {
			primary, replica := storage.NewBlockStore(64, 4096), storage.NewBlockStore(64, 4096)
			write := func() (uint32, uint64, []byte) {
				_, _, h := primary.Boundaries()
				data := make([]byte, 4096)
				data[0] = byte(h + 1)
				lsn, err := primary.Write(uint32(h), data)
				if err != nil {
					t.Fatal(err)
				}
				return uint32(h), lsn, data
			}
			apply := func(lba uint32, lsn uint64, data []byte) {
				if err := replica.ApplyEntry(lba, data, lsn); err != nil {
					t.Fatal(err)
				}
				if _, err := replica.Sync(); err != nil {
					t.Fatal(err)
				}
			}
			for i := 0; i < 4; i++ {
				apply(write())
			}
			table := func() *transport.EpochTable {
				e, _ := transport.LoadEpochTable("", "vol1")
				_ = e.Replace([]transport.EpochRow{{Epoch: 1, FirstLSN: 1}})
				return e
			}

			addr := closedLoopbackAddr(t)
			v := replication.NewReplicationVolume("vol1", primary)
			v.SetEpochTable(table())
			t.Cleanup(func() { _ = v.Close() })
			serve := func() {
				l, err := transport.NewReplicaListener(addr, replica)
				if err != nil {
					t.Fatal(err)
				}
				l.SetEpochTable(table())
				l.Serve()
				t.Cleanup(func() { _ = v.Close(); l.Stop() }) // the primary's connection first, or Stop waits for it
			}
			reg := NewPeerAdapterRegistry("vol1", "r1")
			reg.SetFrontier(primary.Sync)
			var peer *replication.ReplicaPeer
			if err := v.ConfigurePeerLifecycleHook(func(p *replication.ReplicaPeer) { peer = p; reg.OnPeerAdded(p) }, reg.OnPeerRemoved); err != nil {
				t.Fatal(err)
			}
			if c.inSync {
				serve()
			}
			if err := v.UpdateReplicaSet(1, []replication.ReplicaTarget{{ReplicaID: "r2", DataAddr: addr, ControlAddr: addr, Epoch: 1, EndpointVersion: 1}}); err != nil {
				t.Fatal(err)
			}
			if peer.SeededInSync() != c.inSync {
				t.Fatalf("in sync at the seed: %t; want %t", peer.SeededInSync(), c.inSync)
			}

			// Two entries above the start, then one that the replica lacks.
			apply(write())
			apply(write())
			peer.Invalidate("away for a moment")
			write()
			if !c.inSync {
				serve()
			}

			if !reg.PrimePendingFor(peer) {
				t.Fatal("r2 was not pending")
			}
			adpt := reg.AdapterFor("r2")
			commands := func() string { return strings.Join(adpt.CommandLog(), " ") }
			poll := func(what string, ok func() bool) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				if err := waits.Poll(ctx, what, 10*time.Millisecond, func(context.Context) (bool, error) { return ok(), nil }); err != nil {
					t.Fatalf("%v; commands %q", err, commands())
				}
			}
			poll(c.want, func() bool { return strings.Contains(commands(), c.want) })
			if log := commands(); strings.Contains(log, c.not) {
				t.Fatalf("commands %q; want no %s", log, c.not)
			}
			if c.inSync {
				poll("r2 healthy after its catch-up", func() bool { return peer.State() == replication.ReplicaHealthy })
			}
		})
	}
}
