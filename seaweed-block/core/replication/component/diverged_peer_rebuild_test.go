package component_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/host/volume"
	"github.com/seaweedfs/seaweed-block/core/recovery"
	"github.com/seaweedfs/seaweed-block/core/replication"
	"github.com/seaweedfs/seaweed-block/core/replication/component"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/transport"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// The replica was the primary of epoch 1 and wrote some entries after 3, which
// nobody else has. This primary took over after 3 and finds that in the barrier
// of its promotion: the replica needs a rebuild. The volume, its probe loop and
// its engine, wired as in blockvolume, have to give it one: it ends with this
// primary's blocks, is healthy and counts for a sync.
func TestDualLane_AReplicaFoundDivergedAtThePromotionIsRebuilt(t *testing.T) {
	for _, tc := range []struct {
		name string
		own  int
	}{{"it ends below the primary", 2}, {"it ends where the primary does", 4}} {
		t.Run(tc.name, func(t *testing.T) {
			component.RunMatrix(t, func(t *testing.T, c *component.Cluster) {
				c.WithReplicas(1).Start()
				primary, replica := c.Primary().Store, c.Replica(0)
				block := func(b byte) []byte { return bytes.Repeat([]byte{b}, len(readBlock(t, primary, 0))) }
				for lba := uint32(0); lba < 7; lba++ {
					if lsn := c.PrimaryWrite(lba, block(byte(lba+1))); lba < 3 {
						c.ReplicaApply(0, lba, block(byte(lba+1)), lsn)
					}
				}
				for i := 0; i < tc.own; i++ {
					c.ReplicaApply(0, uint32(20+i), block(0xEE), uint64(4+i))
				}
				head := c.PrimarySync()
				if _, err := replica.Store.Sync(); err != nil {
					t.Fatal(err)
				}
				table := func(rows ...transport.EpochRow) *transport.EpochTable {
					tb, _ := transport.LoadEpochTable("", "v1")
					if err := tb.Replace(rows); err != nil {
						t.Fatal(err)
					}
					return tb
				}
				replica.Listener.SetEpochTable(table(transport.EpochRow{Epoch: 1, FirstLSN: 1}))
				ctx, cancel := waits.Deadline(t, context.Background(), 20*time.Second)
				t.Cleanup(cancel)
				rebuilds := waits.Listen(t)
				go recovery.NewReplicaBridgeWithGate(replica.Store, replica.Listener).AcceptDualLaneLoop(ctx, rebuilds)

				v := replication.NewReplicationVolume("v1", primary)
				t.Cleanup(func() { _ = v.Close() })
				v.SetDurabilityMode(replication.DurabilitySyncQuorum)
				v.SetEpochTable(table(transport.EpochRow{Epoch: 1, FirstLSN: 1}, transport.EpochRow{Epoch: 2, FirstLSN: 4}))
				coord := recovery.NewPeerShipCoordinator()
				v.SetDualLaneExecutorFactory(func(s storage.LogicalStorage, addr, id string) *transport.BlockExecutor {
					return transport.NewBlockExecutorWithDualLane(s, addr, rebuilds.Addr().String(), coord, recovery.ReplicaID(id))
				})
				adapters := volume.NewPeerAdapterRegistry("v1", "r2")
				adapters.SetFrontier(primary.Sync)
				if err := v.ConfigurePeerLifecycleHook(adapters.OnPeerAdded, adapters.OnPeerRemoved); err != nil {
					t.Fatal(err)
				}
				if err := v.ConfigureProbeLoop(replication.ProbeLoopConfig{Interval: 10 * time.Millisecond, MaxConcurrent: 1, CooldownBase: 10 * time.Millisecond, CooldownCap: 100 * time.Millisecond},
					volume.ProductionProbeFnWithPrime(adapters.AdapterForPeer, adapters.PrimePendingFor), time.Now); err != nil {
					t.Fatal(err)
				}
				if err := v.UpdateReplicaSet(1, []replication.ReplicaTarget{{ReplicaID: "r1", DataAddr: replica.Addr, ControlAddr: replica.Addr, Epoch: 2, EndpointVersion: 1}}); err != nil {
					t.Fatal(err)
				}
				state := func() string { return v.PeerStatuses()[0].State }
				if s := state(); s != "needs_rebuild" {
					t.Fatalf("fixture: the peer is %s after the promotion's barrier; want needs_rebuild", s)
				}

				if err := v.StartProbeLoop(); err != nil {
					t.Fatal(err)
				}

				if err := waits.Poll(ctx, "the peer is healthy", 10*time.Millisecond, func(context.Context) (bool, error) { return state() == "healthy", nil }); err != nil {
					t.Fatalf("%v: it is %s", err, state())
				}
				c.AssertReplicaConverged(0)
				if got := readBlock(t, replica.Store, 20); !bytes.Equal(got, block(0)) {
					t.Errorf("block 20 of the replica is still its own (%#x)", got[0])
				}
				if err := v.Sync(ctx, head); err != nil {
					t.Errorf("a sync that needs the replica: %v", err)
				}
			})
		})
	}
}
