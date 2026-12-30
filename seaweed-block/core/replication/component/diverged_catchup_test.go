package component_test

import (
	"bytes"
	"context"
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/replication/component"
	"github.com/seaweedfs/seaweed-block/core/transport"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// The replica was the primary of epoch 1 and wrote 4 and 5, which nobody else
// has. This primary took over after 3. The replica's end is within its log, so
// the engine chooses a catch-up. That finds the other history, and the engine
// rebuilds the replica: it ends with this primary's blocks and none of its own.
func TestDualLane_AReplicaWithAnotherHistoryIsRebuilt(t *testing.T) {
	component.RunSubstrate(t, "memorywal", component.MemoryWAL, func(t *testing.T, c *component.Cluster) {
		c.WithReplicas(1).WithEngineDrivenRecovery().WithDualLaneRecovery().Start()
		block := func(b byte) []byte { return bytes.Repeat([]byte{b}, len(readBlock(t, c.Primary().Store, 0))) }
		for lba := uint32(0); lba < 7; lba++ {
			lsn := c.PrimaryWrite(lba, block(byte(lba+1)))
			if lba < 3 {
				c.ReplicaApply(0, lba, block(byte(lba+1)), lsn)
			}
		}
		c.ReplicaApply(0, 20, block(0xEE), 4)
		c.ReplicaApply(0, 21, block(0xEE), 5)
		c.PrimarySync()
		if _, err := c.Replica(0).Store.Sync(); err != nil {
			t.Fatal(err)
		}
		table := func(rows ...transport.EpochRow) *transport.EpochTable {
			tb, _ := transport.LoadEpochTable("", "v1")
			if err := tb.Replace(rows); err != nil {
				t.Fatal(err)
			}
			return tb
		}
		c.Replica(0).Listener.SetEpochTable(table(transport.EpochRow{Epoch: 1, FirstLSN: 1}))
		c.BlockExecutor(0).SetEpochTable(table(transport.EpochRow{Epoch: 1, FirstLSN: 1}, transport.EpochRow{Epoch: 2, FirstLSN: 4}))

		addr := c.Replica(0).Addr
		c.DriveAssignment(0, adapter.AssignmentInfo{VolumeID: "v1", ReplicaID: "replica-0", Epoch: 2, EndpointVersion: 1, DataAddr: addr, CtrlAddr: addr})
		c.DriveProbeResult(0, adapter.ProbeResult{ReplicaID: "replica-0", Success: true, EndpointVersion: 1, TransportEpoch: 2,
			ReplicaFlushedLSN: 5, PrimaryTailLSN: 1, PrimaryHeadLSN: 7})

		ctx, cancel := waits.Deadline(t, context.Background(), 10*time.Second)
		defer cancel()
		if err := waits.Poll(ctx, "the recovery of replica-0 has completed", 10*time.Millisecond, func(context.Context) (bool, error) {
			for _, e := range c.Adapter(0).Trace() {
				if e.Step == "event" && e.Detail == "SessionClosedCompleted" {
					return true, nil
				}
			}
			return false, nil
		}); err != nil {
			t.Fatalf("%v; commands %v", err, c.Adapter(0).CommandLog())
		}
		c.AssertReplicaConverged(0)
		for _, lba := range []uint32{20, 21} {
			if got := readBlock(t, c.Replica(0).Store, lba); !bytes.Equal(got, block(0)) {
				t.Errorf("block %d of the replica is still its own (%#x)", lba, got[0])
			}
		}
		if log := c.Adapter(0).CommandLog(); !slices.Contains(log, "StartCatchUp") || !slices.Contains(log, "StartRebuild") {
			t.Errorf("commands %v; want a catch-up, then a rebuild", log)
		}
	})
}

func readBlock(t *testing.T, store interface{ Read(uint32) ([]byte, error) }, lba uint32) []byte {
	t.Helper()
	b, err := store.Read(lba)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
