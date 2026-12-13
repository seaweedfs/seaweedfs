package component_test

import (
	"testing"

	"github.com/seaweedfs/seaweed-block/core/replication/component"
)

// A catch-up scans [FromLSN, head): on memorywal the entry at FromLSN
// (here LSN 1, an empty replica's next LSN) must reach the replica.
func TestMemoryWALCatchUpShipsTheFromLSNEntry(t *testing.T) {
	component.RunSubstrate(t, "memorywal", component.MemoryWAL, func(t *testing.T, c *component.Cluster) {
		c.WithReplicas(1).Start()
		c.PrimaryWriteN(4)
		c.PrimarySync()

		result := c.CatchUpReplica(0)
		if !result.Success {
			t.Fatalf("catch-up: %s", result.FailReason)
		}
		if !candidateMatchesPrimary(t, c, 0, 4) {
			t.Fatal("replica must match the primary after a catch-up from LSN 1, including the LBA LSN 1 wrote")
		}
	})
}
