package component_test

import (
	"github.com/seaweedfs/seaweed-block/core/replication/component"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/transport"
	"testing"
)

// These scenarios prime an otherwise zero replica at a chosen historical
// floor. V3 requires a complete BASE anchor before any later sparse LSN.
func primeReplicaZeroBase(t *testing.T, c *component.Cluster, floor uint64) {
	t.Helper()
	s, ok := c.Replica(0).Store.(*storage.WALStore)
	if !ok || !s.FormatV3() {
		return
	}
	h, err := s.BeginBaseInstall(floor, [16]byte{0x61})
	if err != nil {
		t.Fatal(err)
	}
	if err := h.MarkBaseComplete(); err != nil {
		t.Fatal(err)
	}
}

// primeReplicaLive applies an entry through replica 0's apply gate on the
// live lane, as a live ship does, so the gate still knows it after the
// store flushes it out of the WAL.
func primeReplicaLive(t *testing.T, c *component.Cluster, lba uint32, data []byte, lsn uint64) {
	t.Helper()
	if err := c.ApplyGate(0).ApplyLive(transport.RecoveryLineage{}, lba, data, lsn); err != nil {
		t.Fatalf("prime replica lba=%d lsn=%d: %v", lba, lsn, err)
	}
}

// retainWAL keeps the primary's WAL entries readable past their checkpoint,
// so a catch-up from LSN 1 works however late it starts.
func retainWAL(s storage.LogicalStorage) storage.LogicalStorage {
	if ws, ok := s.(*storage.WALStore); ok {
		ws.SetRecoveryRetentionLSNs(uint64(component.DefaultBlocks))
	}
	return s
}

// retainWALUnder is retainWAL for a primary that has a fault wrap too.
func retainWALUnder(wrap component.PrimaryStorageWrap) component.PrimaryStorageWrap {
	return func(s storage.LogicalStorage) storage.LogicalStorage { return wrap(retainWAL(s)) }
}
