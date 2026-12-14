package replication

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/transport"
)

// Configured names what a volume still lacks for publication (the executor
// choice, the epoch table) and is nil once both are installed, for the
// legacy and the dual-lane executor alike.
func TestConfiguredNamesWhatIsMissing(t *testing.T) {
	newVolume := func(t *testing.T) *ReplicationVolume {
		s, err := storage.CreateWALStore(filepath.Join(t.TempDir(), "p.wal"), 64, 4096)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		v := NewReplicationVolume("v1", s)
		t.Cleanup(func() { _ = v.Close() })
		return v
	}
	table := func(t *testing.T) *transport.EpochTable {
		tb, err := transport.LoadEpochTable("", "v1")
		if err != nil {
			t.Fatal(err)
		}
		return tb
	}
	v := newVolume(t)
	err := v.Configured()
	if !errors.Is(err, ErrNotConfigured) || !strings.Contains(err.Error(), "executor factory, epoch table not installed") {
		t.Fatalf("a new volume: Configured = %v; want both missing", err)
	}
	v.UseLegacyExecutors()
	if err := v.Configured(); !errors.Is(err, ErrNotConfigured) || !strings.Contains(err.Error(), "epoch table not installed") || strings.Contains(err.Error(), "executor") {
		t.Fatalf("legacy executors, no table: Configured = %v; want only the epoch table missing", err)
	}
	v.SetEpochTable(table(t))
	if err := v.Configured(); err != nil {
		t.Fatalf("legacy executors and a table: Configured = %v; want nil", err)
	}

	d := newVolume(t)
	d.SetEpochTable(table(t))
	d.SetDualLaneExecutorFactory(func(s storage.LogicalStorage, addr, _ string) *transport.BlockExecutor {
		return transport.NewBlockExecutor(s, addr)
	})
	if err := d.Configured(); err != nil {
		t.Fatalf("a dual-lane factory and a table: Configured = %v; want nil", err)
	}
}
