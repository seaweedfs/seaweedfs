//go:build linux

package lifecycle

import (
	"testing"
	"time"
)

func TestUnchangedNodeRestartDoesNotRefreshAStaleObservation(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UTC()
	oldSeen := now.Add(-2 * time.Hour)
	reg := NodeRegistration{ServerID: "node", Addr: "127.0.0.1:19001", SeenAt: oldSeen}
	store, err := OpenNodeInventoryStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.RegisterNode(reg); err != nil {
		t.Fatal(err)
	}
	store, err = OpenNodeInventoryStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	reg.SeenAt = time.Time{} // cluster-spec registrations have no observation time
	if _, err := store.RegisterNode(reg); err != nil {
		t.Fatal(err)
	}
	got, ok := store.GetNodeSnapshot("node")
	if !ok {
		t.Fatal("node missing after re-import")
	}
	intent := PlacementIntent{VolumeID: "volume", DesiredRF: 1, Slots: []PlacementSlotIntent{{ServerID: "node", PoolID: "pool", Source: PlacementSourceBlankPool}}}
	verified := VerifyPlacementIntent(intent, []NodeRegistration{got}, VerificationConfig{Now: now, FreshnessWindow: time.Hour})
	if verified.Verified || verified.Reason != VerifyReasonStaleObservation {
		t.Fatalf("restart laundered a stale node fresh: seen=%s result=%+v", got.SeenAt, verified)
	}
	if !got.SeenAt.Equal(oldSeen) {
		t.Fatalf("observation changed: got %s want %s", got.SeenAt, oldSeen)
	}
	// An explicit timestamp on otherwise identical declarative input cannot
	// impersonate a heartbeat either.
	reg.SeenAt = now
	if _, err := store.RegisterNode(reg); err != nil {
		t.Fatal(err)
	}
	got, _ = store.GetNodeSnapshot("node")
	if !got.SeenAt.Equal(oldSeen) {
		t.Fatal("timestamp-only registration refreshed the observation")
	}
	reopened, err := OpenNodeInventoryStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	got, _ = reopened.GetNodeSnapshot("node")
	if !got.SeenAt.Equal(oldSeen) {
		t.Fatal("reloaded observation did not retain its original time")
	}
}

func TestChangedNodeImportDoesNotRefreshAStaleObservation(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UTC()
	oldSeen := now.Add(-2 * time.Hour)
	store, err := OpenNodeInventoryStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	reg := NodeRegistration{ServerID: "node", Addr: "127.0.0.1:19001", SeenAt: oldSeen, Pools: []StoragePool{{PoolID: "pool", BlockSize: 4096, TotalBytes: 1 << 30}}}
	if _, err := store.RegisterNode(reg); err != nil {
		t.Fatal(err)
	}
	store, err = OpenNodeInventoryStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	reg.SeenAt = time.Time{}
	reg.Pools = []StoragePool{{PoolID: "pool", BlockSize: 4096, TotalBytes: 2 << 30}}
	if err := store.ImportNodes([]NodeRegistration{reg}); err != nil {
		t.Fatal(err)
	}
	got, ok := store.GetNodeSnapshot("node")
	if !ok || got.Pools[0].TotalBytes != 2<<30 {
		t.Fatalf("changed declaration not imported: %+v", got)
	}
	if !got.SeenAt.Equal(oldSeen) {
		t.Fatalf("changed declaration refreshed the observation: got %s want %s", got.SeenAt, oldSeen)
	}
	intent := PlacementIntent{VolumeID: "volume", DesiredRF: 1, Slots: []PlacementSlotIntent{{ServerID: "node", PoolID: "pool", Source: PlacementSourceBlankPool}}}
	verified := VerifyPlacementIntent(intent, []NodeRegistration{got}, VerificationConfig{Now: now, FreshnessWindow: time.Hour})
	if verified.Verified || verified.Reason != VerifyReasonStaleObservation {
		t.Fatalf("restart laundered a stale node fresh: %+v", verified)
	}
}
