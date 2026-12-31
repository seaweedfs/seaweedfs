package replication

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A write during a membership change is dispatched to no peer. The next sync
// sends it to a replica that stays, instead of degrading that replica for it.
func TestSyncSendsAWriteThatNoPeerWasOffered(t *testing.T) {
	ctx := context.Background()
	_, _, listener := setupPeerWithRealReplica(t)
	store := storage.NewBlockStore(64, 4096)
	v := NewReplicationVolume("v1", store)
	t.Cleanup(func() { _ = v.Close() })
	v.SetDurabilityMode(DurabilitySyncAll)
	if err := v.UpdateReplicaSet(1, []ReplicaTarget{targetFor("r1", listener.Addr(), 1, 1)}); err != nil {
		t.Fatal(err)
	}
	write := func(updating bool) uint64 {
		t.Helper()
		v.mu.Lock()
		v.membershipUpdating = updating
		v.mu.Unlock()
		data := make([]byte, 4096)
		lsn, err := store.Write(1, data)
		if err != nil {
			t.Fatal(err)
		}
		if err := v.OnLocalWrite(ctx, LocalWrite{LBA: 1, LSN: lsn, Data: data}); (err != nil) != updating {
			t.Fatalf("write %d, membership updating %v: %v", lsn, updating, err)
		}
		v.mu.Lock()
		v.membershipUpdating = false
		v.mu.Unlock()
		return lsn
	}
	for _, updating := range []bool{false, true, false} {
		if err := v.Sync(ctx, write(updating)); err != nil {
			t.Fatalf("sync of a write, membership updating %v: %v", updating, err)
		}
	}
	v.mu.Lock()
	peer := v.peers["r1"]
	v.mu.Unlock()
	if s := peer.State(); s != ReplicaHealthy {
		t.Fatalf("the replica is %s, want healthy", s)
	}
}
