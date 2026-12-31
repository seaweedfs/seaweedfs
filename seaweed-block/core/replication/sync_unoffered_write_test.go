package replication

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage/memorywal"
)

// A write during a membership change is dispatched to no peer. The next sync
// sends it to a replica that stays, instead of degrading that replica for it.
func TestSyncSendsAWriteThatNoPeerWasOffered(t *testing.T) {
	for _, tc := range []struct {
		name    string
		seeded  int // writes that both held before the primary took its role
		offered int // writes that the replica got live
		above   int // writes in the log above the one that is synced
	}{
		{name: "the first write of a new volume"},
		{name: "the first write of a promoted primary", seeded: 3},
		{name: "after a live write", offered: 1},
		{name: "the log holds later writes", offered: 1, above: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			_, replica, listener := setupPeerWithRealReplica(t)
			store := memorywal.NewStore(64, 4096)
			data := make([]byte, 4096)
			write := func() uint64 {
				t.Helper()
				lsn, err := store.Write(1, data)
				if err != nil {
					t.Fatal(err)
				}
				return lsn
			}
			for range tc.seeded {
				if err := replica.ApplyEntry(1, data, write()); err != nil {
					t.Fatal(err)
				}
			}
			v := NewReplicationVolume("v1", store)
			t.Cleanup(func() { _ = v.Close() })
			v.SetDurabilityMode(DurabilitySyncAll)
			if err := v.UpdateReplicaSet(1, []ReplicaTarget{targetFor("r1", listener.Addr(), 1, 1)}); err != nil {
				t.Fatal(err)
			}
			v.mu.Lock()
			peer := v.peers["r1"]
			v.mu.Unlock()
			lane := peer.executor.WalShipperFor("r1")
			lane.Stop() // its timer would send the write too
			offer := func(lsn uint64, updating bool) {
				t.Helper()
				v.mu.Lock()
				v.membershipUpdating = updating
				v.mu.Unlock()
				if err := v.OnLocalWrite(ctx, LocalWrite{LBA: 1, LSN: lsn, Data: data}); (err != nil) != updating {
					t.Fatalf("write %d, membership updating %v: %v", lsn, updating, err)
				}
				v.mu.Lock()
				v.membershipUpdating = false
				v.mu.Unlock()
			}
			for range tc.offered {
				offer(write(), false)
			}
			missed := write()
			offer(missed, true)
			var later []uint64
			for range tc.above {
				later = append(later, write())
			}
			if err := v.Sync(ctx, missed); err != nil {
				t.Fatalf("sync of the write that no peer was offered: %v", err)
			}
			if sent := lane.Cursor(); sent != missed {
				t.Fatalf("the sync of write %d sent up to %d", missed, sent)
			}
			last := missed
			for _, lsn := range later {
				offer(lsn, false)
				last = lsn
			}
			if err := v.Sync(ctx, last); err != nil {
				t.Fatalf("sync of the writes after it: %v", err)
			}
			if s := peer.State(); s != ReplicaHealthy {
				t.Fatalf("the replica is %s, want healthy", s)
			}
		})
	}
}
