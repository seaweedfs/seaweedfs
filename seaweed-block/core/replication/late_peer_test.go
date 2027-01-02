package replication

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// The master names a replica only once it reports, and then sends the same
// generation again with it: the volume attaches it, degraded (it missed
// writes; the probe loop brings it up to date), and keeps the peers it has.
func TestUpdateReplicaSetAttachesAReplicaNamedLateInItsGeneration(t *testing.T) {
	addr1, _ := replicaHarness(t, "r1")
	addr2, _ := replicaHarness(t, "r2")
	r1, r2 := targetFor("r1", addr1, 1, 1), targetFor("r2", addr2, 1, 1)
	v := volumeHarness(t, "vol1")
	var added []string
	if err := v.ConfigurePeerLifecycleHook(func(p *ReplicaPeer) { added = append(added, p.target.ReplicaID) }, func(string) {}); err != nil {
		t.Fatal(err)
	}
	if err := v.UpdateReplicaSet(2, []ReplicaTarget{r1}); err != nil {
		t.Fatal(err)
	}
	if _, err := v.store.Write(0, make([]byte, 4096)); err != nil { // a write that r2 misses
		t.Fatal(err)
	}
	first, serial := v.peers["r1"], v.membershipSerial

	if err := v.UpdateReplicaSet(1, []ReplicaTarget{r1, r2}); err != nil {
		t.Fatal(err)
	}
	if v.PeerCount() != 1 || v.membershipSerial != serial {
		t.Fatalf("an older generation attached a peer: %d peers, membership %d want %d", v.PeerCount(), v.membershipSerial, serial)
	}

	if err := v.UpdateReplicaSet(2, []ReplicaTarget{r1, r2}); err != nil {
		t.Fatal(err)
	}
	late := v.peers["r2"]
	if late == nil || late.State() != ReplicaDegraded {
		t.Fatalf("the replica named late in the generation: %+v; want it attached and degraded", late)
	}
	if v.peers["r1"] != first || first.State() != ReplicaHealthy {
		t.Fatalf("attaching r2 replaced r1 or changed its state: %s", v.peers["r1"].State())
	}
	if v.membershipSerial == serial {
		t.Fatal("the attach did not change the membership serial: a barrier begun before it would count the old set")
	}
	if len(added) != 2 || added[1] != "r2" {
		t.Fatalf("peers announced to the host: %v; want r1 then r2", added)
	}

	// The same set again changes nothing, and a set without r2 removes nothing.
	for _, set := range [][]ReplicaTarget{{r1, r2}, {r1}} {
		if err := v.UpdateReplicaSet(2, set); err != nil {
			t.Fatal(err)
		}
		if v.PeerCount() != 2 || v.peers["r2"] != late || len(added) != 2 {
			t.Fatalf("a replay of the generation with %d targets changed the peers: %d, announced %v", len(set), v.PeerCount(), added)
		}
	}
}

// A replica that is named late in a volume without a write missed nothing, and
// nothing would ever heal it: it starts healthy, and its store is learned.
func TestAReplicaNamedLateInAnEmptyVolumeStartsLikeAnyNewPeer(t *testing.T) {
	s, l := storeListener(t, "r2")
	v := NewReplicationVolume("v", storage.NewBlockStore(64, 4096))
	defer v.Close() // before the listener's cleanup: Stop waits for the peer's connection
	v.RequireAttestedStores()
	for _, set := range [][]ReplicaTarget{nil, {targetFor("r2", l.Addr(), 1, 1)}} {
		if err := v.UpdateReplicaSet(1, set); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := waits.Deadline(t, t.Context(), 10*time.Second)
	defer cancel()
	if err := waits.Poll(ctx, "the store of the replica named late", 20*time.Millisecond, func(context.Context) (bool, error) {
		return v.AttestedStores()["r2"] == s.StoreID(), nil
	}); err != nil {
		t.Fatalf("%v: learned %v, peer %s", err, v.AttestedStores(), v.peers["r2"].State())
	}
	if s := v.peers["r2"].State(); s != ReplicaHealthy {
		t.Fatalf("the replica named late in an empty volume is %s, want healthy", s)
	}
}
