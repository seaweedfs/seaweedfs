package replication

import (
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A primary that cannot write any more lets another replica take over only when
// so many peers are up to date that one of them has every acknowledged write, as
// blockmaster counts them, and that they can acknowledge writes without it: both
// of two under sync-quorum. With two copies, and under sync-all, every write
// needs the failed one as well. Where a write needs no peer there is never one.
// A replica that is no peer yet counts as one that is not up to date.
func TestAnotherReplicaCanTakeOver(t *testing.T) {
	for _, c := range []struct {
		mode     DurabilityMode
		replicas int // as the assignment says; 0: an older blockmaster
		peers    int
		want     []bool // with 0, 1, … peers up to date
	}{
		{DurabilitySyncQuorum, 1, 0, []bool{false}},
		{DurabilitySyncQuorum, 2, 1, []bool{false, false}},
		{DurabilitySyncQuorum, 3, 2, []bool{false, false, true}},
		{DurabilitySyncQuorum, 0, 2, []bool{false, false, true}},
		{DurabilitySyncQuorum, 3, 1, []bool{false, false}},
		{DurabilitySyncQuorum, 4, 3, []bool{false, false, false, true}},
		{DurabilitySyncQuorum, 4, 2, []bool{false, false, false}},
		{DurabilitySyncQuorum, 5, 4, []bool{false, false, false, true, true}},
		{DurabilitySyncAll, 1, 0, []bool{false}},
		{DurabilitySyncAll, 2, 1, []bool{false, false}},
		{DurabilitySyncAll, 3, 2, []bool{false, false, false}},
		{DurabilityBestEffort, 3, 2, []bool{false, false, false}},
	} {
		v := NewReplicationVolume("v1", storage.NewBlockStore(8, 4096))
		v.SetDurabilityMode(c.mode)
		v.UseLegacyExecutors()
		targets := make([]ReplicaTarget, c.peers)
		for i := range targets {
			targets[i] = ReplicaTarget{ReplicaID: fmt.Sprintf("r%d", i+2), DataAddr: "127.0.0.1:1", ControlAddr: "127.0.0.1:1", Epoch: 1, EndpointVersion: 1}
		}
		if err := v.UpdateReplicaSet(1, targets); err != nil {
			t.Fatal(err)
		}
		for up := c.peers; up >= 0; up-- {
			if got := v.AnotherCanTakeOver(c.replicas); got != c.want[up] {
				t.Errorf("%s, %d replicas, %d of %d peers up to date: %t; want %t", c.mode, c.replicas, up, c.peers, got, c.want[up])
			}
			if up > 0 {
				v.peers[targets[up-1].ReplicaID].Invalidate("test: away")
			}
		}
		if err := v.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
