package replication

import (
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A primary that cannot write any more lets another replica take over only when
// so many peers are up to date that one of them has every acknowledged write, as
// blockmaster counts them: both of two under sync-quorum, one under sync-all.
// Where a write needs no peer there is never one.
func TestAnotherReplicaCanTakeOver(t *testing.T) {
	for _, c := range []struct {
		mode  DurabilityMode
		peers int
		want  []bool // with 0, 1, … peers up to date
	}{
		{DurabilitySyncQuorum, 0, []bool{false}},
		{DurabilitySyncQuorum, 1, []bool{false, true}},
		{DurabilitySyncQuorum, 2, []bool{false, false, true}},
		{DurabilitySyncAll, 0, []bool{false}},
		{DurabilitySyncAll, 2, []bool{false, true, true}},
		{DurabilityBestEffort, 2, []bool{false, false, false}},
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
			if got := v.AnotherCanTakeOver(); got != c.want[up] {
				t.Errorf("%s, %d of %d peers up to date: %t; want %t", c.mode, up, c.peers, got, c.want[up])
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
