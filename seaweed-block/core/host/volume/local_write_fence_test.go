package volume

import (
	"fmt"
	"slices"
	"testing"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
)

// fencedSlot is a replication slot whose store can be fenced.
type fencedSlot struct {
	shipRebaser
	fenced bool
}

func (s *fencedSlot) FenceLocalWrites() { s.fenced = true }
func (s *fencedSlot) AdmitLocalWrites() { s.fenced = false }

// roleOrder records whether the store was fenced at each role call.
type roleOrder struct {
	slot  *fencedSlot
	calls []string
}

func (r *roleOrder) FenceAsPrimary(epoch uint64) error { return r.note("primary", epoch) }
func (r *roleOrder) AdmitAsReplica(epoch uint64) error { return r.note("replica", epoch) }
func (r *roleOrder) note(role string, epoch uint64) error {
	r.calls = append(r.calls, fmt.Sprintf("%s@%d fenced=%v", role, epoch, r.slot.fenced))
	return nil
}

// The store numbers entries only while this host is the primary: it is fenced
// before the listener takes the next primary's entries, or closes for a line
// without this host, and admitted again once the listener refuses them.
func TestOnlyAPrimaryNumbersEntries(t *testing.T) {
	self := &control.ReplicaDescriptor{ReplicaId: "r1", Epoch: 2, EndpointVersion: 1, DataAddr: "127.0.0.1:19403", CtrlAddr: "127.0.0.1:19404"}
	for _, tc := range []struct {
		name  string
		peers []*control.ReplicaDescriptor
		want  []string
	}{
		{"a replica in between", []*control.ReplicaDescriptor{self}, []string{"primary@1 fenced=false", "replica@2 fenced=true", "primary@3 fenced=true"}},
		{"left out in between", nil, []string{"primary@1 fenced=false", "primary@2 fenced=true", "primary@3 fenced=true"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, _ := shipHost(t, 0)
			slot := &fencedSlot{}
			roles := &roleOrder{slot: slot}
			h.replicationMu.Lock()
			h.replication = slot
			h.replicationMu.Unlock()
			if err := h.SetSelfFence(roles); err != nil {
				t.Fatal(err)
			}
			h.applyFact(primaryLine(1))
			h.applyFact(&control.AssignmentFact{VolumeId: "v1", ReplicaId: "r2", Epoch: 2, EndpointVersion: 1, DataAddr: "127.0.0.1:19503", CtrlAddr: "127.0.0.1:19504", ServerId: "s2", Peers: tc.peers})
			if !slot.fenced {
				t.Error("r2 is the primary, and the store of r1 still numbers entries")
			}
			h.applyFact(primaryLine(3))
			if slot.fenced {
				t.Error("r1 is the primary again, and its store refuses every write")
			}
			if !slices.Equal(roles.calls, tc.want) {
				t.Errorf("role calls %q; want %q", roles.calls, tc.want)
			}
		})
	}
}
