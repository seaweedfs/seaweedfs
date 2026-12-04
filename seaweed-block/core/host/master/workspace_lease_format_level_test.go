package master

import (
	"testing"

	"github.com/seaweedfs/seaweed-block/core/authority"
)

// A workspace lease answer carries the cluster's format level, so a running
// holder learns of a finalize at its next renewal: 0 before the finalize, 1
// after it (FormatGate: AdoptOnRenewal).
func TestALeaseAnswerCarriesTheClustersFormatLevel(t *testing.T) {
	p := authority.NewPublisher(nil, authority.WithFormatLevel(0))
	lease := authority.WorkspaceLease{ReplicaID: "r1", Epoch: 1}
	if got := leaseFact(p, "v", lease).GetFormatLevel(); got != 0 {
		t.Fatalf("before the finalize: lease answer format_level = %d, want 0", got)
	}
	p.FinalizeFormatLevel()
	if got := leaseFact(p, "v", lease).GetFormatLevel(); got != 1 {
		t.Fatalf("after the finalize: lease answer format_level = %d, want 1", got)
	}
}
