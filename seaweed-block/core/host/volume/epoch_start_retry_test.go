package volume

import (
	"testing"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
)

// Two refused epoch-start admissions finishing out of order keep the newer
// fact for the retry; a retry of the same fact, or a newer one, replaces it.
func TestTheEpochStartRetryKeepsTheNewerFact(t *testing.T) {
	h := &Host{}
	h.keepEpochStartRetryFact(&control.AssignmentFact{Epoch: 3, EndpointVersion: 1})
	h.keepEpochStartRetryFact(&control.AssignmentFact{Epoch: 2, EndpointVersion: 5})
	if f := h.readinessReplayFact; f == nil || f.Epoch != 3 {
		t.Fatalf("kept %+v after an older fact; want epoch 3", f)
	}
	h.keepEpochStartRetryFact(&control.AssignmentFact{Epoch: 3, EndpointVersion: 0})
	if f := h.readinessReplayFact; f.EndpointVersion != 1 {
		t.Fatalf("kept endpoint version %d after an older one at the same epoch; want 1", f.EndpointVersion)
	}
	h.keepEpochStartRetryFact(&control.AssignmentFact{Epoch: 3, EndpointVersion: 2})
	if f := h.readinessReplayFact; f.EndpointVersion != 2 {
		t.Fatalf("kept endpoint version %d; want the newer 2", f.EndpointVersion)
	}
}
