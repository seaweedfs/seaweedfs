package volume

import "testing"

// The master's format level (AssignmentFact.format_level) reaches the
// frontend projection from the self assignment the host applies; a fact
// without it (an older master) reads 0, and a later fact replaces it.
func TestTheSelfAssignmentsFormatLevelReachesTheProjection(t *testing.T) {
	h, _, _ := newStubbedHost(t, "vol1", "rB", &orderingRecorder{})
	view := &AdapterProjectionView{probe: h} // the bridge reads the level from its host
	if got := view.formatLevel(); got != 0 {
		t.Fatalf("before any assignment: format level %d, want 0", got)
	}
	fact := selfFact(2)
	fact.FormatLevel = 1
	h.applyFact(fact)
	if got := view.formatLevel(); got != 1 || h.FormatLevel() != 1 {
		t.Fatalf("after a level-1 assignment: format level %d (host %d), want 1", got, h.FormatLevel())
	}
	h.applyFact(selfFact(3)) // an older master's fact carries no level
	if got := view.formatLevel(); got != 0 {
		t.Fatalf("after an assignment without a level: format level %d, want 0 (absent fails closed)", got)
	}
}
