package dash

import "testing"

func TestAdminServersOfOneHostTellEachOtherApart(t *testing.T) {
	a, b := newSchedulerElection(nil, ""), newSchedulerElection(nil, "")
	if a.clientName == b.clientName {
		t.Fatalf("both are %q, so neither sees that the other has the lock", a.clientName)
	}
	if a.lockName != b.lockName {
		t.Fatalf("they compete for %q and %q", a.lockName, b.lockName)
	}
}
