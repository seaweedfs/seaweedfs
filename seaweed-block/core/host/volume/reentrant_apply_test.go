package volume

import "testing"

func init() { panicOnReentrantApply = true }

// An apply re-entered from inside an apply on the same goroutine (a hook
// calling back synchronously) fails at once with the guard's message, never
// hangs.
func TestAReentrantApplyFailsFast(t *testing.T) {
	f := newRF1BackendHost(t)
	var got any
	f.h.rf1BeforeAdmit = func() {
		f.h.rf1BeforeAdmit = nil
		defer func() { got = recover() }()
		f.h.applyFixtureFact(rf2PrimaryFact(3))
	}
	f.h.applyFixtureFact(rf1Fact(2))
	if got == nil {
		t.Fatal("a re-entrant apply did not fail")
	}
	if msg, _ := got.(string); msg == "" || !contains(msg, "re-entrant apply") {
		t.Fatalf("re-entrant apply failed with %v; want the guard's message", got)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
