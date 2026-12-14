package volume

import "testing"

// The status projection reports why the process runs on the default soft
// memory limit, and reports nothing once there is no such reason.
func TestStatusProjectionReportsTheSoftLimitFallback(t *testing.T) {
	t.Cleanup(func() { SetSoftLimitFallback("") })
	s := NewStatusServer(NewAdapterProjectionView(stubProjector{}, "v1", "r1", nil))
	SetSoftLimitFallback("no cgroup2 mount resolves membership \"/user.slice/x.scope\"")
	if got := s.statusProjection().Memory.SoftLimitFallback; got != "no cgroup2 mount resolves membership \"/user.slice/x.scope\"" {
		t.Fatalf("status reports the fallback as %q", got)
	}
	SetSoftLimitFallback("")
	if got := s.statusProjection().Memory.SoftLimitFallback; got != "" {
		t.Fatalf("status still reports a cleared fallback: %q", got)
	}
}
