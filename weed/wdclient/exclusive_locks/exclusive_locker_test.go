package exclusive_locks

import (
	"testing"
	"time"
)

func TestLeaseEndsWithoutRenewal(t *testing.T) {
	l := NewExclusiveLocker(nil, "test")
	for _, tc := range []struct {
		locked bool
		age    time.Duration
		want   bool
	}{
		{true, 0, true},
		{true, LeaseDuration + time.Second, false},
		{false, 0, false},
	} {
		leasedAt := time.Now().Add(-tc.age)
		l.leasedAt.Store(&leasedAt)
		l.isLocked.Store(tc.locked)
		if got := l.HasLease(); got != tc.want {
			t.Errorf("locked %v, leased %v ago: got %v", tc.locked, tc.age, got)
		}
	}
}
