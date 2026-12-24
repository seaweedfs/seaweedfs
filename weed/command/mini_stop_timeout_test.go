package command

import (
	"math"
	"testing"
	"time"
)

func TestMiniStopTimeoutDoesNotWrap(t *testing.T) {
	saved := *miniStopTimeoutSeconds
	defer func() { *miniStopTimeoutSeconds = saved }()
	*miniStopTimeoutSeconds = 30
	if got := miniStopTimeout(); got != 30*time.Second {
		t.Errorf("-stopTimeoutSeconds=30: got %v", got)
	}
	*miniStopTimeoutSeconds = math.MaxInt64
	if got := miniStopTimeout(); got != math.MaxInt64/time.Second*time.Second {
		t.Errorf("-stopTimeoutSeconds=%d: got %v, want the longest cap a duration holds", int64(math.MaxInt64), got)
	}
	for _, seconds := range []int64{-1, math.MinInt64 + 1, math.MinInt64} {
		*miniStopTimeoutSeconds = seconds
		if got := miniStopTimeout(); got != 0 {
			t.Errorf("-stopTimeoutSeconds=%d: got %v, want 0 to keep the defaults", seconds, got)
		}
	}
}
