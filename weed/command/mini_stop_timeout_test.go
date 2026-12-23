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
	*miniStopTimeoutSeconds = math.MaxInt
	if got := miniStopTimeout(); got < time.Duration(math.MaxInt32)*time.Second {
		t.Errorf("-stopTimeoutSeconds=%d: got %v, want the longest cap a duration holds", math.MaxInt, got)
	}
}
