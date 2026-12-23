package http

import (
	"strconv"
	"strings"
	"time"
)

// ReplicaStateHeader is set by a volume server on its answer to a primary's
// replica forward to say what state it is in, as a state name with parameters
// after semicolons. The one state so far is
//
//	behind;wait=2.350
//
// the uploads the server holds as it answers take longer than its
// -uploadQueueTime, by that many seconds. The primary refuses client writes
// for volumes replicated to that server until the wait has passed since the
// answer came, instead of forwarding more than the replica finishes in time.
// States and parameters a server does not know are ignored, so later versions
// can add some.
const ReplicaStateHeader = "X-Seaweed-Replica-State"

const replicaStateBehind = "behind"

// FormatReplicaBehind is the header value of a replica that is behind by wait,
// written as seconds with millisecond precision.
func FormatReplicaBehind(wait time.Duration) string {
	return replicaStateBehind + ";wait=" + strconv.FormatFloat(wait.Seconds(), 'f', 3, 64)
}

// ParseReplicaBehind returns how long the replica that sent this header value
// is behind. A missing value, another state, and a missing, malformed or
// non-positive wait are none, and a wait above replicaBehindMax counts as that
// much.
func ParseReplicaBehind(v string) time.Duration {
	state, params, _ := strings.Cut(v, ";")
	if strings.TrimSpace(state) != replicaStateBehind {
		return 0
	}
	for _, param := range strings.Split(params, ";") {
		name, value, _ := strings.Cut(strings.TrimSpace(param), "=")
		if name != "wait" {
			continue
		}
		seconds, err := strconv.ParseFloat(value, 64)
		if err != nil || !(seconds > 0) {
			return 0
		}
		if seconds >= replicaBehindMax.Seconds() {
			return replicaBehindMax
		}
		return time.Duration(seconds * float64(time.Second))
	}
	return 0
}

// replicaBehindMax bounds how long one answer stops a primary's writes: after
// it, the next forward measures the replica again.
const replicaBehindMax = 2 * time.Minute
