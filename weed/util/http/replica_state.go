package http

import (
	"errors"
	"strconv"
	"strings"
	"time"
)

// ReplicaStateHeader is set by a volume server on its answer to a primary's
// replica forward to say what state it is in: a list of states, each a name
// with parameters after semicolons, as in RFC 8941. The one state so far is
//
//	behind;wait=2.350
//
// the server is behind on writes for that many more seconds: the uploads it
// holds as it answers take longer than its -uploadQueueTime, or it refused the
// forward because they are over its -concurrentUploadLimitMB. The primary
// refuses client writes for volumes replicated to that server until the wait
// has passed since the answer came, instead of forwarding more than the
// replica finishes in time. States and parameters a server does not know are
// ignored, so later versions can add some, also with quoted values.
const ReplicaStateHeader = "X-Seaweed-Replica-State"

const replicaStateBehind = "behind"

// FormatReplicaBehind is the header value of a replica that is behind by wait,
// written as seconds with millisecond precision.
func FormatReplicaBehind(wait time.Duration) string {
	return replicaStateBehind + ";wait=" + strconv.FormatFloat(wait.Seconds(), 'f', 3, 64)
}

// ParseReplicaBehind returns how long the replica that sent this header value
// is behind. A missing value, other states, and a missing, malformed or zero
// wait are none, and a wait above replicaBehindMax counts as that much.
func ParseReplicaBehind(v string) (behind time.Duration) {
	for _, item := range splitUnquoted(v, ',') {
		parts := splitUnquoted(item, ';')
		if strings.TrimSpace(parts[0]) != replicaStateBehind {
			continue
		}
		for _, param := range parts[1:] {
			if name, value, _ := strings.Cut(strings.TrimSpace(param), "="); name == "wait" {
				behind = max(behind, parseReplicaWait(value))
			}
		}
	}
	return behind
}

// parseReplicaWait reads a wait in decimal seconds, 0 when it is not one.
func parseReplicaWait(value string) time.Duration {
	if strings.Trim(value, "0123456789.") != "" {
		return 0
	}
	seconds, err := strconv.ParseFloat(value, 64)
	if err != nil && !errors.Is(err, strconv.ErrRange) {
		return 0
	}
	if seconds >= replicaBehindMax.Seconds() {
		return replicaBehindMax
	}
	return time.Duration(seconds * float64(time.Second))
}

// splitUnquoted splits v at each sep outside a quoted string, in which a
// backslash takes the next character as it is.
func splitUnquoted(v string, sep byte) (parts []string) {
	start, quoted := 0, false
	for i := 0; i < len(v); i++ {
		switch c := v[i]; {
		case c == '"':
			quoted = !quoted
		case c == '\\' && quoted:
			i++
		case c == sep && !quoted:
			parts = append(parts, v[start:i])
			start = i + 1
		}
	}
	return append(parts, v[start:])
}

// replicaBehindMax bounds how long one answer stops a primary's writes: after
// it, the next forward measures the replica again.
const replicaBehindMax = 2 * time.Minute
