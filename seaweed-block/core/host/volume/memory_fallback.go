package volume

import "sync/atomic"

// softLimitFallback is why the process runs on the default soft memory limit
// instead of a cgroup-derived one; the limit itself is process-wide too.
var softLimitFallback atomic.Pointer[string]

// SetSoftLimitFallback records why the process runs on the default soft
// memory limit; empty clears it.
func SetSoftLimitFallback(reason string) {
	softLimitFallback.Store(&reason)
}

// SoftLimitFallback is the reason SetSoftLimitFallback recorded, or empty.
func SoftLimitFallback() string {
	if p := softLimitFallback.Load(); p != nil {
		return *p
	}
	return ""
}
