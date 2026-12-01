package main

import "runtime/debug"

// applyMemoryLimit sets the process's Go soft memory limit from the parsed
// flags (seam: no fallback report yet).
func applyMemoryLimit(f flags, logf func(string, ...any)) {
	if f.memoryLimitMiB > 0 {
		debug.SetMemoryLimit(f.memoryLimitMiB << 20)
	}
}
