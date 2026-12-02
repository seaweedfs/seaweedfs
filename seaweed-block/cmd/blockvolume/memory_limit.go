package main

import (
	"runtime/debug"

	"github.com/seaweedfs/seaweed-block/core/host/volume"
)

// applyMemoryLimit sets the process's Go soft memory limit from the parsed
// flags. When the default is in force because the cgroup v2 limit could not
// be derived, it logs one WARN naming why and how to choose a limit, and
// status reports the reason (Memory.SoftLimitFallback).
func applyMemoryLimit(f flags, logf func(string, ...any)) {
	if f.memoryLimitMiB > 0 {
		debug.SetMemoryLimit(f.memoryLimitMiB << 20)
	}
	volume.SetSoftLimitFallback(f.memoryLimitFallback)
	if f.memoryLimitFallback != "" {
		logf("blockvolume: level=WARN memory limit: the cgroup v2 limit could not be derived (%s); running with the %d MiB default soft limit; set --memory-limit-mib or GOMEMLIMIT to choose a limit", f.memoryLimitFallback, f.memoryLimitMiB)
	}
}
