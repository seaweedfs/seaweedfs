package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// exitStateFSShared is the exit of --state-fs-check=refuse when a state store
// shares the root filesystem: a configuration error no restart cures (78, as
// blockvolume's local configuration refusals).
const exitStateFSShared = 78

const stateFSCure = "put blockmaster's state directory on its own filesystem (operations manual, section 1); on a shared filesystem under write load a restart can outlast every lease (the restart budget)"

// stateFSDev returns the device id of dir's filesystem; ok is false where
// the platform has none or the stat fails. Tests replace it.
var stateFSDev = deviceOf

// stateFSDevOf stats dir, or its nearest existing ancestor when dir does not
// exist yet: a store created at first start lands on that ancestor's
// filesystem.
func stateFSDevOf(dir string) (uint64, bool) {
	p := filepath.Clean(dir)
	for {
		if _, err := os.Stat(p); err == nil {
			return stateFSDev(p)
		}
		parent := filepath.Dir(p)
		if parent == p {
			return 0, false
		}
		p = parent
	}
}

// checkStateFS compares the device ids of the authority store, the lifecycle
// store (when set) and "/". It reads nothing else and writes nothing. It
// returns the one line to log ("" when every store is on its own filesystem)
// and the exit code: 0 to continue, exitStateFSShared for refuse.
func checkStateFS(mode, authorityStore, lifecycleStore string) (string, int) {
	if mode == "off" {
		return "", 0
	}
	root, ok := stateFSDevOf("/")
	if !ok {
		return "blockmaster: state filesystem check: not checked (no device id for /)", 0
	}
	var shared, unknown []string
	for _, s := range []struct{ name, dir string }{{"authority store", authorityStore}, {"lifecycle store", lifecycleStore}} {
		if s.dir == "" {
			continue
		}
		dev, ok := stateFSDevOf(s.dir)
		switch {
		case !ok:
			unknown = append(unknown, fmt.Sprintf("%s %s", s.name, s.dir))
		case dev == root:
			shared = append(shared, fmt.Sprintf("%s %s", s.name, s.dir))
		}
	}
	if len(shared) == 0 {
		if len(unknown) > 0 {
			return "blockmaster: state filesystem check: not checked (no device id for " + strings.Join(unknown, ", ") + ")", 0
		}
		return "", 0
	}
	what := strings.Join(shared, " and ") + " on the root filesystem (dev " + fmt.Sprint(root) + ")"
	if mode == "refuse" {
		return fmt.Sprintf("blockmaster: exiting status=%d reason=state_fs_shared %s cure=%q", exitStateFSShared, what, stateFSCure), exitStateFSShared
	}
	return fmt.Sprintf("blockmaster: WARNING reason=state_fs_shared %s cure=%q", what, stateFSCure), 0
}
