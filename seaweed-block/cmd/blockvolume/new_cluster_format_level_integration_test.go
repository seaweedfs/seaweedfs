//go:build subprocess && chunkstore_integration

package main_test

import (
	"strings"
	"testing"
)

// TestANewClustersRealHolderReportsLevel1AndIsGranted: on a new cluster
// (an empty master store starts at format level 1) the REAL blockvolume
// binary is granted its line: the grant needs the holder process's own
// report at level 1, so the adoption proves its first heartbeat reported
// reads_level 1; and its first snapshot runs at once (a fresh store has
// nothing for the upgrade compare pass, which would answer in_progress).
func TestANewClustersRealHolderReportsLevel1AndIsGranted(t *testing.T) {
	env := startHandoffEnvWith(t, 1, nil)
	out, _ := env.h.command(t, "cluster", "format-level", "--master", env.h.masterAddr)
	if strings.TrimSpace(out) != "format level 1" {
		t.Fatalf("a new cluster's format level: %q, want 1", out)
	}
	holder := env.start(t, "blockvolume-s1", "s1")
	env.adopt(t, holder, "s1") // the grant: only after the holder process's own level-1 report
	env.writeBlock(t, "s1", 0, pattern("new-cluster-lv1!"))
	env.snapshot(t, "s1", "v1", "first")
}
