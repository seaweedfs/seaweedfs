package main

import (
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/host/master"
)

// The passes of the launcher come every 100 ms. A line like the last one about
// the same thing is not printed again, unless it has news. Trouble that comes
// back after a good pass is.
func TestTheLauncherRepeatsNoLine(t *testing.T) {
	launcherSaid.Clear()
	broken := flags{launcherMasterAddr: "m:9333", launcherManifestDir: "/dev/null/manifests"}
	out := captureStderr(t, func() {
		for _, f := range []flags{broken, broken, broken, {}, broken, broken} {
			runLifecycleLauncherPass(&master.Host{}, f)
			launcherSays("namespace a", "a is idle", false)
			launcherSays("namespace b", "b has news", true)
		}
	})
	for line, want := range map[string]int{"lifecycle launcher loop: ": 2, "a is idle\n": 1, "b has news\n": 6} {
		if got := strings.Count(out, line); got != want {
			t.Errorf("%q is printed %d times in six passes, want %d", line, got, want)
		}
	}
}
