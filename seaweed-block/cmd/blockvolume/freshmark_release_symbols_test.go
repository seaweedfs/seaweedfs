package main_test

import (
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestFreshMarkNeverInReleaseBuild: the freshmark hold (a test-only mark of
// the power-loss harness's log right after the fresh clear) exists only in a
// binary built with -tags freshmark. A normal build of blockvolume must
// contain no symbol of it; the freshmark build must (the positive control).
func TestFreshMarkNeverInReleaseBuild(t *testing.T) {
	dir := t.TempDir()
	syms := func(name string, tags ...string) string {
		t.Helper()
		out := filepath.Join(dir, name)
		args := append([]string{"build"}, tags...)
		args = append(args, "-o", out, "github.com/seaweedfs/seaweed-block/cmd/blockvolume")
		if b, err := exec.Command("go", args...).CombinedOutput(); err != nil {
			t.Fatalf("go %s: %v\n%s", strings.Join(args, " "), err, b)
		}
		b, err := exec.Command("go", "tool", "nm", out).CombinedOutput()
		if err != nil {
			t.Fatalf("go tool nm %s: %v\n%s", out, err, b)
		}
		return string(b)
	}
	const hold = "MarkAfterFreshClearForTest"
	if s := syms("release"); strings.Contains(s, hold) || strings.Contains(strings.ToLower(s), "freshmark") {
		t.Fatalf("a normal build of blockvolume contains the test-only freshmark hold")
	}
	if s := syms("freshmark", "-tags", "freshmark"); !strings.Contains(s, hold) {
		t.Fatalf("the freshmark build lacks %s: this check would pass blindly", hold)
	}
}
