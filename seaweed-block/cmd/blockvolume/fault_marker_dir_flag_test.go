package main

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// An empty --fault-marker-dir is never "disabled". With the
// test-only volume lock directory it is <that dir>/faults (the marks stay on
// in tests); otherwise the root-filesystem default.
func TestFaultMarkerDirResolution(t *testing.T) {
	lockDir := filepath.Join("tmp", "locks")
	for _, tc := range []struct {
		name string
		f    flags
		want string
	}{
		{"explicit", flags{faultMarkerDir: "/srv/faults", volumeLockDirTestOnly: lockDir}, "/srv/faults"},
		{"test-only lock dir", flags{volumeLockDirTestOnly: lockDir}, filepath.Join(lockDir, "faults")},
		{"production default", flags{}, defaultFaultMarkerDir},
	} {
		if got := resolveFaultMarkerDir(tc.f); got != tc.want {
			t.Errorf("%s: %q; want %q", tc.name, got, tc.want)
		}
	}
	if defaultFaultMarkerDir != "/var/lib/sw-block/faults" {
		t.Errorf("default %q; want /var/lib/sw-block/faults", defaultFaultMarkerDir)
	}
}

// An unusable marker directory refuses the start with 78
// fault_marker_dir_unwritable (a restart cannot fix it).
func TestFaultMarkerDirUnwritableExit(t *testing.T) {
	code, reason := durableOpenFatalExit(fmt.Errorf("open: %w", storage.ErrFaultMarkerDirUnwritable))
	if code != 78 || reason != "fault_marker_dir_unwritable" {
		t.Fatalf("exit %d %q; want 78 fault_marker_dir_unwritable", code, reason)
	}
	if got, ok := holderExitReasons[reason]; !ok || got != 78 {
		t.Fatalf("reason registered as %d (%v); want 78", got, ok)
	}
}
