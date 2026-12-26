package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A named record read ABSENT. At a restart (this host holds the local copy
// of the volume --at names: its directory exists) it is the restartable 75
// named_record_absent: the unit's starts bound it, nothing is created,
// seeded, claimed or served while absent, and a later start reads again. At
// a first opening (no local copy) it stays the final 78.
func TestStartNamedVolumeAbsentRecord(t *testing.T) {
	t.Run("a restart: 75, nothing created", func(t *testing.T) {
		ctx, cat, _, f := namedOpenFixture(t)
		base := f.durableRoot
		copyDir := filepath.Join(base, f.namedOpen.VolumeID.String())
		if err := os.Mkdir(copyDir, 0o700); err != nil {
			t.Fatal(err)
		}
		f.namedVolume, f.volumeID = "absent", "absent"
		closed := false
		_, out := startNamedVolume(ctx, &f, func(chunkFlags) (chunkWiring, error) {
			return chunkWiring{bCatalog: cat, close: func() error { closed = true; return nil }}, nil
		})
		if out == nil || out.code != exitWorkspaceRetry || out.reason != "named_record_absent" {
			t.Fatalf("exit %+v; want 75 %s (the unit starts it again)", out, "named_record_absent")
		}
		if !strings.Contains(out.detail, "absent") || !closed || f.durableRoot != base {
			t.Fatalf("detail %q, wiring closed %t, durable root %q", out.detail, closed, f.durableRoot)
		}
		if es, err := os.ReadDir(base); err != nil || len(es) != 1 {
			t.Fatalf("the durable root holds %d entries (%v); want only the existing copy's directory", len(es), err)
		}
		if es, err := os.ReadDir(copyDir); err != nil || len(es) != 0 {
			t.Fatalf("the copy's directory holds %d entries (%v); want it untouched", len(es), err)
		}
		if code, ok := holderExitReasons[out.reason]; !ok || code != exitWorkspaceRetry {
			t.Fatalf("the exit reason %q maps to %d (known %v); want 75", out.reason, code, ok)
		}
	})
	t.Run("a first opening: the final 78", func(t *testing.T) {
		ctx, cat, _, f := namedOpenFixture(t)
		f.namedVolume, f.volumeID = "absent", "absent"
		_, out := startNamedVolume(ctx, &f, func(chunkFlags) (chunkWiring, error) {
			return chunkWiring{bCatalog: cat, close: func() error { return nil }}, nil
		})
		if out == nil || out.code != exitWorkspaceSuperseded || out.reason != "named_open_refused" {
			t.Fatalf("exit %+v; want 78 %s", out, "named_open_refused")
		}
		rootIsEmpty(t, f.durableRoot)
	})
}
