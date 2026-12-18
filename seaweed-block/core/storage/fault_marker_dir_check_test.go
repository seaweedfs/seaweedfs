package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// C12 (model MarkerFS "other"): the fault marker directory must be writable
// and on another device than the durable root, or the start refuses with a
// named reason. A marker on the WAL's own filesystem fails with the WAL and
// leaves the fault unrecorded.
func TestFaultMarkerDirCheck(t *testing.T) {
	root, markers := t.TempDir(), t.TempDir()
	devs := map[string]uint64{root: 1, markers: 2}
	devOf := func(p string) (uint64, error) {
		d, ok := devs[filepath.Clean(p)]
		if !ok {
			return 0, errors.New("unknown path")
		}
		return d, nil
	}
	if err := checkFaultMarkerDir(markers, root, devOf); err != nil {
		t.Fatalf("a writable marker directory on another device: %v", err)
	}
	devs[markers] = 1 // the same device as the durable root
	if err := checkFaultMarkerDir(markers, root, devOf); !errors.Is(err, ErrFaultMarkerDirSameDevice) {
		t.Fatalf("same device: %v; want ErrFaultMarkerDirSameDevice", err)
	}
	devs[markers] = 2
	missing := filepath.Join(markers, "missing")
	devs[missing] = 2
	if err := checkFaultMarkerDir(missing, root, devOf); !errors.Is(err, ErrFaultMarkerDirUnwritable) {
		t.Fatalf("a missing directory: %v; want ErrFaultMarkerDirUnwritable", err)
	}
	notDir := filepath.Join(markers, "file")
	if err := os.WriteFile(notDir, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	devs[notDir] = 2
	if err := checkFaultMarkerDir(notDir, root, devOf); !errors.Is(err, ErrFaultMarkerDirUnwritable) {
		t.Fatalf("a regular file: %v; want ErrFaultMarkerDirUnwritable", err)
	}
	if err := checkFaultMarkerDir("", root, devOf); !errors.Is(err, ErrFaultMarkerDirUnwritable) {
		t.Fatalf("an empty directory name: %v; want ErrFaultMarkerDirUnwritable (empty never means disabled)", err)
	}
	// The probe leaves nothing behind.
	entries, err := os.ReadDir(markers)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.Name() != "file" && e.Name() != "missing" {
			t.Fatalf("the probe left %s in the marker directory", e.Name())
		}
	}
}
