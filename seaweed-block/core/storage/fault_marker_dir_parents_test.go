package storage

// A marker directory created with missing ancestors: every directory entry
// the creation adds is made durable in its parent before a store uses the
// directory. Otherwise a crash can drop the new path, and with it a fault
// record synced inside it, so the next open recreates an empty directory and
// misses the refusal.

import (
	"path/filepath"
	"sync"
	"testing"
)

func TestPrepareFaultMarkerDirSyncsTheParentOfEveryNewDirectory(t *testing.T) {
	root := t.TempDir()
	markerDir := filepath.Join(root, "a", "b", "c")
	var mu sync.Mutex
	synced := map[string]bool{}
	old := markerDirSync
	markerDirSync = func(dir string) error {
		mu.Lock()
		synced[filepath.Clean(dir)] = true
		mu.Unlock()
		return old(dir)
	}
	t.Cleanup(func() { markerDirSync = old })
	if err := prepareFaultMarkerDir(markerDir); err != nil {
		t.Fatal(err)
	}
	// a, b and c are new: their entries live in root, a and b; c itself holds
	// the probe.
	for _, dir := range []string{root, filepath.Join(root, "a"), filepath.Join(root, "a", "b"), markerDir} {
		if !synced[filepath.Clean(dir)] {
			t.Errorf("directory %s was not synced after the marker path was created", dir)
		}
	}
}

// An existing marker directory adds no entry: only the directory itself is
// synced (its probe), and no ancestor.
func TestPrepareFaultMarkerDirOnAnExistingDirectorySyncsOnlyIt(t *testing.T) {
	markerDir := t.TempDir()
	var mu sync.Mutex
	synced := map[string]bool{}
	old := markerDirSync
	markerDirSync = func(dir string) error {
		mu.Lock()
		synced[filepath.Clean(dir)] = true
		mu.Unlock()
		return old(dir)
	}
	t.Cleanup(func() { markerDirSync = old })
	if err := prepareFaultMarkerDir(markerDir); err != nil {
		t.Fatal(err)
	}
	if len(synced) != 1 || !synced[filepath.Clean(markerDir)] {
		t.Fatalf("synced %v; want only the marker directory", synced)
	}
}
