package storage

// A marker directory created with missing ancestors: every directory entry
// the creation adds is made durable in its parent before a store uses the
// directory. Otherwise a crash can drop the new path, and with it a fault
// record synced inside it, so the next open recreates an empty directory and
// misses the refusal.

import (
	"errors"
	"os"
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

// ancestorsOf lists dir and every ancestor up to the filesystem root.
func ancestorsOf(dir string) []string {
	var out []string
	for d := filepath.Clean(dir); ; {
		out = append(out, d)
		p := filepath.Dir(d)
		if p == d {
			return out
		}
		d = p
	}
}

// A retry after a crash between MkdirAll and the parent syncs finds the
// whole path existing. It must still sync every ancestor up to the root:
// whether this attempt created an entry or an earlier one did, nothing
// proves the entry durable, so the marker directory is not used before.
func TestPrepareFaultMarkerDirRetrySyncsEveryAncestorEvenIfTheyExist(t *testing.T) {
	markerDir := filepath.Join(t.TempDir(), "a", "b", "c")
	if err := os.MkdirAll(markerDir, 0o700); err != nil { // the interrupted attempt's MkdirAll
		t.Fatal(err)
	}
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
	for _, dir := range ancestorsOf(markerDir) {
		if !synced[dir] {
			t.Errorf("the retry did not sync %s (an ancestor of the marker directory)", dir)
		}
	}
}

// A failed ancestor sync refuses the marker directory.
func TestPrepareFaultMarkerDirRefusesWhenAnAncestorSyncFails(t *testing.T) {
	markerDir := filepath.Join(t.TempDir(), "m")
	parent := filepath.Dir(markerDir)
	old := markerDirSync
	markerDirSync = func(dir string) error {
		if filepath.Clean(dir) == filepath.Clean(parent) {
			return errors.New("injected: ancestor sync failed")
		}
		return old(dir)
	}
	t.Cleanup(func() { markerDirSync = old })
	if err := prepareFaultMarkerDir(markerDir); !errors.Is(err, ErrFaultMarkerDirUnwritable) {
		t.Fatalf("a failed ancestor sync: %v; want ErrFaultMarkerDirUnwritable", err)
	}
}
