//go:build linux

package lifecycle

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestMasterStoresShareAncestorSync(t *testing.T) {
	for _, warm := range []bool{false, true} {
		name := "fresh"
		if warm {
			name = "warm"
		}
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			dir := filepath.Join(root, "new-parent", "lifecycle")
			if warm {
				if _, err := OpenMasterStores(dir); err != nil {
					t.Fatal(err)
				}
			}
			previousSync, previousStat := syncBindingParent, statDirectoryDevice
			t.Cleanup(func() {
				syncBindingParent, statDirectoryDevice = previousSync, previousStat
			})
			statDirectoryDevice = func(path string) (uint64, error) {
				if path == filepath.Dir(root) {
					return 1, nil
				}
				return 2, nil
			}
			calls := map[string]int{}
			syncBindingParent = func(path string) error {
				calls[path]++
				if path == dir {
					for _, name := range []string{"volumes", "nodes", "placements", "workspace-bindings", "deletion-reservations"} {
						if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
							return err
						}
					}
				}
				return nil
			}
			if _, err := OpenMasterStores(dir); err != nil {
				t.Fatal(err)
			}
			for _, path := range []string{
				dir, filepath.Dir(dir), root,
				filepath.Join(dir, "volumes"), filepath.Join(dir, "nodes"), filepath.Join(dir, "placements"),
			} {
				if got := calls[path]; got != 1 {
					t.Errorf("sync count for %q = %d, want 1", path, got)
				}
				delete(calls, path)
			}
			if len(calls) != 0 {
				t.Errorf("unexpected syncs: %v", calls)
			}
		})
	}
}

func TestMasterStoresRetryFailedSharedParentBarrier(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "lifecycle")
	previousSync := syncBindingParent
	t.Cleanup(func() { syncBindingParent = previousSync })
	fault := errors.New("lifecycle parent sync blocked")
	syncBindingParent = func(path string) error {
		if path == dir {
			return fault
		}
		return nil
	}
	if _, err := OpenMasterStores(dir); !errors.Is(err, fault) {
		t.Fatalf("OpenMasterStores error = %v, want %v", err, fault)
	}
}
