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
	for _, tc := range []struct {
		name           string
		failedAttempts int
		wantAttempts   int
	}{
		{name: "transient", failedAttempts: 1, wantAttempts: 2},
		{name: "persistent", failedAttempts: 4, wantAttempts: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "lifecycle")
			previousSync := syncBindingParent
			t.Cleanup(func() { syncBindingParent = previousSync })
			fault := errors.New("lifecycle parent sync blocked")
			attempts := 0
			syncBindingParent = func(path string) error {
				if path != dir {
					return nil
				}
				attempts++
				if attempts <= tc.failedAttempts {
					return fault
				}
				return nil
			}
			stores, err := OpenMasterStores(dir)
			if tc.name == "transient" {
				if err != nil || stores == nil {
					t.Fatalf("OpenMasterStores after transient failure: stores=%v, err=%v", stores, err)
				}
			} else if !errors.Is(err, fault) || stores != nil {
				t.Fatalf("OpenMasterStores after persistent failure: stores=%v, err=%v", stores, err)
			}
			if attempts != tc.wantAttempts {
				t.Errorf("shared parent sync count = %d, want %d", attempts, tc.wantAttempts)
			}
		})
	}
}

func TestMasterStoresRefuseFailedRecoveryBarrier(t *testing.T) {
	for _, name := range []string{"volumes", "nodes", "placements"} {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "lifecycle")
			recordDir := filepath.Join(dir, name)
			previousSync := syncBindingParent
			t.Cleanup(func() { syncBindingParent = previousSync })
			fault := errors.New("record directory sync blocked")
			syncBindingParent = func(path string) error {
				if path == recordDir {
					return fault
				}
				return nil
			}
			stores, err := OpenMasterStores(dir)
			var failure *RecordPersistenceError
			if stores != nil || !errors.Is(err, fault) || !errors.As(err, &failure) {
				t.Fatalf("OpenMasterStores: stores=%v, err=%v, want a recovery persistence error", stores, err)
			}
			if failure.Store != recordDir || failure.Record != "<recovery>" {
				t.Fatalf("persistence failure = %v, want recovery failure for %q", failure, recordDir)
			}
		})
	}
}
