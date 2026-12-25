package main

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/faultseam"
)

// newStoreForClear creates a closed store and its marker directory.
func newStoreForClear(t *testing.T) (path, markerDir string) {
	t.Helper()
	path = filepath.Join(t.TempDir(), "v1.bin")
	markerDir = t.TempDir()
	s, err := storage.CreateWALStoreWithOptions(path, 32, 4096, storage.WALStoreOptions{FaultMarkerDir: markerDir})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	return path, markerDir
}

// sw-block ops wal-clear-fault: a store with nothing to clear is a no-op;
// a held store is refused with the marker kept; a faulted store is cleared
// and opens again.
func TestOpsWALClearFault(t *testing.T) {
	t.Run("nothing to clear", func(t *testing.T) {
		path, markerDir := newStoreForClear(t)
		var out, errb bytes.Buffer
		code := run([]string{"ops", "wal-clear-fault", "--path", path, "--fault-marker-dir", markerDir, "--volume-id", "v1", "--volume-lock-dir", t.TempDir()}, &out, &errb)
		if code != ops.VolumeStatusExitOK || !strings.Contains(out.String(), "nothing to clear") {
			t.Fatalf("exit %d, stdout %q, stderr %q; want 0 and 'nothing to clear'", code, out.String(), errb.String())
		}
	})
	t.Run("held", func(t *testing.T) {
		path, markerDir := newStoreForClear(t)
		if err := os.WriteFile(storage.FaultMarkerPath(markerDir, path), []byte(`{"version":1}`), 0o600); err != nil {
			t.Fatal(err)
		}
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if err := storage.LockWALStoreFile(f); err != nil {
			t.Fatal(err)
		}
		var out, errb bytes.Buffer
		code := run([]string{"ops", "wal-clear-fault", "--path", path, "--fault-marker-dir", markerDir, "--volume-id", "v1", "--volume-lock-dir", t.TempDir()}, &out, &errb)
		// The exact "held: " line ("held" alone would match the usage text's
		// "volume-unheld").
		if code != ops.VolumeStatusExitUnhealthy || !strings.HasPrefix(out.String(), "held: ") {
			t.Fatalf("exit %d, stdout %q, stderr %q; want 1 and a 'held: ' line", code, out.String(), errb.String())
		}
		if _, err := os.Stat(storage.FaultMarkerPath(markerDir, path)); err != nil {
			t.Fatalf("a refused clear removed the marker: %v", err)
		}
	})
	t.Run("faulted store is cleared", func(t *testing.T) {
		// The clear drops the store's page cache, which only Linux supports;
		// elsewhere it refuses (ErrPageCacheNotDropped) and never clears.
		if runtime.GOOS != "linux" {
			t.Skip("the clear's page-cache drop is Linux-only")
		}
		path, markerDir := newStoreForClear(t)
		// A fault recorded in an earlier boot (C7 B: a clear runs only after).
		const earlier = `{"version":1,"orig_boot":"aaaaaaaa-0000-4000-8000-00000000000a","last_boot":"aaaaaaaa-0000-4000-8000-00000000000a"}`
		if err := os.WriteFile(storage.FaultMarkerPath(markerDir, path), []byte(earlier), 0o600); err != nil {
			t.Fatal(err)
		}
		var out, errb bytes.Buffer
		code := run([]string{"ops", "wal-clear-fault", "--path", path, "--fault-marker-dir", markerDir, "--volume-id", "v1", "--volume-lock-dir", t.TempDir()}, &out, &errb)
		if code != ops.VolumeStatusExitOK || !strings.Contains(out.String(), "cleared") {
			t.Fatalf("exit %d, stdout %q, stderr %q; want 0 and 'cleared'", code, out.String(), errb.String())
		}
		// No new-name claim: the export does not follow the clear's
		// generation; the operator reattaches the hosts it detached.
		if strings.Contains(out.String(), "new target name") || !strings.Contains(out.String(), "reattach") {
			t.Fatalf("stdout %q: the clear must not promise a new target name, and must say to reattach the detached hosts", out.String())
		}
		s, err := storage.OpenWALStoreWithOptions(path, storage.WALStoreOptions{FaultMarkerDir: markerDir})
		if err != nil {
			t.Fatalf("open after the clear: %v", err)
		}
		_ = s.Close()
	})
	t.Run("an uncertain outcome is its own line", func(t *testing.T) {
		if runtime.GOOS != "linux" {
			t.Skip("the clear's page-cache drop is Linux-only")
		}
		path, markerDir := newStoreForClear(t)
		const earlier = `{"version":1,"orig_boot":"aaaaaaaa-0000-4000-8000-00000000000a","last_boot":"aaaaaaaa-0000-4000-8000-00000000000a"}`
		if err := os.WriteFile(storage.FaultMarkerPath(markerDir, path), []byte(earlier), 0o600); err != nil {
			t.Fatal(err)
		}
		// The cleared record lands by its rename, and the directory sync
		// after it fails.
		faultseam.DurableDirSync = func(_ string, data []byte) error {
			if strings.Contains(string(data), `"phase":"cleared"`) {
				return errors.New("injected: the directory sync after the cleared record's rename")
			}
			return nil
		}
		var out, errb bytes.Buffer
		code := run([]string{"ops", "wal-clear-fault", "--path", path, "--fault-marker-dir", markerDir, "--volume-id", "v1", "--volume-lock-dir", t.TempDir()}, &out, &errb)
		faultseam.DurableDirSync = nil
		if code != 3 || !strings.HasPrefix(out.String(), "outcome uncertain: ") || !strings.Contains(out.String(), "run the clear again") {
			t.Fatalf("exit %d, stdout %q, stderr %q; want 3 and 'outcome uncertain: ... run the clear again'", code, out.String(), errb.String())
		}
		out.Reset()
		errb.Reset()
		if code := run([]string{"ops", "wal-clear-fault", "--path", path, "--fault-marker-dir", markerDir, "--volume-id", "v1", "--volume-lock-dir", t.TempDir()}, &out, &errb); code != ops.VolumeStatusExitOK || !strings.HasPrefix(out.String(), "already cleared: ") {
			t.Fatalf("the rerun: exit %d, stdout %q, stderr %q; want 0 and 'already cleared: '", code, out.String(), errb.String())
		}
	})
}

// The clear takes the host volume lock blockvolume takes from before it
// opens its store: <lock dir>/<volume id>.lock, by the volume ID (a layout
// volume's store file is not named after it). A blockvolume holding it, even
// before its store is open, refuses the clear with the marker kept.
func TestOpsWALClearFaultTakesTheHostVolumeLock(t *testing.T) {
	path, markerDir := newStoreForClear(t)
	if err := os.WriteFile(storage.FaultMarkerPath(markerDir, path), []byte(`{"version":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	lockDir := t.TempDir()
	f, err := os.OpenFile(filepath.Join(lockDir, "vol-a.lock"), os.O_CREATE|os.O_RDONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := storage.LockWALStoreFile(f); err != nil {
		t.Fatal(err)
	}
	var out, errb bytes.Buffer
	code := run([]string{"ops", "wal-clear-fault", "--path", path, "--fault-marker-dir", markerDir, "--volume-id", "vol-a", "--volume-lock-dir", lockDir}, &out, &errb)
	if code != ops.VolumeStatusExitUnhealthy || !strings.HasPrefix(out.String(), "held: ") {
		t.Fatalf("exit %d, stdout %q, stderr %q; want 1 and a 'held: ' line (host lock of vol-a held)", code, out.String(), errb.String())
	}
	if _, err := os.Stat(storage.FaultMarkerPath(markerDir, path)); err != nil {
		t.Fatalf("a refused clear removed the marker: %v", err)
	}
}

// --volume-id is required; the host lock directory defaults to blockvolume's.
func TestOpsWALClearFaultNeedsTheVolumeIDAndDefaultsTheLockDir(t *testing.T) {
	path, markerDir := newStoreForClear(t)
	var out, errb bytes.Buffer
	if code := run([]string{"ops", "wal-clear-fault", "--path", path, "--fault-marker-dir", markerDir}, &out, &errb); code != ops.VolumeStatusExitInvalid {
		t.Fatalf("without --volume-id: exit %d, stderr %q; want 2", code, errb.String())
	}
	if got := walClearLockDir(""); got != durable.HostVolumeLockDir {
		t.Fatalf("default lock dir %q; want %q", got, durable.HostVolumeLockDir)
	}
}

// C7 (B): a fault of this boot is not cleared in it. A dirty mark of this
// boot is first recorded as a fault ('converted: ... reboot the host, then
// clear', exit 1: the volume stays refused); a second clear in the same boot
// says 'reboot first:' (exit 1).
func TestOpsWALClearFaultSaysRebootThenClear(t *testing.T) {
	path, markerDir := newStoreForClear(t)
	s, err := storage.OpenWALStoreWithOptions(path, storage.WALStoreOptions{FaultMarkerDir: markerDir})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(0, make([]byte, 4096)); err != nil { // unsynced: this boot's dirty mark
		t.Fatal(err)
	}
	_ = s.Close() // synced is below the head: the dirty mark stays
	if _, err := os.Stat(storage.DirtyMarkPath(markerDir, path)); err != nil {
		t.Fatalf("setup: no dirty mark of this boot: %v", err)
	}
	args := []string{"ops", "wal-clear-fault", "--path", path, "--fault-marker-dir", markerDir, "--volume-id", "v1", "--volume-lock-dir", t.TempDir()}
	var out, errb bytes.Buffer
	code := run(args, &out, &errb)
	if code != ops.VolumeStatusExitUnhealthy || !strings.HasPrefix(out.String(), "converted: ") || !strings.Contains(out.String(), "reboot the host, then clear") {
		t.Fatalf("first clear: exit %d, stdout %q, stderr %q; want 1 and 'converted: ... reboot the host, then clear'", code, out.String(), errb.String())
	}
	out.Reset()
	errb.Reset()
	code = run(args, &out, &errb)
	if code != ops.VolumeStatusExitUnhealthy || !strings.HasPrefix(out.String(), "reboot first: ") {
		t.Fatalf("second clear, same boot: exit %d, stdout %q, stderr %q; want 1 and 'reboot first: '", code, out.String(), errb.String())
	}
}
