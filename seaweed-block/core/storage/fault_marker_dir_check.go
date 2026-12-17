package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// The fault marker directory's start check (projection C12; model MarkerFS
// "other"). The marker must fail independently of the WAL: on the WAL's own
// filesystem, a device failure that loses the WAL also stops the marker write
// and the fault goes unrecorded. A different device is NECESSARY, not
// sufficient: two partitions of one disk pass this check but fail together.

var (
	// ErrFaultMarkerDirSameDevice: the marker directory is on the durable
	// root's device.
	ErrFaultMarkerDirSameDevice = errors.New("storage: the fault marker directory is on the same device as the durable root")
	// ErrFaultMarkerDirUnwritable: the marker directory is missing, not a
	// directory, or cannot take a durable file.
	ErrFaultMarkerDirUnwritable = errors.New("storage: the fault marker directory cannot take a durable file")
)

// errDeviceUnknown: this platform cannot tell devices apart (the device check
// is skipped there; the block volume serves on Linux).
var errDeviceUnknown = errors.New("storage: device identity not available on this platform")

// markerDirSync syncs one directory of the marker path (a seam for tests).
var markerDirSync = syncDir

// prepareFaultMarkerDir creates a missing marker directory (0700) and checks
// it can take a durable file, before a store with it opens or is created.
// Empty: no marker directory (library use; blockvolume
// never passes it empty). The device check is not applied here.
func prepareFaultMarkerDir(markerDir string) error {
	if markerDir == "" {
		return nil
	}
	if err := os.MkdirAll(markerDir, 0o700); err != nil {
		return fmt.Errorf("%w: %s: %v", ErrFaultMarkerDirUnwritable, markerDir, err)
	}
	// Every ancestor's directory is synced on EVERY attempt, up to the
	// filesystem root, whether or not this attempt created the entry: an
	// earlier attempt may have died after MkdirAll and before these syncs,
	// and nothing else proves the path durable. A fault record synced inside
	// a directory whose own entry is lost would be lost with it. A failed
	// sync refuses the directory. The marker directory itself is synced by
	// the probe below.
	// Both chains, up to the root: the absolute path as given (a symlink's
	// own entry lives there) and the resolved one (symlinks evaluated: the
	// directories that actually hold the marker directory).
	abs, err := filepath.Abs(markerDir)
	if err != nil {
		return fmt.Errorf("%w: %s: %v", ErrFaultMarkerDirUnwritable, markerDir, err)
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return fmt.Errorf("%w: resolve %s: %v", ErrFaultMarkerDirUnwritable, markerDir, err)
	}
	seen := map[string]bool{}
	for _, start := range []string{abs, resolved} {
		for dir := filepath.Clean(start); ; {
			parent := filepath.Dir(dir)
			if parent == dir {
				break
			}
			if !seen[parent] {
				seen[parent] = true
				if err := markerDirSync(parent); err != nil {
					return fmt.Errorf("%w: sync %s (an ancestor of %s): %v", ErrFaultMarkerDirUnwritable, parent, markerDir, err)
				}
			}
			dir = parent
		}
	}
	return checkFaultMarkerDir(abs, "", deviceOf)
}

// CheckFaultMarkerDir is the start check of the fault marker directory
// against the durable root.
func CheckFaultMarkerDir(markerDir, durableRoot string) error {
	return checkFaultMarkerDir(markerDir, durableRoot, deviceOf)
}

func checkFaultMarkerDir(markerDir, durableRoot string, devOf func(string) (uint64, error)) error {
	if markerDir == "" {
		return fmt.Errorf("%w: no directory is set", ErrFaultMarkerDirUnwritable)
	}
	fi, err := os.Stat(markerDir)
	if err != nil {
		return fmt.Errorf("%w: %s: %v", ErrFaultMarkerDirUnwritable, markerDir, err)
	}
	if !fi.IsDir() {
		return fmt.Errorf("%w: %s is not a directory", ErrFaultMarkerDirUnwritable, markerDir)
	}
	// A probe: create, fsync, unlink, with the directory synced, as a marker.
	probe, err := os.CreateTemp(markerDir, ".probe-*")
	if err != nil {
		return fmt.Errorf("%w: %s: %v", ErrFaultMarkerDirUnwritable, markerDir, err)
	}
	name := probe.Name()
	err = probe.Sync()
	if cerr := probe.Close(); err == nil {
		err = cerr
	}
	if rerr := os.Remove(name); err == nil {
		err = rerr
	}
	if err == nil {
		err = markerDirSync(markerDir)
	}
	if err != nil {
		return fmt.Errorf("%w: %s: %v", ErrFaultMarkerDirUnwritable, markerDir, err)
	}
	if durableRoot == "" {
		return nil
	}
	mdev, merr := devOf(filepath.Clean(markerDir))
	rdev, rerr := devOf(filepath.Clean(durableRoot))
	if errors.Is(merr, errDeviceUnknown) || errors.Is(rerr, errDeviceUnknown) {
		return nil
	}
	if merr != nil || rerr != nil {
		return fmt.Errorf("%w: cannot compare devices: %v %v", ErrFaultMarkerDirUnwritable, merr, rerr)
	}
	if mdev == rdev {
		return fmt.Errorf("%w: %s and %s", ErrFaultMarkerDirSameDevice, markerDir, durableRoot)
	}
	return nil
}
