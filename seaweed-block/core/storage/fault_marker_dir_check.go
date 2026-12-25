package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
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
// The marker directory's device relative to the durable root, as reported
// (never refused): a shared device lets one device failure also prevent the
// marker.
const (
	FaultMarkerDirDeviceSeparate = "separate"
	FaultMarkerDirDeviceShared   = "shared"
	FaultMarkerDirDeviceUnknown  = "unknown"
)

// FaultMarkerDirDevice reports the marker directory's device relative to the
// durable root (both resolved): separate, shared or unknown. It is reported
// at start and never refused: the marker is durable before any outcome is
// reported, or the process stops (FailStop), so a shared device yields a stop,
// never an acknowledged loss; but after a reboot that fault may not be
// recognised.
func FaultMarkerDirDevice(markerDir, durableRoot string) string {
	return faultMarkerDirDevice(resolvedMarkerDir(markerDir), resolvedMarkerDir(durableRoot), deviceOf)
}

// faultMarkerDirDevice compares the two paths' devices; an unknown device on
// either side (or no durable root) is unknown, never "separate".
func faultMarkerDirDevice(markerDir, durableRoot string, devOf func(string) (uint64, error)) string {
	if markerDir == "" || durableRoot == "" {
		return FaultMarkerDirDeviceUnknown
	}
	mdev, merr := devOf(filepath.Clean(markerDir))
	rdev, rerr := devOf(filepath.Clean(durableRoot))
	switch {
	case merr != nil || rerr != nil:
		return FaultMarkerDirDeviceUnknown
	case mdev == rdev:
		return FaultMarkerDirDeviceShared
	}
	return FaultMarkerDirDeviceSeparate
}

var errDeviceUnknown = errors.New("storage: device identity not available on this platform")

// markerDirSync syncs one directory of the marker path (a seam for tests).
var markerDirSync = syncDir

// prepareFaultMarkerDir creates a missing marker directory, makes every entry
// its path traverses durable, and returns the RESOLVED absolute path: the
// store pins it and does all marker I/O through it (no later re-resolution
// through links). It also (0700) and checks
// it can take a durable file, before a store with it opens or is created.
// Empty: no marker directory (library use; blockvolume
// never passes it empty). The device check is not applied here.
func prepareFaultMarkerDir(markerDir string) (string, error) {
	if markerDir == "" {
		return "", nil
	}
	if err := os.MkdirAll(markerDir, 0o700); err != nil {
		return "", fmt.Errorf("%w: %s: %v", ErrFaultMarkerDirUnwritable, markerDir, err)
	}
	// Every directory entry the path traverses is made durable on EVERY
	// attempt, up to the root: the parent of each component of the absolute
	// path, and, through every symlink on the way, the parent of each
	// component of its target too (a chain of links included), whether this
	// attempt created the entry or an earlier one did. Marker I/O goes
	// through the configured path, so each of these entries must survive a
	// crash for the path to resolve to the same directory. A failed sync
	// refuses the directory. The resolved directory itself is synced by the
	// probe below.
	resolved, err := syncTraversedPath(markerDir, markerDirSync)
	if err != nil {
		return "", fmt.Errorf("%w: %s: %v", ErrFaultMarkerDirUnwritable, markerDir, err)
	}
	if err := checkFaultMarkerDir(resolved, "", deviceOf); err != nil {
		return "", err
	}
	return resolved, nil
}

// resolvedMarkerDir is the marker directory's resolved absolute path, or dir
// as given when it cannot be resolved (it does not exist yet).
func resolvedMarkerDir(dir string) string {
	if dir == "" {
		return dir
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return dir
	}
	if r, err := filepath.EvalSymlinks(abs); err == nil {
		return r
	}
	return dir
}

// maxMarkerPathLinks bounds the symlinks one marker path may traverse.
const maxMarkerPathLinks = 64

// syncTraversedPath resolves path component by component, as the kernel
// does, syncing the directory that holds each traversed entry (each parent
// once), and returns the resolved absolute path.
func syncTraversedPath(path string, sync func(string) error) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	vol := filepath.VolumeName(abs)
	root := vol + string(filepath.Separator)
	pending := splitPath(abs[len(vol):])
	cur := root
	synced := map[string]bool{}
	links := 0
	for len(pending) > 0 {
		name := pending[0]
		pending = pending[1:]
		switch name {
		case "", ".":
			continue
		case "..":
			cur = filepath.Dir(cur)
			continue
		}
		if !synced[cur] {
			synced[cur] = true
			if err := sync(cur); err != nil {
				return "", fmt.Errorf("sync %s: %w", cur, err)
			}
		}
		next := filepath.Join(cur, name)
		fi, err := os.Lstat(next)
		if err != nil {
			return "", err
		}
		if fi.Mode()&os.ModeSymlink == 0 {
			cur = next
			continue
		}
		if links++; links > maxMarkerPathLinks {
			return "", fmt.Errorf("more than %d symlinks under %s", maxMarkerPathLinks, path)
		}
		target, err := os.Readlink(next)
		if err != nil {
			return "", err
		}
		if filepath.IsAbs(target) {
			tv := filepath.VolumeName(target)
			cur = tv + string(filepath.Separator)
			target = target[len(tv):]
		}
		pending = append(splitPath(target), pending...)
	}
	return cur, nil
}

func splitPath(p string) []string {
	return strings.FieldsFunc(p, func(r rune) bool { return r == '/' || r == filepath.Separator })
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
