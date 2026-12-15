package csi

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

func (r *realMountUtil) MountedTarget(ctx context.Context, target string) (string, string, error) {
	return mountedTarget("/proc/self/mountinfo", "/sys", target)
}

// mountedTarget reads, from the kernel only, the transport and target of the
// block device mounted at target: mountinfo gives the device number of the
// one mount at that point, and sysfs gives an NVMe namespace's subsystem NQN
// or the target name of the iSCSI session a SCSI disk belongs to. For a
// device-mapper map every slave must give the same answer. Anything that
// cannot be read or does not agree is an error.
func mountedTarget(mountinfoPath, sysRoot, target string) (string, string, error) {
	resolved, err := filepath.EvalSymlinks(target)
	if err != nil {
		return "", "", fmt.Errorf("resolve %s: %w", target, err)
	}
	resolved = filepath.Clean(resolved)
	mountinfo, err := os.ReadFile(mountinfoPath)
	if err != nil {
		return "", "", fmt.Errorf("read %s: %w", mountinfoPath, err)
	}
	var numbers []string
	for _, line := range strings.Split(string(mountinfo), "\n") {
		if f := strings.Fields(line); len(f) > 4 && unescapeMountinfo(f[4]) == resolved {
			numbers = append(numbers, f[2])
		}
	}
	if len(numbers) != 1 {
		return "", "", fmt.Errorf("%s has %d mounts, want exactly one", target, len(numbers))
	}
	dev, err := filepath.EvalSymlinks(filepath.Join(sysRoot, "dev", "block", numbers[0]))
	if err != nil {
		return "", "", fmt.Errorf("block device %s: %w", numbers[0], err)
	}
	return blockDeviceTarget(sysRoot, dev, 0)
}

func blockDeviceTarget(sysRoot, dev string, depth int) (string, string, error) {
	if depth > 4 {
		return "", "", fmt.Errorf("%s: device-mapper stack too deep", dev)
	}
	// A partition's disk is its parent directory.
	if _, err := os.Stat(filepath.Join(dev, "partition")); err == nil {
		dev = filepath.Dir(dev)
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", "", err
	}
	slaves, err := os.ReadDir(filepath.Join(dev, "slaves"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", "", err
	}
	if len(slaves) > 0 {
		transport, target := "", ""
		for _, slave := range slaves {
			slaveDev, err := filepath.EvalSymlinks(filepath.Join(dev, "slaves", slave.Name()))
			if err != nil {
				return "", "", err
			}
			t, g, err := blockDeviceTarget(sysRoot, slaveDev, depth+1)
			if err != nil {
				return "", "", err
			}
			if transport == "" {
				transport, target = t, g
			} else if t != transport || g != target {
				return "", "", fmt.Errorf("%s: slaves belong to %s %q and %s %q", filepath.Base(dev), transport, target, t, g)
			}
		}
		return transport, target, nil
	}
	root := filepath.Clean(sysRoot)
	for dir := dev; dir != root && dir != filepath.Dir(dir); dir = filepath.Dir(dir) {
		if b, err := os.ReadFile(filepath.Join(dir, "subsysnqn")); err == nil {
			if nqn := strings.TrimSpace(string(b)); nqn != "" {
				return transportNVMe, nqn, nil
			}
			return "", "", fmt.Errorf("%s: empty subsysnqn", dir)
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", "", err
		}
		if base := filepath.Base(dir); strings.HasPrefix(base, "session") {
			b, err := os.ReadFile(filepath.Join(dir, "iscsi_session", base, "targetname"))
			if err != nil {
				return "", "", err
			}
			if iqn := strings.TrimSpace(string(b)); iqn != "" {
				return transportISCSI, iqn, nil
			}
			return "", "", fmt.Errorf("%s: empty targetname", dir)
		}
	}
	return "", "", fmt.Errorf("%s: no NVMe subsystem or iSCSI session above it", dev)
}
