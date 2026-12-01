package main

import (
	"errors"
	"fmt"
	"os"
	"path"
	"strconv"
	"strings"
)

// cgroupMemoryLimitMiB reads the current unified cgroup and its ancestors:
// a parent's finite limit also constrains this holder. Zero means no v2 limit.
// Use slash paths even in fixture tests on non-Linux hosts.
func cgroupMemoryLimitMiB(readFile func(string) ([]byte, error)) (int64, error) {
	data, err := readFile("/proc/self/cgroup")
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	group := ""
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "0::") {
			group = strings.TrimPrefix(line, "0::")
			break
		}
	}
	if group == "" {
		return 0, nil
	}
	if !strings.HasPrefix(group, "/") {
		return 0, fmt.Errorf("invalid unified cgroup path %q", group)
	}
	for _, part := range strings.Split(group, "/") {
		if part == ".." {
			return 0, fmt.Errorf("unified cgroup path escapes its mount: %q", group)
		}
	}
	var limit int64
	for group = path.Clean(group); ; group = path.Dir(group) {
		name := path.Join("/sys/fs/cgroup", group, "memory.max")
		value, err := readFile(name)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return 0, fmt.Errorf("%s: %w", name, err)
		}
		if err == nil && strings.TrimSpace(string(value)) != "max" {
			n, err := strconv.ParseInt(strings.TrimSpace(string(value)), 10, 64)
			if err != nil || n <= 0 {
				return 0, fmt.Errorf("invalid %s value %q", name, value)
			}
			if limit == 0 || n < limit {
				limit = n
			}
		}
		if group == "/" {
			break
		}
	}
	if limit == 0 {
		return 0, nil
	}
	// Divide before multiplying to avoid overflow near MaxInt64.
	mib := (limit/10*9 + limit%10*9/10) >> 20
	if mib == 0 {
		return 0, fmt.Errorf("cgroup memory limit %d is too small for a MiB soft limit", limit)
	}
	return mib, nil
}
