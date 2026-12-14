//go:build unix

package main

import "syscall"

func deviceOf(dir string) (uint64, bool) {
	var st syscall.Stat_t
	if err := syscall.Stat(dir, &st); err != nil {
		return 0, false
	}
	return uint64(st.Dev), true //nolint:unconvert // int32 on some unix platforms
}
