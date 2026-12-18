//go:build !linux

package storage

// deviceOf cannot tell devices apart here; the check skips it.
func deviceOf(string) (uint64, error) { return 0, errDeviceUnknown }
