//go:build !linux

package lifecycle

import "errors"

func directoryDevice(string) (uint64, error) {
	return 0, errors.New("filesystem device comparison is unavailable on this platform")
}
