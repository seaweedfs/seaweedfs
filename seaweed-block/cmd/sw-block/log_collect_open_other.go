//go:build !linux && !windows

package main

import (
	"errors"
	"os"
)

func openBundleLog(path string) (*os.File, error) {
	return nil, errors.New("safe local log acquisition is unavailable on this platform")
}
