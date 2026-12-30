//go:build !linux

package storage

import (
	"errors"
	"os"
)

// punchHole is not there: the caller writes zeros.
func punchHole(*os.File, int64, int64) error { return errors.ErrUnsupported }
