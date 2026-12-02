//go:build !linux

package storage

import (
	"errors"
	"os"
)

// punchHole is unsupported off Linux: the fence writes zeros instead.
func punchHole(*os.File, int64, int64) error { return errFencePunchUnsupported }

func punchUnsupported(err error) bool { return errors.Is(err, errFencePunchUnsupported) }
