//go:build !linux

package backend

import (
	"errors"
	"os"
)

const readModeSupported = false

var errReadModeUnsupported = errors.New("dat read mode is Linux-only")

func adviseRandom(*os.File) error { return errReadModeUnsupported }

func openDirect(string) (*os.File, error) { return nil, errReadModeUnsupported }

func readDontCache(*os.File, []byte, int64) (int, bool, error) {
	return 0, true, errReadModeUnsupported
}

func readDirect(*os.File, []byte, int64) (int, bool, error) {
	return 0, true, errReadModeUnsupported
}
