//go:build !windows

package shell

import (
	"os"
	"syscall"
)

func metaFileHasLinks(_ *os.File, info os.FileInfo) (bool, error) {
	return info.Sys().(*syscall.Stat_t).Nlink > 1, nil
}
