//go:build !windows

package shell

import (
	"os"
	"syscall"
)

func metaFileHasLinks(_ *os.File, info os.FileInfo) (bool, error) {
	return info.Sys().(*syscall.Stat_t).Nlink > 1, nil
}

func createMetaReplacement(name string) (*os.File, error) {
	return os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
}
