//go:build !linux

package storage

import (
	"errors"
	"os"
)

func defaultDataSyncMode(*os.File) (string, string) {
	return "fsync", "device cache detection requires Linux"
}

func dataSyncSupported() error {
	return errors.New("storage: fdatasync/prezero experiment requires Linux")
}
func fdatasyncFile(*os.File) error                       { return dataSyncSupported() }
func verifyInitializedFile(*os.File, int64, int64) error { return dataSyncSupported() }

func fallocateFile(*os.File, int64) error                    { return dataSyncSupported() }
func verifyAllocatedFile(*os.File, int64, int64, bool) error { return dataSyncSupported() }
