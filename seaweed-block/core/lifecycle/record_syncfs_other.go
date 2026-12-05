//go:build !linux

package lifecycle

import (
	"fmt"
	"os"
)

func recordBatchSyncfsSupported(string) bool { return false }

func syncRecordFilesystem(*os.File) error { return fmt.Errorf("syncfs unavailable on this platform") }
