//go:build !linux

package lifecycle

import (
	"fmt"
	"os"
)

const recordBatchSyncfsSupported = false

func syncRecordFilesystem(*os.File) error { return fmt.Errorf("syncfs unavailable on this platform") }
