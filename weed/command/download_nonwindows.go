//go:build !windows

package command

import "os"

func checkDownloadAccess(_, _ *os.File) error {
	return nil
}
