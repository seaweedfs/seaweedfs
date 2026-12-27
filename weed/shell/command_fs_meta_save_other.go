//go:build !linux

package shell

import "os"

func setMetaAccess(f *os.File, _ string, mode os.FileMode) error {
	return f.Chmod(mode)
}
