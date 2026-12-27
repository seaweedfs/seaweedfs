//go:build !linux && !windows && !darwin

package shell

import "os"

func setMetaAccess(f, _ *os.File, mode os.FileMode) error {
	return f.Chmod(mode)
}
