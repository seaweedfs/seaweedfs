//go:build !windows

package security

import "os"

// openFilerTokenFile opens path for reading. A rename that replaces the file
// does not wait for open handles here.
func openFilerTokenFile(path string) (*os.File, error) {
	return os.Open(path)
}
