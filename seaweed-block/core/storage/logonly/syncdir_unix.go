//go:build !windows

package logonly

import "os"

// syncDir makes a directory's entries (a new or removed segment, a renamed
// meta file) durable.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
