package lifecycle

import (
	"log"
	"path/filepath"
)

// Isolated subprocess tests replace device lookup without requiring mounts.
var statDirectoryDevice = directoryDevice

// syncStoreAncestors protects every directory entry MkdirAll can create.
// A mount point predates product startup: sync its filesystem root, but do not
// cross into the installer's filesystem. Unknown devices keep the full walk.
// The caller's separate records-directory recovery barrier remains mandatory.
func syncStoreAncestors(dir string, syncDir func(string) error) {
	device, err := statDirectoryDevice(dir)
	checkBoundary := err == nil
	if err != nil {
		logDeviceFallback(dir, err)
	}
	for parent := filepath.Dir(dir); ; parent = filepath.Dir(parent) {
		if checkBoundary {
			parentDevice, err := statDirectoryDevice(parent)
			if err != nil {
				logDeviceFallback(parent, err)
				checkBoundary = false
			} else if parentDevice != device {
				break
			}
		}
		if err := syncDir(parent); err != nil {
			log.Printf("lifecycle: could not sync %s (%v): the store directory entry may not survive a crash right after its creation", parent, err)
		}
		if parent == filepath.Dir(parent) {
			break
		}
	}
}

func logDeviceFallback(path string, err error) {
	log.Printf("lifecycle: could not determine filesystem device for %s (%v): syncing ancestors through the filesystem root", path, err)
}
