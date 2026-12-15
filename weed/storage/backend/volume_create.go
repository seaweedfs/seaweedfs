//go:build !linux && !windows

package backend

import (
	"os"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

// PreallocateSupported reports whether CreateVolumeFile reserves the
// requested size on this platform.
const PreallocateSupported = false

func CreateVolumeFile(fileName string, preallocate int64, memoryMapSizeMB uint32) (BackendStorageFile, error) {
	file, e := OpenVolumeFile(fileName, os.O_RDWR|os.O_CREATE|os.O_TRUNC)
	if e != nil {
		return nil, e
	}
	if preallocate > 0 {
		glog.V(2).Infof("Preallocated disk space for %s is not supported", fileName)
	}
	return NewDiskFile(file), nil
}

func TrimPreallocation(b BackendStorageFile, keep, reserved int64) {}
