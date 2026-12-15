//go:build linux

package backend

import (
	"os"

	"golang.org/x/sys/unix"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/stats"
)

// PreallocateSupported reports whether CreateVolumeFile reserves the
// requested size on this platform.
const PreallocateSupported = true

func CreateVolumeFile(fileName string, preallocate int64, memoryMapSizeMB uint32) (BackendStorageFile, error) {
	file, e := OpenVolumeFile(fileName, os.O_RDWR|os.O_CREATE|os.O_TRUNC)
	if e != nil {
		return nil, e
	}
	if _, err := setExtentSizeHint(file); err != nil {
		stats.VolumeServerDatLayoutFailuresCounter.WithLabelValues(DatLayoutOpExtentHint).Inc()
		warnExtentHint(fileName, err)
	}
	if preallocate != 0 {
		if err := unix.Fallocate(int(file.Fd()), unix.FALLOC_FL_KEEP_SIZE, 0, preallocate); err != nil {
			stats.VolumeServerDatLayoutFailuresCounter.WithLabelValues(DatLayoutOpPrealloc).Inc()
			glog.Warningf("Preallocate %d bytes disk space for %s: %v", preallocate, fileName, err)
		} else {
			glog.V(1).Infof("Preallocated %d bytes disk space for %s", preallocate, fileName)
		}
	}
	return NewDiskFile(file), nil
}

// TrimPreallocation frees what CreateVolumeFile reserved past the end of a file
// that came out shorter than reserved, keeping at least keep bytes.
func TrimPreallocation(b BackendStorageFile, keep, reserved int64) {
	df, ok := b.(*DiskFile)
	if !ok || df.File == nil {
		return
	}
	size, _, err := df.GetStat()
	if err != nil {
		return
	}
	from := max(size, keep)
	if from >= reserved {
		return
	}
	// Truncating to the current size frees blocks past EOF; ext4 ignores a
	// hole punched there.
	err = df.File.Truncate(size)
	if err == nil && keep > size {
		err = unix.Fallocate(int(df.File.Fd()), unix.FALLOC_FL_KEEP_SIZE, 0, keep)
	}
	if err != nil {
		stats.VolumeServerDatLayoutFailuresCounter.WithLabelValues(DatLayoutOpPrealloc).Inc()
		glog.V(1).Infof("trim preallocation of %s to %d: %v", df.Name(), from, err)
	}
}
