package fragmentation

import (
	"errors"
	"os"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	fsIocFiemap         = 0xC020660B
	fiemapFlagSync      = 0x1
	fiemapExtentLast    = 0x1
	fiemapExtentEncoded = 0x8
	fiemapBatch         = 256
)

type fiemapExtent struct {
	logical  uint64
	physical uint64
	length   uint64
	_        [2]uint64
	flags    uint32
	_        [3]uint32
}

type fiemapRequest struct {
	start         uint64
	length        uint64
	flags         uint32
	mappedExtents uint32
	extentCount   uint32
	_             uint32
	extents       [fiemapBatch]fiemapExtent
}

// FileExtents returns the extents of f in file order.
func FileExtents(f *os.File) ([]Extent, error) {
	var out []Extent
	req := &fiemapRequest{}
	var start uint64
	for {
		*req = fiemapRequest{start: start, length: ^uint64(0), flags: fiemapFlagSync, extentCount: fiemapBatch}
		_, _, errno := unix.Syscall(unix.SYS_IOCTL, f.Fd(), fsIocFiemap, uintptr(unsafe.Pointer(req)))
		if errno != 0 {
			if errors.Is(errno, unix.EOPNOTSUPP) || errors.Is(errno, unix.ENOTTY) {
				return nil, ErrUnsupported
			}
			return nil, &os.PathError{Op: "fiemap", Path: f.Name(), Err: errno}
		}
		if req.mappedExtents == 0 {
			return out, nil
		}
		for _, e := range req.extents[:req.mappedExtents] {
			if e.flags&fiemapExtentEncoded != 0 {
				return nil, ErrEncoded
			}
			out = append(out, Extent{Logical: int64(e.logical), Physical: int64(e.physical), Length: int64(e.length)})
			if e.flags&fiemapExtentLast != 0 {
				return out, nil
			}
		}
		last := req.extents[req.mappedExtents-1]
		start = last.logical + last.length
	}
}
