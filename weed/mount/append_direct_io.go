package mount

import (
	"syscall"

	"github.com/seaweedfs/go-fuse/v2/fuse"
)

// An append that goes through the kernel's page cache loses what makes it one.
// One write(2) can arrive as two WRITE requests, cut where a page ends, and a
// record of another mount then lands in the middle. An attribute reply with a
// new size can zero the end of the page the kernel is filling. With the
// writeback cache the kernel places the record at the size it has of the file,
// behind the records of other mounts, and sends whole pages later without
// saying that they were appended.
//
// With Option.AppendDirectIO an open with O_APPEND therefore bypasses the page
// cache (FOPEN_DIRECT_IO): each write(2) up to the request size arrives whole,
// at once and marked as an append, and is placed at the end of the file here.
//
// The price is that such an open cannot be mapped with MAP_SHARED, and that the
// kernel does not cache its reads. A mount that is the only writer of its files
// (Option.WritebackCache) has none of these problems and keeps the page cache.

// appendDirectIOFlag is FOPEN_DIRECT_IO for an open for appending.
func (wfs *WFS) appendDirectIOFlag(flags uint32) uint32 {
	if wfs.appendsBypassPageCache() && flags&syscall.O_APPEND != 0 && flags&o_ACCMODE != syscall.O_RDONLY {
		return fuse.FOPEN_DIRECT_IO
	}
	return 0
}

func (wfs *WFS) appendsBypassPageCache() bool {
	return wfs.option.AppendDirectIO && !wfs.option.WritebackCache && !wfs.option.IsMacOs
}

// isDirectAppend reports whether a write is a record as the application wrote
// it, rather than pages of the kernel's cache.
func (wfs *WFS) isDirectAppend(in *fuse.WriteIn) bool {
	return wfs.appendsBypassPageCache() && in.WriteFlags&fuse.WRITE_CACHE == 0 &&
		in.Flags&syscall.O_APPEND != 0 && wfs.fhMap.isAppendHandle(FileHandleId(in.Fh))
}

// isSyncDirectWrite reports a write on a direct open that asks to be synced,
// by O_SYNC or O_DSYNC on its open or RWF_SYNC or RWF_DSYNC on the write
// (Linux's O_SYNC holds the O_DSYNC bit). The kernel syncs such a write only
// when it goes through the page cache, so Write syncs it before replying.
// Every open of a CSI-encrypting mount is direct. A cached write is left to the
// kernel, which syncs it once all of its requests are in. An append open a
// handover brought may be direct whatever this mount's options.
func (wfs *WFS) isSyncDirectWrite(fh *FileHandle, in *fuse.WriteIn) bool {
	openFh := FileHandleId(in.Fh)
	return in.Flags&syscall.O_SYNC != 0 && (wfs.option.SSES3CSIWrite ||
		(wfs.appendsBypassPageCache() || fh.takenOver[openFh]) && wfs.fhMap.isAppendHandle(openFh))
}
