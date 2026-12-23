package storage

import (
	"io"

	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	. "github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util/mem"
)

// rewriteCompareChunk is the most of a stored record checkRewrite holds at a
// time: every rewrite comparing at once holds one such buffer.
const rewriteCompareChunk = 256 * 1024

// rewriteRecordReader gives the reader checkRewrite reads a stored record
// through. A variable so tests can see and hold the read.
var rewriteRecordReader = func(r io.ReaderAt) io.ReaderAt { return r }

// rewriteCheck is what a write of a file id the volume already holds learned
// about the record it replaces before taking the volume's locks: whether the
// record holds the same cookie, checksum and data (isFileUnchanged's answer)
// and the record's header for the cookie check.
type rewriteCheck struct {
	offset   Offset
	size     Size
	revision uint16
	header   *needle.Needle
	same     bool
}

// checkRewrite compares n with the record of its id the volume holds, with no
// volume lock held. A write of an existing file id (a retried upload, a
// replica forward sent again) used to read that record under dataFileSyncLock
// and the exclusive dataFileAccessLock: isFileUnchanged read the whole record,
// the cookie check its header. On a disk with a deep read queue that read
// waited behind every read queued before it, while every other write and read
// of the volume waited for the locks, so the volume took one write per
// read-queue wait. Compared here, only this write waits for the disk, and it
// holds at most rewriteCompareChunk bytes of the record while it does.
//
// A write sent again while the first copy is still queued for the locks (a
// replica forward whose primary gave up waiting) finds no record yet, and
// would compare under the locks once the first copy landed: it first waits
// for the writes of its id that entered before it, as the locks would make it
// do anyway.
//
// Nil when n's id is new, the volume is not on a local disk, or the record
// could not be compared; the write then checks under the locks as before.
func (v *Volume) checkRewrite(n *needle.Needle, w *PendingWrite) *rewriteCheck {
	if w.earlier != nil {
		<-w.earlier
	}
	v.dataFileAccessLock.RLock()
	if v.nm == nil || v.DataBackend == nil {
		v.dataFileAccessLock.RUnlock()
		return nil
	}
	nv, ok := v.nm.Get(n.Id)
	disk, isDisk := v.DataBackend.(*backend.DiskFile)
	if !ok || nv.Offset.IsZero() || !nv.Size.IsValid() || !isDisk {
		v.dataFileAccessLock.RUnlock()
		return nil
	}
	// The snapshot stays safe to read after a compaction commit closes the
	// file: the read then fails, and the revision no longer matches anyway.
	f := disk.Snapshot()
	if f == nil {
		v.dataFileAccessLock.RUnlock()
		return nil
	}
	check := &rewriteCheck{offset: nv.Offset, size: nv.Size, revision: v.SuperBlock.CompactionRevision}
	version := v.Version()
	// isFileUnchanged's rule: a needle with a TTL is always rewritten, so its
	// data need not be compared; the cookie check still needs the header.
	alwaysRewritten := v.Ttl.String() != "" || n.HasTtl()
	v.dataFileAccessLock.RUnlock()

	if alwaysRewritten {
		header, err := n.StoredHeader(rewriteRecordReader(f), nv.Offset.ToActualOffset(), nv.Size)
		if err != nil {
			return nil
		}
		check.header = header
		return check
	}

	chunk := rewriteCompareChunk
	if len(n.Data) < chunk {
		chunk = max(len(n.Data), 1)
	}
	buf := mem.Allocate(chunk)
	defer mem.Free(buf)
	header, same, err := n.CompareStored(rewriteRecordReader(f), nv.Offset.ToActualOffset(), nv.Size, version, buf)
	if err != nil {
		return nil
	}
	check.header, check.same = header, same
	return check
}

// noteRewrite keeps a write's rewriteCheck with its pending entry.
func (v *Volume) noteRewrite(w *PendingWrite, check *rewriteCheck) {
	v.pendingWrites.Lock()
	defer v.pendingWrites.Unlock()
	w.rewrite = check
}

// rewriteFor returns n's rewriteCheck if it still describes the record the
// needle map holds for n's id (nv, ok): same offset and size, and no
// compaction commit since. Called under the volume's write locks.
func (v *Volume) rewriteFor(n *needle.Needle, nv *needle_map.NeedleValue, ok bool) *rewriteCheck {
	v.pendingWrites.Lock()
	var check *rewriteCheck
	for _, w := range v.pendingWrites.byId[n.Id] {
		if w.n == n && w.done != nil {
			check = w.rewrite
			break
		}
	}
	v.pendingWrites.Unlock()
	if check == nil || !ok || nv.Offset != check.offset || nv.Size != check.size ||
		v.SuperBlock.CompactionRevision != check.revision {
		return nil
	}
	return check
}

// storedHeader is the stored record's header, nil without a check.
func (c *rewriteCheck) storedHeader() *needle.Needle {
	if c == nil {
		return nil
	}
	return c.header
}
