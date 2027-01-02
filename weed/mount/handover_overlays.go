package mount

import (
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	hpb "github.com/seaweedfs/seaweedfs/weed/pb/mount_handover_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// What else the mount keeps in memory that is keyed by a kernel-visible id,
// and how it crosses:
//
//	atimeMap, dirMtimeMap      cross (bounded, 8192 each): overlays on the attributes the
//	                           kernel sees; dropped, times would step back to the filer's.
//	peerDirTimes, movedDirs    dropped: every directory shows times from the takeover on
//	                           (dirTimesFrom). Those are earlier than one from a filer
//	                           whose clock is ahead, but a client lists again for any
//	                           other time, not only for a later one.
//	removedDirs                crosses: the only copy of a removed directory's entry, which
//	                           serves fstat on a descriptor still open until the final forget.
//	writebackContentErrors     crosses, set flags only (writeback mode): the sticky refusal of
//	                           an inode, until its forget; see handoverContentErrors.
//	exportedHandles            crosses its in-memory half (path, open count, pending removal,
//	                           unwritten record, owner) with -nfsExport; the records themselves
//	                           are on the filer already. Unwritten covers what the writer has
//	                           queued and what it has taken but not finished, a removal too,
//	                           which has neither path nor open count left.
//	openMtimeCache             dropped: only decides FOPEN_KEEP_CACHE, the next open refills it.
//	kernelAttrs                dropped as if evicted: for attrValidSec, an open of an inode
//	                           without a record has the kernel ask for its attributes again.
//	refreshingDirs             dropped: background directory refreshes, redone on demand.
//	pendingAsyncFlush, asyncFlushWg, asyncCreates, dirTimes
//	                           empty: export refuses while any is pending (FlushForHandover
//	                           saves dirTimes' directory times).
//	hardLinkLockTable, fhLockTable, metadataPublicationLocks
//	                           empty: locks of operations in flight, which the drain finished.
//	readAuth, chunkProofs      not carried: export refuses with a filer token configured.
//	meta cache, chunk cache    not carried: rebuilt (caches are a separate step).
//	metadata subscription      its position crosses (Identity.meta_resume_ts_ns).

func (wfs *WFS) exportOverlays(e *handoverEncoder) error {
	var frames []*hpb.HandoverFrame
	wfs.atimeMu.Lock()
	for inode, t := range wfs.atimeMap {
		frames = append(frames, &hpb.HandoverFrame{Body: &hpb.HandoverFrame_Atime{Atime: &hpb.InodeTime{Inode: inode, UnixNanos: t.UnixNano()}}})
	}
	wfs.atimeMu.Unlock()
	wfs.dirMtimeMu.Lock()
	for inode, t := range wfs.dirMtimeMap {
		frames = append(frames, &hpb.HandoverFrame{Body: &hpb.HandoverFrame_DirMtime{DirMtime: &hpb.InodeTime{Inode: inode, UnixNanos: t.UnixNano()}}})
	}
	wfs.dirMtimeMu.Unlock()
	wfs.removedDirMu.Lock()
	for inode, entry := range wfs.removedDirs {
		frames = append(frames, &hpb.HandoverFrame{Body: &hpb.HandoverFrame_RemovedDir{RemovedDir: &hpb.RemovedDir{Inode: inode, Entry: proto.Clone(entry).(*filer_pb.Entry)}}})
	}
	wfs.removedDirMu.Unlock()
	for _, rec := range wfs.exportContentErrors() {
		frames = append(frames, &hpb.HandoverFrame{Body: &hpb.HandoverFrame_ContentError{ContentError: rec}})
	}
	for _, rec := range wfs.exportedHandles.capture() {
		frames = append(frames, &hpb.HandoverFrame{Body: &hpb.HandoverFrame_NfsRecord{NfsRecord: rec}})
	}
	for _, f := range frames {
		if err := e.write(f); err != nil {
			return err
		}
	}
	return nil
}

func (wfs *WFS) importOverlays(imp *handoverImport) {
	wfs.atimeMu.Lock()
	for _, r := range imp.atimes {
		wfs.atimeMap[r.Inode] = time.Unix(0, r.UnixNanos)
	}
	wfs.atimeMu.Unlock()
	wfs.dirMtimeMu.Lock()
	for _, r := range imp.dirMtimes {
		wfs.dirMtimeMap[r.Inode] = time.Unix(0, r.UnixNanos)
	}
	wfs.dirMtimeMu.Unlock()
	wfs.startDirTimes() // requests come before StartBackgroundTasks
	if len(imp.removedDirs) > 0 {
		wfs.removedDirMu.Lock()
		if wfs.removedDirs == nil {
			wfs.removedDirs = make(map[uint64]*filer_pb.Entry, len(imp.removedDirs))
		}
		for _, r := range imp.removedDirs {
			wfs.removedDirs[r.Inode] = r.Entry
		}
		wfs.removedDirMu.Unlock()
	}
	wfs.exportedHandles.restore(imp.identity.NfsOwner, imp.nfs)
	// The kernel keeps the attributes the previous process sent it.
	wfs.openMtimeMu.Lock()
	wfs.kernelAttrsEvictedAt = wfs.kernelAttrClock()
	wfs.openMtimeMu.Unlock()
}

// capture lists the in-memory records of the nfs export registrations. A nil
// receiver (nfs export off) has none.
//
// A record is dirty when the filer does not hold its latest state for sure:
// the writer has it queued, has its write in flight, or waits to retry one that
// failed. The export stopped the writer first (handOver), so the successor,
// which registers under the same owner, writes these and no write of this
// process lands after its own. An inode whose removal timer has fired is only
// in the writer's hands, with no path and no open left, and its record says
// just that: dirty, and no path.
func (h *exportedHandles) capture() []*hpb.NfsRecord {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	inodes := make(map[uint64]struct{}, len(h.paths)+len(h.opens)+len(h.dirty)+len(h.unwritten))
	for inode := range h.paths {
		inodes[inode] = struct{}{}
	}
	for inode := range h.opens {
		inodes[inode] = struct{}{}
	}
	for inode := range h.dirty {
		inodes[inode] = struct{}{}
	}
	for inode := range h.unwritten {
		inodes[inode] = struct{}{}
	}
	records := make([]*hpb.NfsRecord, 0, len(inodes))
	for inode := range inodes {
		_, pendingRemoval := h.removals[inode]
		_, queued := h.dirty[inode]
		records = append(records, &hpb.NfsRecord{
			Inode:          inode,
			Path:           string(h.paths[inode]),
			Opens:          int64(h.opens[inode]),
			PendingRemoval: pendingRemoval,
			Dirty:          queued || h.unwritten[inode] > 0,
		})
	}
	return records
}

// restore installs records captured by another process. A record whose file
// was closed starts its removal timer again; one whose write had not reached
// the filer is written by the background loop, as it would have been: with no
// path, that write removes this mount's registration. The owner is the
// exporter's: a successor in a new pod has another hostname, and would
// otherwise neither replace nor remove the registrations already on the filer.
func (h *exportedHandles) restore(owner uint32, records []*hpb.NfsRecord) {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if owner != 0 {
		h.owner = owner
	}
	for _, r := range records {
		inode := r.Inode
		if r.Path != "" {
			h.paths[inode] = util.FullPath(r.Path)
		}
		if r.Opens > 0 {
			h.opens[inode] = int(r.Opens)
		}
		if r.Dirty {
			h.markDirty(inode)
		}
		if r.PendingRemoval && r.Opens <= 0 {
			var t *time.Timer
			t = time.AfterFunc(h.delay, func() {
				h.mu.Lock()
				defer h.mu.Unlock()
				if h.removals[inode] != t {
					return
				}
				delete(h.removals, inode)
				delete(h.paths, inode)
				h.markDirty(inode)
			})
			h.removals[inode] = t
		}
	}
}
