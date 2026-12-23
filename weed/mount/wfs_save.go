package mount

import (
	"context"
	"fmt"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// saveEntry stores entry at path on the filer, retrying a failed update. A
// bestEffort update, whose outcome changes nothing for its caller, is tried
// once and its failure logged at V(1).
func (wfs *WFS) saveEntry(path util.FullPath, entry *filer_pb.Entry, bestEffort bool) (code fuse.Status) {

	parentDir, _ := path.DirAndName()
	inode, _ := wfs.inodeToPath.GetInode(path)

	wfs.mapPbIdFromLocalToFiler(entry)
	defer wfs.mapPbIdFromFilerToLocal(entry)

	request := &filer_pb.UpdateEntryRequest{
		Directory:  parentDir,
		Entry:      entry,
		Signatures: []int32{wfs.signature},
	}

	glog.V(1).Infof("save entry %s", path)

	var resp *filer_pb.UpdateEntryResponse
	update := func() error {
		var callErr error
		resp, callErr = wfs.streamUpdateEntry(context.Background(), request)
		return callErr
	}
	var err error
	if bestEffort {
		err = update()
	} else {
		err = retryMetadataFlushIf(context.Background(), update, isRetryableFilerError, func(nextAttempt, totalAttempts int, backoff time.Duration, err error) {
			glog.Warningf("saveEntry %s: retrying UpdateEntry (attempt %d/%d) after %v: %v",
				path, nextAttempt, totalAttempts, backoff, err)
		})
	}

	if err != nil {
		// Wrap with %w so grpcErrorToFuseStatus can still unwrap the gRPC status
		// (e.g. codes.Canceled → ETIMEDOUT). Using %v would stringify the error and
		// status.FromError would fall through to the default EIO.
		err = fmt.Errorf("UpdateEntry dir %s: %w", path, err)
		fuseStatus := grpcErrorToFuseStatus(err)
		if bestEffort {
			glog.V(1).Infof("saveEntry %s: %v (best effort, not retried)", path, err)
		} else if fuseStatus == fuse.EIO {
			glog.Errorf("saveEntry failed for %s: %v (returning EIO)", path, err)
		} else {
			glog.V(1).Infof("saveEntry failed for %s: %v (returning %v)", path, err, fuseStatus)
		}
		return fuseStatus
	}

	wfs.applySavedEntry(path, inode, entry, resp)
	return fuse.OK
}

// applySavedEntry publishes an acknowledged entry with filer-side uid/gid.
// inode is the node path named when the entry was sent.
func (wfs *WFS) applySavedEntry(path util.FullPath, inode uint64, entry *filer_pb.Entry, resp *filer_pb.UpdateEntryResponse) {
	parentDir, _ := path.DirAndName()
	// The mutation is acknowledged; bring any open handle for this path up
	// to the acknowledged state — a handle opened while this save was in
	// flight holds an older entry, and advancing its version alone would
	// fence out the events carrying what it lacks. A no-change update
	// returns no event but still carries the log position it confirmed.
	ackVersion := ackVersionTsNs(resp)
	// A peer's rename may have given path to another file meanwhile, which
	// the cache has there now: the answer is for neither.
	now, found := wfs.inodeToPath.GetInode(path)
	if found && inode != 0 && now != inode {
		return
	}
	if found && now == inode {
		if fh, fhFound := wfs.fhMap.FindFileHandle(inode); fhFound {
			ackedEntry := proto.Clone(entry).(*filer_pb.Entry)
			wfs.mapPbIdFromFilerToLocal(ackedEntry)
			fh.installAckedEntry(ackedEntry, ackVersion, resp.GetLogSignature())
		}
	}

	event := resp.GetMetadataEvent()
	if event == nil {
		event = metadataUpdateEvent(parentDir, entry)
		if event != nil {
			event.TsNs = ackVersion
		}
	}
	if applyErr := wfs.applyLocalMetadataEvent(context.Background(), event); applyErr != nil {
		glog.Warningf("saveEntry %s: best-effort metadata apply failed: %v", path, applyErr)
		wfs.inodeToPath.InvalidateChildrenCache(util.FullPath(parentDir))
	}

}

func (wfs *WFS) mapPbIdFromFilerToLocal(entry *filer_pb.Entry) {
	if entry.Attributes == nil {
		return
	}
	entry.Attributes.Uid, entry.Attributes.Gid = wfs.option.UidGidMapper.FilerToLocal(entry.Attributes.Uid, entry.Attributes.Gid)
}
func (wfs *WFS) mapPbIdFromLocalToFiler(entry *filer_pb.Entry) {
	if entry.Attributes == nil {
		return
	}
	entry.Attributes.Uid, entry.Attributes.Gid = wfs.option.UidGidMapper.LocalToFiler(entry.Attributes.Uid, entry.Attributes.Gid)
}

// checkName refuses a name that is not valid UTF-8 instead of rewriting it:
// proto string fields cannot carry it, and any rewrite maps different names
// to one entry.
func checkName(name string) (string, fuse.Status) {
	if !utf8.ValidString(name) {
		return name, fuse.Status(syscall.EILSEQ)
	}
	// The Linux FUSE kernel module enforces NAME_MAX=255 at the VFS layer.
	// Return ENAMETOOLONG early to avoid creating entries that cannot be
	// looked up via normal syscalls (stat, chmod, etc.).
	if len(name) > 255 {
		return name, fuse.Status(syscall.ENAMETOOLONG)
	}
	return name, fuse.OK
}
