package mount

import (
	"context"
	"errors"
	"os"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

/** Create a symbolic link */
func (wfs *WFS) Symlink(cancel <-chan struct{}, header *fuse.InHeader, target string, name string, out *fuse.EntryOut) (code fuse.Status) {

	if wfs.IsOverQuotaWithUncommitted() {
		return fuse.Status(syscall.ENOSPC)
	}
	var s fuse.Status
	if name, s = checkName(name); s != fuse.OK {
		return s
	}

	dirPath, unlock, code := wfs.lockCreateDir(header.NodeId, name)
	if code != fuse.OK {
		return code
	}
	defer unlock()
	if code := wfs.mayMakeNameIn(context.Background(), header.NodeId, dirPath); code != fuse.OK {
		return code
	}
	parentEntry, _, code := wfs.maybeLoadEntry(context.Background(), dirPath)
	if code != fuse.OK {
		return code
	}
	entryFullPath := dirPath.Child(name)

	createTime := time.Now()
	now, nowNs := createTime.Unix(), createStampNs(createTime)
	// Pre-allocate the mount's local inode so the filer stores the same
	// object identity we report to the kernel below. Without this, the filer
	// assigns its own inode and subsequent cached reads would disagree with
	// the inode we return from Symlink.
	inode := wfs.inodeToPath.AllocateInode()
	request := &filer_pb.CreateEntryRequest{
		Directory: string(dirPath),
		Entry: &filer_pb.Entry{
			Name:        name,
			IsDirectory: false,
			Attributes: &filer_pb.FuseAttributes{
				Mtime:         now,
				MtimeNs:       nowNs,
				Crtime:        now,
				Ctime:         now,
				CtimeNs:       nowNs,
				FileMode:      uint32(os.FileMode(0777) | os.ModeSymlink),
				Uid:           header.Uid,
				Gid:           header.Gid,
				SymlinkTarget: target,
				Inode:         inode,
			},
		},
		Signatures:               []int32{wfs.signature},
		SkipCheckParentDirectory: true,
		// symlink(2) fails on a name that exists, as mkdir(2) does. Without
		// OExcl the filer stores a duplicate as an update: a file another
		// mount created there, which this mount has not seen yet, would
		// become the link, and the filer would delete the file's data.
		OExcl: true,
	}

	inheritGroup(parentEntry, request.Entry)
	wfs.markIndexed(request.Entry.Attributes)
	wfs.mapPbIdFromLocalToFiler(request.Entry)

	var answerLost atomic.Bool
	resp, err := wfs.streamCreateEntry(context.Background(), request, &answerLost)
	if errors.Is(err, filer_pb.ErrEntryAlreadyExists) && answerLost.Load() {
		if stored, tsNs := wfs.ownExclusiveCreate(dirPath, request.Entry); stored != nil {
			glog.V(0).Infof("symlink %s: %v, but the link is this symlink's own: its answer was lost", entryFullPath, err)
			resp, err = &filer_pb.CreateEntryResponse{MetadataEvent: ownCreateEvent(dirPath, stored, tsNs)}, nil
		}
	}
	if err == nil {
		event := resp.GetMetadataEvent()
		if event == nil {
			event = metadataCreateEvent(string(dirPath), request.Entry)
		}
		if applyErr := wfs.applyLocalMetadataEvent(context.Background(), event); applyErr != nil {
			glog.Warningf("symlink %s: best-effort metadata apply failed: %v", entryFullPath, applyErr)
			wfs.inodeToPath.InvalidateChildrenCache(dirPath)
		}
		wfs.touchDirMtimeCtimeBest(dirPath)
	}

	// Map back to local uid/gid before writing to the kernel.
	wfs.mapPbIdFromFilerToLocal(request.Entry)

	if err != nil {
		glog.V(0).Infof("Symlink %s => %s: %v", entryFullPath, target, err)
		if errors.Is(err, filer_pb.ErrEntryAlreadyExists) {
			// See Mkdir: the next lookup must fetch the entry holding the name.
			wfs.inodeToPath.InvalidateChildrenCache(dirPath)
		}
		return entryCreateErrorToFuseStatus(err)
	}

	wfs.releaseDeletedName(entryFullPath)
	inode = wfs.inodeToPath.Lookup(entryFullPath, request.Entry.Attributes.Crtime, false, false, inode, true)

	wfs.outputPbEntry(out, inode, request.Entry)

	return fuse.OK
}

func (wfs *WFS) Readlink(cancel <-chan struct{}, header *fuse.InHeader) (out []byte, code fuse.Status) {
	ctx, cancelFunc := ctxFromCancel(cancel)
	defer cancelFunc()
	_, _, entry, status := wfs.readNode(ctx, header.NodeId)
	if status != fuse.OK {
		return nil, status
	}
	if os.FileMode(entry.Attributes.FileMode)&os.ModeSymlink == 0 {
		return nil, fuse.EINVAL
	}

	return []byte(entry.Attributes.SymlinkTarget), fuse.OK
}
