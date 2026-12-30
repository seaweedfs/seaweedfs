package mount

import (
	"bytes"
	"context"
	"syscall"
	"unicode/utf8"

	"github.com/seaweedfs/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// Lookup is called by the kernel when the VFS wants to know
// about a file inside a directory. Many lookup calls can
// occur in parallel, but only one call happens for each (dir,
// name) pair.

func (wfs *WFS) Lookup(cancel <-chan struct{}, header *fuse.InHeader, name string, out *fuse.EntryOut) (code fuse.Status) {

	if !utf8.ValidString(name) {
		return fuse.ENOENT
	}
	var s fuse.Status
	if name, s = checkName(name); s != fuse.OK {
		return s
	}

	ctx, cancelFunc := ctxFromCancel(cancel)
	defer cancelFunc()

	if name == "." || name == ".." {
		defer func() { code = handleStatus(code) }()
	}
	moves := wfs.inodeToPath.DirMoves()
	var fullFilePath, dirPath util.FullPath
	var dirInode, possibleInode uint64
	if name == "." || name == ".." {
		if fullFilePath, possibleInode, code = wfs.resolveDotName(ctx, header.NodeId, name); code != fuse.OK {
			return code
		}
		if fullFilePath == util.FullPath(wfs.option.FilerMountRootPath) {
			wfs.outputRootEntry(out)
			return fuse.OK
		}
	} else {
		if dirPath, code = wfs.inodeToPath.GetPath(header.NodeId); code != fuse.OK {
			return wfs.pathlessDirStatus(header.NodeId, code)
		}
		dirInode, fullFilePath = header.NodeId, dirPath.Child(name)
	}

	// Use shared lookup logic that checks cache first, then filer if needed
	localEntry, version, status := wfs.lookupEntry(ctx, fullFilePath)
	for try := 0; status == fuse.ENOENT && dirPath != "" && try < 10; try++ {
		again, code := wfs.renamedMeanwhile(ctx, header.NodeId, &dirPath, name)
		if code != fuse.OK {
			return code
		}
		if !again {
			break
		}
		fullFilePath = dirPath.Child(name)
		localEntry, version, status = wfs.lookupEntry(ctx, fullFilePath)
	}
	var stale util.FullPath
	if name == "." && (status == fuse.ENOENT || status == fuse.OK && !sameFile(possibleInode, fullFilePath, localEntry)) {
		// the name the mount remembers can be gone in a rename it did not see
		if _, retained := wfs.inodeToPath.GetForgottenPath(possibleInode); retained {
			stale = fullFilePath
			if fullFilePath, code = wfs.exportedPath(ctx, possibleInode); code != fuse.OK {
				return code
			}
			localEntry, version, status = wfs.lookupEntry(ctx, fullFilePath)
		}
	}
	if status != fuse.OK {
		if status == fuse.ENOENT && name == "." {
			return fuse.Status(syscall.ESTALE)
		}
		return status
	}
	inode := possibleInode
	if name == "." {
		if !sameFile(inode, fullFilePath, localEntry) {
			return fuse.Status(syscall.ESTALE)
		}
		wfs.inodeToPath.RememberForgotten(inode, fullFilePath, stale)
		if !wfs.inodeToPath.LookupHandle(fullFilePath, inode, localEntry.IsDirectory(), localEntry.CommitTsNs, moves) {
			return fuse.Status(syscall.ESTALE)
		}
	} else {
		inode = wfs.inodeToPath.LookupStored(dirInode, fullFilePath, localEntry.Crtime.Unix(), localEntry.IsDirectory(), len(localEntry.HardLinkId) > 0, wfs.hardLinkInode(localEntry.Inode, localEntry.HardLinkId), true, localEntry.CommitTsNs, moves)
		if inode == 0 {
			// The directory was renamed while the answer was on the way.
			return wfs.Lookup(cancel, header, name, out)
		}
		wfs.indexInode(ctx, fullFilePath, localEntry)
	}

	fh, open := wfs.fhMap.FindFileHandle(inode)
	if open {
		fh.entryLock.RLock()
		dir, _ := fullFilePath.DirAndName()
		if entry := fh.GetEntry().filerEntry(dir); entry != nil {
			glog.V(4).Infof("lookup opened file %s size %d", fullFilePath, entry.FileSize)
			localEntry = entry
		}
		fh.entryLock.RUnlock()
	}

	wfs.outputFilerEntry(out, inode, localEntry)

	if localEntry.IsDirectory() {
		wfs.applyInMemoryDirMtime(&out.Attr, inode)
		if wfs.option.PosixDirNlink {
			wfs.applyDirNlink(&out.Attr, fullFilePath)
		}
	} else if !open && version.signature != 0 && !wfs.option.SSES3CSIWrite {
		wfs.lookupAnswers.keep(&lookupAnswer{path: fullFilePath, inode: inode, entry: localEntry, version: version})
	}

	return fuse.OK

}

// hardLinkInode returns the inode number a name of the hard-linked file
// hardLinkId names goes to: the one stored with it, which all names of a file
// share. Another hard-linked file may store the same number: while that one is
// open here, the names go to a number derived from the file's own link id, and
// keep going there while the table holds it or a handle on it is still draining.
func (wfs *WFS) hardLinkInode(inode uint64, hardLinkId []byte) uint64 {
	if len(hardLinkId) == 0 {
		return inode
	}
	own := linkIdInode(hardLinkId)
	if _, open := wfs.fhMap.FindFileHandle(own); open || wfs.inodeToPath.HasInode(own) {
		return own
	}
	fh, open := wfs.fhMap.FindFileHandle(inode)
	if !open {
		return inode
	}
	if held := fh.baseEntry.Load().GetHardLinkId(); len(held) == 0 || bytes.Equal(held, hardLinkId) {
		return inode
	}
	return own
}

func linkIdInode(hardLinkId []byte) uint64 {
	return util.NormalizeInode(uint64(util.HashStringToLong(string(hardLinkId))))
}

// handleStatus gives a failure to find a file by its handle the one status that
// the kernel's NFS server has its clients try again on. It passes any other on
// as ESTALE, and they give the file up.
func handleStatus(status fuse.Status) fuse.Status {
	switch status {
	case fuse.OK, fuse.ENOENT, fuse.Status(syscall.ESTALE):
		return status
	}
	return fuse.Status(syscall.ETIMEDOUT)
}

// resolveDotName answers the lookups the kernel sends to decode a file
// handle: "." on the handle's node id, which it may have forgotten, or which
// an earlier mount had open, and ".." for a directory's parent. "." keeps the
// handle's node id, or fails ESTALE when its path now belongs to another inode.
func (wfs *WFS) resolveDotName(ctx context.Context, nodeId uint64, name string) (util.FullPath, uint64, fuse.Status) {
	path, code := wfs.inodeToPath.GetPath(nodeId)
	if code != fuse.OK {
		forgotten, found := wfs.inodeToPath.GetForgottenPath(nodeId)
		if !found {
			if forgotten, code = wfs.exportedPath(ctx, nodeId); code != fuse.OK {
				return "", 0, code
			}
		}
		if inode, known := wfs.inodeToPath.GetInode(forgotten); known && inode != nodeId {
			return "", 0, fuse.Status(syscall.ESTALE)
		}
		path = forgotten
	}
	if name == "." {
		return path, nodeId, fuse.OK
	}
	if path == util.FullPath(wfs.option.FilerMountRootPath) {
		return path, 0, fuse.OK
	}
	dir, _ := path.DirAndName()
	return util.FullPath(dir), 0, fuse.OK
}

func (wfs *WFS) outputRootEntry(out *fuse.EntryOut) {
	wfs.inodeToPath.IncrementNlookup(1)
	var attr fuse.AttrOut
	wfs.setRootAttr(&attr)
	out.NodeId = 1
	out.Generation = 1
	out.EntryValid = wfs.entryValidSec
	out.AttrValid = attr.AttrValid
	out.Attr = attr.Attr
}

// sameFile reports whether entry, found at path, is the file inode names, and
// not one created at that path since. A hard link may have the number its link
// id gives instead of the stored one.
func sameFile(inode uint64, path util.FullPath, entry *filer.Entry) bool {
	if entry.Inode != 0 {
		return entry.Inode == inode || len(entry.HardLinkId) > 0 && linkIdInode(entry.HardLinkId) == inode
	}
	return path.AsInode(entry.Crtime.Unix()) == inode
}
