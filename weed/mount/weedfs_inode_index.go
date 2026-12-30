package mount

import (
	"context"
	"errors"
	"sync"
	"syscall"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	inodeIndexBatch    = 256
	inodeIndexAttempts = 3
	// maxInodesToIndex bounds the files that wait to be indexed: the next
	// lookup waits too, instead of handing out a handle that a restart loses.
	maxInodesToIndex = 1 << 16
)

// inodeIndexer has the filer index, in the background, the files whose numbers
// an NFS client may get in a handle.
type inodeIndexer struct {
	send    func(items []*filer_pb.IndexInodesRequest_Item) error
	mu      sync.Mutex
	pending map[uint64]util.FullPath
	sending bool
	room    chan struct{} // closed when a full pending has been taken from
}

// add notes the file and returns at once, or when ctx ends, unless too many wait.
func (x *inodeIndexer) add(ctx context.Context, inode uint64, path util.FullPath) {
	x.mu.Lock()
	for len(x.pending) >= maxInodesToIndex {
		if x.room == nil {
			x.room = make(chan struct{})
		}
		room := x.room
		x.mu.Unlock()
		select {
		case <-room:
		case <-ctx.Done():
			return
		}
		x.mu.Lock()
	}
	defer x.mu.Unlock()
	if x.pending == nil {
		x.pending = make(map[uint64]util.FullPath)
	}
	x.pending[inode] = path
	if !x.sending {
		x.sending = true
		go x.run()
	}
}

func (x *inodeIndexer) run() {
	for {
		x.mu.Lock()
		var items []*filer_pb.IndexInodesRequest_Item
		for inode, path := range x.pending {
			if len(items) == inodeIndexBatch {
				break
			}
			dir, name := path.DirAndName()
			items = append(items, &filer_pb.IndexInodesRequest_Item{Directory: dir, Name: name, Inode: inode})
			delete(x.pending, inode)
		}
		if x.room != nil {
			close(x.room)
			x.room = nil
		}
		x.sending = len(items) > 0
		x.mu.Unlock()
		if len(items) == 0 {
			return
		}
		for attempt := 1; ; attempt++ {
			err := x.send(items)
			if err == nil {
				break
			}
			if attempt == inodeIndexAttempts {
				glog.Warningf("index %d files for nfs handles: %v", len(items), err)
				break
			}
			time.Sleep(exportedHandleRetryDelay)
		}
	}
}

// indexesInodes reports whether the filers find the files of this exported
// mount by their numbers. They refuse the mounts that use scoped tokens.
func (wfs *WFS) indexesInodes(ctx context.Context) bool {
	return wfs.option.NfsExport && wfs.option.FilerTokenSource == nil && wfs.filerNowHas(ctx, filer_pb.OfEveryFiler(filer_pb.CapabilityInodeIndex))
}

// isAboveBuckets reports whether the mount shows several buckets: a filer that
// keeps the numbers of each apart then has to find out which one to look in.
func (wfs *WFS) isAboveBuckets() bool {
	return wfs.option.FilerMountRootPath == "/" || wfs.option.FilerMountRootPath == "/buckets"
}

func (wfs *WFS) indexesFromRoot(ctx context.Context) bool {
	return wfs.isAboveBuckets() && wfs.filerNowHas(ctx, filer_pb.OfEveryFiler(filer_pb.CapabilityInodeIndexFromRoot))
}

// indexesEveryInode reports whether the filers find every file of the mount.
func (wfs *WFS) indexesEveryInode() bool {
	ctx := context.Background()
	return wfs.indexesInodes(ctx) && (!wfs.isAboveBuckets() || wfs.indexesFromRoot(ctx))
}

// markIndexed has the filer index a file that is about to be created.
func (wfs *WFS) markIndexed(attr *filer_pb.FuseAttributes) {
	ctx := context.Background()
	attr.Indexed = wfs.indexesInodes(ctx)
	attr.IndexedFromRoot = attr.Indexed && wfs.indexesFromRoot(ctx)
}

// indexInode has the filer index a file the kernel looked up at path.
func (wfs *WFS) indexInode(ctx context.Context, path util.FullPath, entry *filer.Entry) {
	if !wfs.option.NfsExport || entry.IndexedFromRoot || entry.Indexed && !wfs.isAboveBuckets() {
		return
	}
	if wfs.indexesInodes(ctx) && (!entry.Indexed || wfs.indexesFromRoot(ctx)) {
		wfs.inodeIndexer.add(ctx, entry.ShownInode(), path)
	}
}

// sendInodesToIndex leaves out the mount's signature: the mount hears of the
// flags as every other does, and does not send those files again.
func (wfs *WFS) sendInodesToIndex(items []*filer_pb.IndexInodesRequest_Item) error {
	return wfs.withFilerClient(context.Background(), false, 0, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		_, err := client.IndexInodes(ctx, &filer_pb.IndexInodesRequest{Items: items, FromRoot: wfs.indexesFromRoot(ctx)})
		return err
	})
}

// findOtherName gives an inode of an exported mount, which the kernel still has,
// a path again after the last one known here went: the handle that an NFS client
// has of a hard-linked file is good while the file has any name.
func (wfs *WFS) findOtherName(ctx context.Context, inode uint64) (util.FullPath, fuse.Status) {
	if !wfs.option.NfsExport || !wfs.inodeToPath.HasInode(inode) {
		return "", fuse.ENOENT
	}
	path, code := wfs.exportedPath(ctx, inode)
	if code != fuse.OK {
		return "", handleStatus(code)
	}
	// a path that an earlier mount recorded can be gone by now
	entry, _, code := wfs.maybeLoadEntry(ctx, path)
	if code != fuse.OK {
		return "", handleStatus(code)
	}
	dir, _ := path.DirAndName()
	if !sameFile(inode, path, filer.FromPbEntry(dir, entry)) {
		return "", fuse.Status(syscall.ESTALE)
	}
	if !wfs.inodeToPath.AddAlias(inode, path) {
		if holder, _ := wfs.inodeToPath.GetInode(path); holder != inode {
			return "", fuse.Status(syscall.ESTALE)
		}
	}
	return path, fuse.OK
}

// errInodeNotIndexed is one filer's answer only: another one, with a store of
// its own, may have the file already, so the walk goes on to it.
var errInodeNotIndexed = errors.New("no indexed file has the inode")

// exportedPath returns the path of a file that this mount does not remember, by
// the filer's index, or by the record a mount left there while it had it open.
func (wfs *WFS) exportedPath(ctx context.Context, inode uint64) (util.FullPath, fuse.Status) {
	if wfs.option.NfsExport && wfs.option.FilerTokenSource == nil {
		var path util.FullPath
		err := wfs.withFilerClient(ctx, false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
			resp, err := client.LookupInode(ctx, &filer_pb.LookupInodeRequest{Inode: inode, Under: wfs.option.FilerMountRootPath})
			if err == nil {
				path = util.NewFullPath(resp.Directory, resp.Entry.Name)
			}
			if status.Code(err) == codes.NotFound {
				return errInodeNotIndexed
			}
			return err
		})
		if err == nil {
			return path, fuse.OK
		}
		if !errors.Is(err, errInodeNotIndexed) && status.Code(err) != codes.Unimplemented {
			glog.Warningf("look up nfs export handle %d: %v", inode, err)
			return "", fuse.EIO
		}
	}
	if wfs.exportedHandles == nil {
		return "", fuse.Status(syscall.ESTALE)
	}
	return wfs.exportedHandles.GetPath(ctx, inode, util.FullPath(wfs.option.FilerMountRootPath))
}
