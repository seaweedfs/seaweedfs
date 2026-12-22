//go:build !freebsd

package mount

import (
	"context"
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// These tests cover a name another mount removed while this mount has the
// file open. The name must stop resolving to the open file's inode: its
// handle is marked deleted, so anything that reaches it through the name
// afterwards has its flushes skipped.

func rootCaller() fuse.InHeader {
	return fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}
}

// openPeerUnlinkTestFile is openLinkTestFile in a root that allows creates.
func openPeerUnlinkTestFile(t *testing.T) (*WFS, *hardLinkFiler, *FileHandle, uint64) {
	t.Helper()
	wfs, fake, fh, inode := openLinkTestFile(t)
	wfs.option.MountMode = 0o777
	return wfs, fake, fh, inode
}

// createInRoot creates name the way open(O_WRONLY|O_CREAT|O_TRUNC) does once
// the kernel's lookup of the name found nothing.
func createInRoot(t *testing.T, wfs *WFS, name string) (*FileHandle, *fuse.CreateOut) {
	t.Helper()
	lookup := rootCaller()
	if code := wfs.Lookup(make(chan struct{}), &lookup, name, &fuse.EntryOut{}); code != fuse.ENOENT {
		t.Fatalf("lookup %s before the create: %v, want ENOENT", name, code)
	}
	out := &fuse.CreateOut{}
	in := &fuse.CreateIn{InHeader: rootCaller(), Flags: syscall.O_WRONLY | syscall.O_CREAT | syscall.O_TRUNC, Mode: 0o600}
	if code := wfs.Create(make(chan struct{}), in, name, out); code != fuse.OK {
		t.Fatalf("create %s: %v", name, code)
	}
	t.Cleanup(func() { wfs.ReleaseHandle(FileHandleId(out.Fh)) })
	return wfs.GetHandle(FileHandleId(out.Fh)), out
}

// peerCreate stores entry on the filer the way another mount's create does
// and delivers the create event this mount's subscription receives.
func peerCreate(t *testing.T, wfs *WFS, fake *hardLinkFiler, entry *filer_pb.Entry) {
	t.Helper()
	fake.mu.Lock()
	stored := fake.store(entry)
	fake.mu.Unlock()
	create := &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: stored.CommitTsNs, EventNotification: &filer_pb.EventNotification{NewEntry: stored, NewParentPath: "/"}}
	if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), create, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
		t.Fatalf("apply peer create: %v", err)
	}
	wfs.metaCache.WaitForEntryInvalidations()
}

// wantOwnEntry fails unless the handle still holds the file it was opened on.
func wantOwnEntry(t *testing.T, fh *FileHandle) {
	t.Helper()
	entry := fh.GetEntry().GetEntry()
	if keys := chunkFileKeys(entry); len(keys) != 1 || keys[0] != 1 || entry.GetAttributes().GetFileSize() != 100 {
		t.Fatalf("the handle of the removed file holds chunks %v and size %d, want its own chunk 1 and size 100", keys, entry.GetAttributes().GetFileSize())
	}
}

// The inode gives the removed name up and its handle keeps working without
// one, as after an unlink on this mount.
func TestPeerUnlinkTakesNameOffOpenInode(t *testing.T) {
	wfs, fake, fh, inode := openPeerUnlinkTestFile(t)
	peerUnlink(t, wfs, fake, "tmp")

	if got, found := wfs.inodeToPath.GetInode("/tmp"); found {
		t.Fatalf("/tmp still maps to inode %d after the peer removed it", got)
	}
	if _, status := wfs.inodeToPath.GetPath(inode); status == fuse.OK {
		t.Fatal("the inode still has a path after the peer removed its only name")
	}
	if !fh.isDeleted {
		t.Fatal("handle not marked deleted; a flush would recreate the removed name")
	}

	// The descriptor: fstat, read and write resolve by node id and handle id.
	if wfs.GetHandle(fh.fh) != fh {
		t.Fatal("the open handle no longer resolves by its id")
	}
	path, got, entry, status := wfs.maybeReadEntry(context.Background(), inode)
	if status != fuse.OK || got != fh || path != "" || entry == nil {
		t.Fatalf("resolving the open inode: path %q handle %p entry %v status %v, want its handle's entry and no path", path, got, entry, status)
	}
	wantOwnEntry(t, fh)
	attr := &fuse.AttrOut{}
	if code := wfs.GetAttr(make(chan struct{}), &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: inode}}, attr); code != fuse.OK || attr.Size != 100 {
		t.Fatalf("fstat of the open file: %v, size %d, want OK and 100", code, attr.Size)
	}
	if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
		t.Fatalf("flush of the removed file: %v", code)
	}
	if fake.stored("tmp") != nil {
		t.Fatal("the flush recreated tmp")
	}

	// An open by the node id the kernel still holds has the name looked up again.
	open := &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: inode, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}, Flags: syscall.O_WRONLY}
	if code, want := wfs.Open(make(chan struct{}), open, &fuse.OpenOut{}), wfs.pathlessInodeStatus(inode, fuse.ENOENT); code != want {
		t.Fatalf("open by the removed file's node id: %v, want %v", code, want)
	}
}

// Either way the inode loses the removed name, to nothing or to a surviving
// hard link, the caller is told, so it drops the kernel's lookup of the name.
func TestPeerUnlinkOfOpenFileReportsNameDetached(t *testing.T) {
	for name, linked := range map[string]bool{"only name": false, "one of two names": true} {
		t.Run(name, func(t *testing.T) {
			wfs, fake, fh, inode := openPeerUnlinkTestFile(t)
			if linked {
				linkInRoot(t, wfs, inode, "final")
			}
			removed := fake.stored("tmp")
			handled, _, detached := wfs.invalidateOpenFileHandle(meta_cache.EntryInvalidation{
				Path: "/tmp", TsNs: 100, Deleted: true, LiveHardLinkId: removed.HardLinkId,
				Inode: 42, Crtime: 1, HardLinkId: removed.HardLinkId,
			})
			if !handled || !detached {
				t.Fatalf("handled %v detached %v, want both", handled, detached)
			}
			if fh.isDeleted == linked {
				t.Fatalf("handle marked deleted: %v, with a surviving name: %v", fh.isDeleted, linked)
			}
		})
	}
}

// A file created at the removed name while the old descriptor is still open
// is a new file: it used to get the old inode and its deleted handle, so
// every flush of it was skipped and the file never reached the filer.
func TestCreateAfterPeerUnlinkOfOpenFileIsPublished(t *testing.T) {
	wfs, fake, old, oldInode := openPeerUnlinkTestFile(t)
	peerUnlink(t, wfs, fake, "tmp")

	created, out := createInRoot(t, wfs, "tmp")
	if out.NodeId == oldInode {
		t.Errorf("the new file got node id %d, the removed file's", out.NodeId)
	}
	if out.NodeId != out.Attr.Ino {
		t.Errorf("the create answered node id %d with inode number %d", out.NodeId, out.Attr.Ino)
	}
	if created == old || created.isDeleted {
		t.Errorf("the new file shares the removed file's handle (%v) or is marked deleted (%v)", created == old, created.isDeleted)
	}
	if code := appendAndFlush(t, wfs, created, 7); code != fuse.OK {
		t.Fatalf("flush of the new file: %v", code)
	}
	stored := fake.stored("tmp")
	if keys := chunkFileKeys(stored); stored == nil || len(keys) != 1 || keys[0] != 7 {
		t.Fatalf("the filer holds %v at tmp, want the new file with chunk 7", stored)
	}
	wantOwnEntry(t, old)
}

// The peer removes the name and creates a new file at it. A lookup here used
// to land on the old inode, and a write through a new open of the name on its
// deleted handle. The peer's entry stands for a file made within the same
// second (same number), one without a recorded number, and a later one.
func TestOpenAfterPeerRecreateOfOpenFileIsPublished(t *testing.T) {
	for name, storedInode := range map[string]uint64{"same inode number": 42, "no inode number": 0, "another inode number": 43} {
		t.Run(name, func(t *testing.T) {
			wfs, fake, old, oldInode := openPeerUnlinkTestFile(t)
			peerUnlink(t, wfs, fake, "tmp")
			peerCreate(t, wfs, fake, &filer_pb.Entry{
				Name:       "tmp",
				Chunks:     []*filer_pb.FileChunk{linkHandleChunk(5, 0)},
				Attributes: &filer_pb.FuseAttributes{Inode: storedInode, FileMode: 0o600, Uid: 2000, Gid: 20, FileSize: 100, Crtime: 2, Mtime: 2, Ctime: 2},
			})

			lookup, found := rootCaller(), &fuse.EntryOut{}
			if code := wfs.Lookup(make(chan struct{}), &lookup, "tmp", found); code != fuse.OK {
				t.Fatalf("lookup of the peer's new file: %v", code)
			}
			if found.NodeId == oldInode {
				t.Errorf("the peer's new file resolves to node id %d, the removed file's", found.NodeId)
			}
			in := &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: found.NodeId, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}, Flags: syscall.O_WRONLY | syscall.O_APPEND}
			out := &fuse.OpenOut{}
			if code := wfs.Open(make(chan struct{}), in, out); code != fuse.OK {
				t.Fatalf("open of the peer's new file: %v", code)
			}
			t.Cleanup(func() { wfs.ReleaseHandle(FileHandleId(out.Fh)) })
			reopened := wfs.GetHandle(FileHandleId(out.Fh))
			if reopened == old || reopened.isDeleted {
				t.Errorf("the open shares the removed file's handle (%v) or is marked deleted (%v)", reopened == old, reopened.isDeleted)
			}
			attr := &fuse.AttrOut{}
			if code := wfs.GetAttr(make(chan struct{}), &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: found.NodeId}}, attr); code != fuse.OK || attr.Ino != found.NodeId || found.Attr.Ino != found.NodeId {
				t.Errorf("node id %d: lookup inode number %d, getattr %v inode number %d", found.NodeId, found.Attr.Ino, code, attr.Ino)
			}
			if code := appendAndFlush(t, wfs, reopened, 6); code != fuse.OK {
				t.Fatalf("flush of the append: %v", code)
			}
			wantStored(t, fake, "tmp", 2, 0)
			if reopened != old {
				wantOwnEntry(t, old)
			}
		})
	}
}

// The removed name was one of two hard links and this mount knows no other.
// The new file at the name must not share the inode of the file that lives on
// under the other name.
func TestCreateAfterPeerUnlinkOfOpenHardLinkAlias(t *testing.T) {
	wfs, fake, old, oldInode := openPeerUnlinkTestFile(t)
	linkInRoot(t, wfs, oldInode, "final")
	wfs.inodeToPath.RemovePath("/final", nil)
	peerUnlink(t, wfs, fake, "tmp")

	if got, found := wfs.inodeToPath.GetInode("/tmp"); found {
		t.Fatalf("/tmp still maps to inode %d after the peer removed it", got)
	}
	created, out := createInRoot(t, wfs, "tmp")
	if out.NodeId == oldInode || created == old {
		t.Errorf("the new file got the hard-linked file's node id (%v) or handle (%v)", out.NodeId == oldInode, created == old)
	}
	if code := appendAndFlush(t, wfs, created, 7); code != fuse.OK {
		t.Fatalf("flush of the new file: %v", code)
	}
	stored := fake.stored("tmp")
	if keys := chunkFileKeys(stored); stored == nil || len(keys) != 1 || keys[0] != 7 || len(stored.HardLinkId) != 0 {
		t.Fatalf("the filer holds %v at tmp, want the new file with chunk 7 and no link", stored)
	}
	wantStored(t, fake, "final", 1, 1)

	// The surviving name is the old file, under its own node id and content.
	lookup, survivor := rootCaller(), &fuse.EntryOut{}
	if code := wfs.Lookup(make(chan struct{}), &lookup, "final", survivor); code != fuse.OK {
		t.Fatalf("lookup of the surviving name: %v", code)
	}
	if survivor.NodeId != oldInode || survivor.NodeId == out.NodeId || survivor.Attr.Size != 100 {
		t.Fatalf("final resolves to node id %d with size %d, want the old file's %d with size 100 (the new tmp is %d)", survivor.NodeId, survivor.Attr.Size, oldInode, out.NodeId)
	}
	if got, found := wfs.inodeToPath.GetInode("/tmp"); !found || got != out.NodeId {
		t.Fatalf("/tmp maps to %d (%v), want the new file's %d", got, found, out.NodeId)
	}
}

// A name left on an inode whose handle is marked deleted is not reused by a
// create: the new file would inherit the mark and never be published.
func TestCreateDoesNotReuseHandleMarkedDeleted(t *testing.T) {
	setup := func(t *testing.T) (*WFS, *hardLinkFiler, *FileHandle, uint64) {
		wfs, fake, old, oldInode := openPeerUnlinkTestFile(t)
		if _, err := fake.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: "/", Name: "tmp"}); err != nil {
			t.Fatalf("delete tmp: %v", err)
		}
		wfs.markHandleDeleted(oldInode)
		return wfs, fake, old, oldInode
	}
	t.Run("create", func(t *testing.T) {
		wfs, fake, old, oldInode := setup(t)
		created, out := createInRoot(t, wfs, "tmp")
		if out.NodeId == oldInode || created == old || created.isDeleted {
			t.Fatalf("the new file got node id %d (old %d), shares the old handle (%v) or is marked deleted (%v)", out.NodeId, oldInode, created == old, created.isDeleted)
		}
		if code := appendAndFlush(t, wfs, created, 7); code != fuse.OK {
			t.Fatalf("flush of the new file: %v", code)
		}
		wantStored(t, fake, "tmp", 1, 0)
	})
	t.Run("mknod", func(t *testing.T) {
		wfs, fake, _, oldInode := setup(t)
		out := &fuse.EntryOut{}
		in := &fuse.MknodIn{InHeader: rootCaller(), Mode: syscall.S_IFREG | 0o600}
		if code := wfs.Mknod(make(chan struct{}), in, "tmp", out); code != fuse.OK {
			t.Fatalf("mknod tmp: %v", code)
		}
		if out.NodeId == oldInode {
			t.Fatalf("the new file got node id %d, the removed file's", out.NodeId)
		}
		wantStored(t, fake, "tmp", 0, 0)
	})
}
