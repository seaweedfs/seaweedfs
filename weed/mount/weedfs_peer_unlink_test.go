//go:build !freebsd

package mount

import (
	"context"
	"os"
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// peerUnlink removes name on the filer the way another mount does and
// delivers the delete event this mount's subscription receives.
func peerUnlink(t *testing.T, wfs *WFS, fake *hardLinkFiler, name string) {
	t.Helper()
	deliverPeerDelete(t, wfs, peerDelete(t, fake, name))
}

// peerDelete removes name on the filer the way another mount does and returns
// the delete event, which this mount's subscription has not received yet.
func peerDelete(t *testing.T, fake *hardLinkFiler, name string) *filer_pb.SubscribeMetadataResponse {
	t.Helper()
	old := fake.stored(name)
	if _, err := fake.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: "/", Name: name}); err != nil {
		t.Fatalf("peer delete %s: %v", name, err)
	}
	fake.mu.Lock()
	fake.stamp++
	ts := fake.stamp
	fake.mu.Unlock()
	return &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: ts, EventNotification: &filer_pb.EventNotification{OldEntry: old}}
}

func deliverPeerDelete(t *testing.T, wfs *WFS, event *filer_pb.SubscribeMetadataResponse) {
	t.Helper()
	if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), event, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
		t.Fatalf("apply peer event: %v", err)
	}
	wfs.metaCache.WaitForEntryInvalidations()
}

// Another mount removes the name the open handle publishes through, and the
// handle is flushed before the delete's event arrives. The file still has its
// other name: the write reaches it instead of failing over the name that is
// gone, and the removed name stays removed. The event, when it comes, finds
// the handle on the surviving name already.
func TestFlushBeforePeerUnlinkEventReachesSurvivor(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	event := peerDelete(t, fake, "tmp")
	if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
		t.Fatalf("flush after the peer unlinked the other name of a file that still exists: %v", code)
	}
	wantStored(t, fake, "final", 2, 1)
	if fake.stored("tmp") != nil {
		t.Fatal("the flush recreated tmp")
	}
	if got := fh.FullPath(); got != "/final" {
		t.Fatalf("the handle publishes through %s, want /final", got)
	}
	if _, found := wfs.inodeToPath.GetInode("/tmp"); found {
		t.Fatal("the removed name still resolves to the inode")
	}

	deliverPeerDelete(t, wfs, event)
	if fh.isDeleted {
		t.Fatal("the late event of the peer's unlink marked the handle deleted")
	}
	if code := appendAndFlush(t, wfs, fh, 3); code != fuse.OK {
		t.Fatalf("flush after the late event: %v", code)
	}
	wantStored(t, fake, "final", 3, 1)
	if fake.stored("tmp") != nil {
		t.Fatal("the flush after the late event recreated tmp")
	}
}

// The kernel opens the closed file by its nodeid after another mount removed
// the inode's first name and before the delete's event arrives. The open
// reaches the file through its other name, and so does the write.
func TestOpenBeforePeerUnlinkEventReachesSurvivor(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	wfs.openMtimeCache = map[uint64][2]int64{}
	linkInRoot(t, wfs, inode, "final")
	wfs.ReleaseHandle(fh.fh)
	peerDelete(t, fake, "tmp")
	in := &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: inode, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}, Flags: uint32(os.O_WRONLY)}
	out := &fuse.OpenOut{}
	if code := wfs.Open(make(chan struct{}), in, out); code != fuse.OK {
		t.Fatalf("open after the peer unlinked the other name: %v", code)
	}
	reopened := wfs.GetHandle(FileHandleId(out.Fh))
	t.Cleanup(func() { wfs.ReleaseHandle(reopened.fh) })
	if got := reopened.FullPath(); got != "/final" {
		t.Fatalf("reopened at %s, want /final", got)
	}
	if code := appendAndFlush(t, wfs, reopened, 2); code != fuse.OK {
		t.Fatalf("flush: %v", code)
	}
	wantStored(t, fake, "final", 2, 1)
	if fake.stored("tmp") != nil {
		t.Fatal("the flush recreated tmp")
	}
}

// Another mount removed the inode's first name and put another file at its
// other name. The open does not take that file for this inode: ESTALE has
// the kernel look the name up again.
func TestOpenBeforePeerUnlinkEventSkipsAReplacedName(t *testing.T) {
	for _, replacement := range []struct {
		inode      uint64
		hardLinkId []byte
		links      int32
	}{{43, nil, 0}, {0, nil, 0}, {0, filer.NewHardLinkId(), 1}} {
		wfs, fake, fh, inode := openLinkTestFile(t)
		wfs.openMtimeCache = map[uint64][2]int64{}
		linkInRoot(t, wfs, inode, "final")
		wfs.ReleaseHandle(fh.fh)
		peerDelete(t, fake, "tmp")
		fake.mu.Lock()
		fake.store(&filer_pb.Entry{
			Name:            "final",
			Chunks:          []*filer_pb.FileChunk{linkHandleChunk(5, 0)},
			Attributes:      &filer_pb.FuseAttributes{Inode: replacement.inode, FileMode: 0o600, Uid: 2000, Gid: 20, FileSize: 100, Crtime: 2, Mtime: 2, Ctime: 2},
			HardLinkId:      replacement.hardLinkId,
			HardLinkCounter: replacement.links,
		})
		fake.mu.Unlock()
		in := &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: inode, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}, Flags: uint32(os.O_WRONLY)}
		if code := wfs.Open(make(chan struct{}), in, &fuse.OpenOut{}); code != fuse.Status(syscall.ESTALE) {
			t.Fatalf("open through a name that holds another file (inode %d, link id %x): %v, want ESTALE", replacement.inode, replacement.hardLinkId, code)
		}
	}
}

// With no other name of the file known here, the flush through the removed
// name fails: it is neither acknowledged nor does it bring the name back.
func TestFlushBeforePeerUnlinkEventWithUnknownSurvivorFails(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	wfs.inodeToPath.RemovePath("/final", nil)
	peerDelete(t, fake, "tmp")
	if code := appendAndFlush(t, wfs, fh, 2); code == fuse.OK {
		t.Fatal("a flush that stored nothing was acknowledged")
	}
	wantStored(t, fake, "final", 1, 1)
	if fake.stored("tmp") != nil {
		t.Fatal("the flush recreated tmp")
	}
}

// Another mount removes the other name, and the handle's flush is merged onto
// the entry the unlink left before the event arrives. The handle then holds
// the link count the unlink stored: its next flush must not store the count
// from before the unlink.
func TestFlushMergedOverPeerUnlinkKeepsStoredLinkCount(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	peerDelete(t, fake, "final")
	if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
		t.Fatalf("flush after the peer unlink: %v", code)
	}
	wantStored(t, fake, "tmp", 2, 1)
	if code := appendAndFlush(t, wfs, fh, 3); code != fuse.OK {
		t.Fatalf("second flush: %v", code)
	}
	wantStored(t, fake, "tmp", 3, 1)
}

// Another mount links the same file to the name this mount links it to. The
// filer refuses the create on its only send, so the name was there before:
// link(2) fails with EEXIST although the name holds the same file.
func TestLinkToANameAPeerLinkedTheFileToFails(t *testing.T) {
	wfs, fake, _, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	fake.mu.Lock()
	peer := fake.resolve("tmp")
	peer.Name = "third"
	peer.HardLinkCounter++
	fake.store(peer)
	fake.mu.Unlock()

	in := &fuse.LinkIn{InHeader: fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}, Oldnodeid: inode}
	if code := wfs.Link(make(chan struct{}), in, "third", &fuse.EntryOut{}); code != fuse.Status(syscall.EEXIST) {
		t.Fatalf("link to a name another mount linked the file to: %v, want EEXIST", code)
	}
	if _, found := wfs.inodeToPath.GetInode("/third"); found {
		t.Fatal("the refused link added the name to the inode")
	}
}

// The link is refused over a name another mount linked the file to, and a
// write to the file lands between the link's count update and its rollback.
// The rollback puts back the count only: the write stays.
func TestRefusedLinkRollbackKeepsAPeerWrite(t *testing.T) {
	wfs, fake, _, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	fake.mu.Lock()
	peer := fake.resolve("tmp")
	peer.Name = "third"
	peer.HardLinkCounter++
	fake.store(peer)
	fake.beforeCreate = func() {
		blob := fake.blobs[string(peer.HardLinkId)]
		blob.Chunks = append(blob.Chunks, linkHandleChunk(7, 100))
		blob.Attributes.FileSize = 200
	}
	fake.mu.Unlock()

	in := &fuse.LinkIn{InHeader: fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}, Oldnodeid: inode}
	if code := wfs.Link(make(chan struct{}), in, "third", &fuse.EntryOut{}); code != fuse.Status(syscall.EEXIST) {
		t.Fatalf("link to a name another mount linked the file to: %v, want EEXIST", code)
	}
	wantStored(t, fake, "tmp", 2, 3)
}

// Another mount removes one of the two names of a file open here. The handle
// keeps publishing through the other name, over the link count and ctime the
// filer stored there, and the removed name stays removed.
func TestPeerUnlinkedAliasKeepsOpenHandlePublishing(t *testing.T) {
	for _, removed := range []string{"tmp", "final"} {
		for _, dirty := range []bool{false, true} {
			t.Run(removed+map[bool]string{false: "/clean", true: "/dirty"}[dirty], func(t *testing.T) {
				wfs, fake, fh, inode := openLinkTestFile(t)
				linkInRoot(t, wfs, inode, "final")
				chunks := 2
				if dirty {
					fh.UpdateEntry(func(e *filer_pb.Entry) {
						e.Chunks = append(e.Chunks, linkHandleChunk(9, 100))
						e.Attributes.FileSize = 200
					})
					fh.dirtyMetadata = true
					chunks = 3
				}
				survivor := map[string]string{"tmp": "final", "final": "tmp"}[removed]
				peerUnlink(t, wfs, fake, removed)
				if fh.isDeleted {
					t.Fatal("a peer unlinking one of two names marked the open handle deleted")
				}
				unlinked := fake.stored(survivor).Attributes
				if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
					t.Fatalf("flush after the peer unlink: %v", code)
				}
				wantStored(t, fake, survivor, chunks, 1)
				if got := fake.stored(survivor).Attributes; got.Ctime != unlinked.Ctime || got.CtimeNs != unlinked.CtimeNs {
					t.Fatalf("the flush moved the ctime from the unlink's %d.%09d back to %d.%09d", unlinked.Ctime, unlinked.CtimeNs, got.Ctime, got.CtimeNs)
				}
				if fake.stored(removed) != nil {
					t.Fatalf("the flush recreated %s", removed)
				}
			})
		}
	}
}

// The surviving name was found by a lookup, not linked by this mount.
func TestPeerUnlinkedAliasKeepsLookedUpSurvivor(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	wfs.inodeToPath.RemovePath("/final", nil)
	wfs.inodeToPath.Lookup("/final", 1, false, true, inode, true)
	peerUnlink(t, wfs, fake, "tmp")
	if fh.isDeleted {
		t.Fatal("a peer unlinking the open name of a file with a looked-up second name marked the handle deleted")
	}
	if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
		t.Fatalf("flush after the peer unlink: %v", code)
	}
	wantStored(t, fake, "final", 2, 1)
	if fake.stored("tmp") != nil {
		t.Fatal("the flush recreated tmp")
	}
}

// With no other name known here, the handle stops rather than recreating the
// removed one.
func TestPeerUnlinkedAliasWithUnknownSurvivorStops(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	wfs.inodeToPath.RemovePath("/final", nil)
	peerUnlink(t, wfs, fake, "tmp")
	if !fh.isDeleted {
		t.Fatal("a handle with no known surviving name was left publishing")
	}
	if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
		t.Fatalf("flush: %v", code)
	}
	if fake.stored("tmp") != nil {
		t.Fatal("the flush recreated tmp")
	}
}

// The kernel keeps the nodeid of a closed hard link after a peer unlinks the
// name it was opened by, and the next open must reach the surviving name.
func TestPeerUnlinkedAliasReopensClosedInode(t *testing.T) {
	for _, removed := range []string{"tmp", "final"} {
		t.Run(removed, func(t *testing.T) {
			wfs, fake, fh, inode := openLinkTestFile(t)
			wfs.openMtimeCache = map[uint64][2]int64{}
			linkInRoot(t, wfs, inode, "final")
			wfs.ReleaseHandle(fh.fh)
			if _, found := wfs.fhMap.FindFileHandle(inode); found {
				t.Fatal("handle still open")
			}
			peerUnlink(t, wfs, fake, removed)
			survivor := map[string]string{"tmp": "/final", "final": "/tmp"}[removed]
			in := &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: inode, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}, Flags: uint32(os.O_RDONLY)}
			out := &fuse.OpenOut{}
			if code := wfs.Open(make(chan struct{}), in, out); code != fuse.OK {
				t.Fatalf("open after the peer unlinked %s: %v", removed, code)
			}
			reopened := wfs.GetHandle(FileHandleId(out.Fh))
			t.Cleanup(func() { wfs.ReleaseHandle(reopened.fh) })
			if got := reopened.FullPath(); string(got) != survivor {
				t.Fatalf("reopened at %s, want %s", got, survivor)
			}
		})
	}
}

// This mount renames another name of the closed file onto the one a peer
// unlinked before the peer's delete arrives, so that name is live again.
func TestDelayedPeerUnlinkKeepsRenamedOntoName(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.inodeToPath.MarkChildrenCached("/")
	ctx := context.Background()
	link := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, HardLinkId: []byte("link"), HardLinkCounter: 3, Attributes: &filer_pb.FuseAttributes{Inode: 42, FileMode: 0o600}}
	}
	for _, name := range []string{"tmp", "final", "third"} {
		if err := wfs.metaCache.InsertEntry(ctx, filer.FromPbEntry("/", link(name)), 1); err != nil {
			t.Fatalf("insert %s: %v", name, err)
		}
	}
	inode := wfs.inodeToPath.Lookup("/tmp", 1, false, true, 42, true)
	wfs.inodeToPath.AddPath(inode, "/final")
	wfs.inodeToPath.AddPath(inode, "/third")

	rename := &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: 20, EventNotification: &filer_pb.EventNotification{OldEntry: link("final"), NewEntry: link("tmp"), NewParentPath: "/"}}
	if err := wfs.applyLocalMetadataEvent(ctx, rename); err != nil {
		t.Fatalf("apply local rename: %v", err)
	}
	wfs.inodeToPath.MovePath("/final", "/tmp", 0)
	del := &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: 10, EventNotification: &filer_pb.EventNotification{OldEntry: link("tmp")}}
	if err := wfs.metaCache.ApplyMetadataResponse(ctx, del, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
		t.Fatalf("apply peer delete: %v", err)
	}
	wfs.metaCache.WaitForEntryInvalidations()

	if got, found := wfs.inodeToPath.GetInode("/tmp"); !found || got != inode {
		t.Fatalf("/tmp maps to %d (%v), want %d", got, found, inode)
	}
}

// A peer removes one name, then this mount unlinks the last one.
func TestPeerThenLocalUnlinkKeepsHandleDeleted(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	peerUnlink(t, wfs, fake, "final")
	unlinkInRoot(t, wfs, "tmp")
	if !fh.isDeleted {
		t.Fatal("the handle of a file with no names left is not marked deleted")
	}
	if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
		t.Fatalf("flush after the last unlink: %v", code)
	}
	for _, name := range []string{"tmp", "final"} {
		if fake.stored(name) != nil {
			t.Fatalf("the flush recreated %s", name)
		}
	}
}

func TestPeerUnlinkLastNameKeepsHandleDeleted(t *testing.T) {
	wfs, fake, fh, _ := openLinkTestFile(t)
	peerUnlink(t, wfs, fake, "tmp")
	if !fh.isDeleted {
		t.Fatal("a peer unlinking the only name did not mark the handle deleted")
	}
}

// The periodic metadata flush publishes through the survivor as well.
func TestPeerUnlinkedAliasKeepsPeriodicFlushPublishing(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	peerUnlink(t, wfs, fake, "tmp")
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Chunks = append(e.Chunks, linkHandleChunk(2, 100))
		e.Attributes.FileSize = 200
	})
	fh.dirtyMetadata = true
	if err := wfs.flushFileMetadata(fh); err != nil {
		t.Fatalf("periodic flush after the peer unlink: %v", err)
	}
	wantStored(t, fake, "final", 2, 1)
	if fake.stored("tmp") != nil {
		t.Fatal("the periodic flush recreated tmp")
	}
}
