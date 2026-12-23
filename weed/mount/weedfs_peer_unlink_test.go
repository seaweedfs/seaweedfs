//go:build !freebsd

package mount

import (
	"context"
	"io"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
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

// The flush moved the handle off the removed name before the delete's event
// came, so the event finds no inode there to detach. The kernel's lookup of
// the name is dropped all the same: it no longer opens the file by that name.
func TestPeerUnlinkEventAfterFlushDropsKernelLookup(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	event := peerDelete(t, fake, "tmp")
	if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
		t.Fatalf("flush: %v", code)
	}
	var mu sync.Mutex
	var dropped []string
	oldEntry, oldInode := kernelEntryNotify, kernelInodeNotify
	kernelEntryNotify = func(_ *fuse.Server, _ uint64, name string) fuse.Status {
		mu.Lock()
		defer mu.Unlock()
		dropped = append(dropped, name)
		return fuse.OK
	}
	kernelInodeNotify = func(*fuse.Server, uint64, int64, int64) fuse.Status { return fuse.OK }
	t.Cleanup(func() { kernelEntryNotify, kernelInodeNotify = oldEntry, oldInode })
	wfs.fuseServer = &fuse.Server{}

	deliverPeerDelete(t, wfs, event)
	mu.Lock()
	defer mu.Unlock()
	if len(dropped) != 1 || dropped[0] != "tmp" {
		t.Fatalf("kernel lookups dropped %v, want [tmp]", dropped)
	}
}

// Another mount renames the name the open handle publishes through to a third
// name and puts a new file at the old one. A flush before the rename's event
// moved the handle to the file's other name, and lookups here then found the
// open file at the third name and the new file at the old one, which may be
// open too. The late event leaves both: the open file is not taken for one the
// rename destroyed, and the new file stays at its name.
func TestLateRenameEventKeepsOpenHardLinkAtTarget(t *testing.T) {
	for name, openNew := range map[string]bool{"new file looked up": false, "new file open": true} {
		t.Run(name, func(t *testing.T) {
			wfs, fake, fh, inode := openLinkTestFile(t)
			linkInRoot(t, wfs, inode, "final")
			renamed := fake.stored("tmp")
			removal := peerDelete(t, fake, "tmp")
			if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
				t.Fatalf("flush: %v", code)
			}
			wfs.inodeToPath.AddPath(inode, "/moved")
			replacement := wfs.inodeToPath.Lookup("/tmp", 5, false, false, 0, true)
			if openNew {
				newFile := &filer_pb.Entry{Name: "tmp", Attributes: &filer_pb.FuseAttributes{FileMode: 0o600, Crtime: 5, Mtime: 5}}
				other, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, replacement, newFile, removal.TsNs+1, 0)
				t.Cleanup(func() { other.dirtyPages.Destroy() })
			}

			moved := proto.Clone(renamed).(*filer_pb.Entry)
			moved.Name = "moved"
			deliverPeerDelete(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: removal.TsNs,
				EventNotification: &filer_pb.EventNotification{OldEntry: renamed, NewEntry: moved, NewParentPath: "/"}})
			if fh.isDeleted {
				t.Fatal("the late rename event marked the open file's handle replaced")
			}
			if got, _ := wfs.inodeToPath.GetInode("/moved"); got != inode {
				t.Fatalf("/moved resolves to inode %d, want the open file's %d", got, inode)
			}
			if got, _ := wfs.inodeToPath.GetInode("/tmp"); got != replacement {
				t.Fatalf("/tmp resolves to inode %d, want the new file's %d", got, replacement)
			}
			if code := appendAndFlush(t, wfs, fh, 3); code != fuse.OK {
				t.Fatalf("flush after the late event: %v", code)
			}
			wantStored(t, fake, "final", 3, 1)
		})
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

// linkChunkStore stands in for the volume servers: it keeps the bytes of the
// chunks saved through it and reads an entry's content from them.
type linkChunkStore struct {
	mu     sync.Mutex
	bodies map[string][]byte
}

func (s *linkChunkStore) save(util.FullPath) filer.SaveDataAsChunkFunctionType {
	return func(reader io.Reader, _ string, offset int64, tsNs int64, _ uint64) (*filer_pb.FileChunk, error) {
		body, err := io.ReadAll(reader)
		if err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		chunk := &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 1, FileKey: uint64(len(s.bodies) + 1), Cookie: 1}, Offset: offset, Size: uint64(len(body)), ModifiedTsNs: tsNs}
		s.bodies[contentFileIdKey(chunk)] = body
		return chunk, nil
	}
}

// read returns the bytes a read of entry takes: each chunk over the older ones.
func (s *linkChunkStore) read(entry *filer_pb.Entry) string {
	chunks := append([]*filer_pb.FileChunk{}, entry.GetChunks()...)
	sort.SliceStable(chunks, func(i, j int) bool { return chunks[i].ModifiedTsNs < chunks[j].ModifiedTsNs })
	content := make([]byte, filer.FileSize(entry))
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range chunks {
		copy(content[c.Offset:], s.bodies[contentFileIdKey(c)])
	}
	return string(content)
}

// linkedFileRun is the state of one round of the two-mount run: a file of
// "DATA" x 1024 another process wrote as x and linked to y, both names looked
// up here, and the file opened for writing by its inode, as an open of y is.
type linkedFileRun struct {
	wfs     *WFS
	fake    *hardLinkFiler
	volumes *linkChunkStore
	fh      *FileHandle
	handle  uint64
	inode   uint64
	old     string
}

func openLinkedFileForWrite(t *testing.T) *linkedFileRun {
	t.Helper()
	wfs := newInvalidateTestWFS(t)
	wfs.option.FilerMountRootPath = "/"
	wfs.option.ConcurrentWriters = 1
	wfs.concurrentWriters = util.NewLimitedConcurrentExecutor(1)
	wfs.openMtimeCache = map[uint64][2]int64{}
	fake := &hardLinkFiler{records: map[string]*filer_pb.Entry{}, blobs: map[string]*filer_pb.Entry{}}
	startFakeFiler(t, wfs, fake)
	run := &linkedFileRun{wfs: wfs, fake: fake, volumes: &linkChunkStore{bodies: map[string][]byte{}}, old: strings.Repeat("DATA", 1024)}
	chunk, err := run.volumes.save("/x")(strings.NewReader(run.old), "x", 0, 1, uint64(len(run.old)))
	if err != nil {
		t.Fatalf("store the file's chunk: %v", err)
	}
	fake.mu.Lock()
	for _, name := range []string{"x", "y"} {
		fake.store(&filer_pb.Entry{
			Name:       name,
			Chunks:     []*filer_pb.FileChunk{chunk},
			HardLinkId: []byte("link"), HardLinkCounter: 2,
			Attributes: &filer_pb.FuseAttributes{Inode: 42, FileMode: 0o600, Uid: 2000, Gid: 20, FileSize: uint64(len(run.old)), Crtime: 1, Mtime: 1, Ctime: 1},
		})
	}
	fake.mu.Unlock()
	run.inode = wfs.inodeToPath.Lookup("/x", 1, false, true, 42, true)
	wfs.inodeToPath.Lookup("/y", 1, false, true, 42, true)

	in := &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: run.inode, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}, Flags: uint32(os.O_WRONLY)}
	out := &fuse.OpenOut{}
	if code := wfs.Open(make(chan struct{}), in, out); code != fuse.OK {
		t.Fatalf("open: %v", code)
	}
	run.handle, run.fh = out.Fh, wfs.GetHandle(FileHandleId(out.Fh))
	t.Cleanup(func() { wfs.ReleaseHandle(FileHandleId(out.Fh)) })
	run.fh.dirtyPages.randomWriter.(*ChunkedDirtyPages).saveDataAsChunk = run.volumes.save
	return run
}

func (r *linkedFileRun) pwrite(t *testing.T, data string, offset uint64) {
	t.Helper()
	in := &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: r.inode, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}, Fh: r.handle, Offset: offset, Size: uint32(len(data))}
	if n, code := r.wfs.Write(nil, in, []byte(data)); code != fuse.OK || n != uint32(len(data)) {
		t.Fatalf("pwrite %q at %d: %d %v", data, offset, n, code)
	}
}

func (r *linkedFileRun) fsync() fuse.Status {
	return r.wfs.Fsync(make(chan struct{}), &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: r.inode, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}, Fh: r.handle})
}

// wantContent checks what a read of name through the filer returns.
func (r *linkedFileRun) wantContent(t *testing.T, name, want string) {
	t.Helper()
	entry := r.fake.stored(name)
	if entry == nil {
		t.Fatalf("%s is gone", name)
	}
	if got := r.volumes.read(entry); got != want {
		t.Fatalf("%s holds %.12q... in %d chunks, want %.12q...", name, got, len(entry.Chunks), want)
	}
}

// The two-mount run: another mount unlinks x while this one has the file open
// through y, writes four bytes at offset 0 and fsyncs. The flush is refused at
// x, which the filer no longer has, and the delete's event arrives while that
// flush still holds the handle's lock: the event resolved the inode from x and
// waits for the lock. The flush moves the handle to y. The event then finds
// the handle off the name it is about, and must leave it alone: marked deleted,
// the flush's next attempt was skipped as unlinked and fsync returned success
// with nothing stored.
func TestFsyncDuringPeerUnlinkEventStoresTheWrite(t *testing.T) {
	run := openLinkedFileForWrite(t)
	wfs, fake := run.wfs, run.fake
	event := peerDelete(t, fake, "x")
	run.pwrite(t, "WWWW", 0)

	// The first read of x is the refused flush asking what the name holds,
	// under the handle's lock.
	entered, resume := make(chan struct{}), make(chan struct{})
	var enter, release sync.Once
	t.Cleanup(func() { release.Do(func() { close(resume) }) })
	fake.onLookup(func(_ context.Context, name string) {
		if name == "x" {
			enter.Do(func() {
				close(entered)
				<-resume
			})
		}
	})
	synced := make(chan fuse.Status, 1)
	go func() { synced <- run.fsync() }()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the flush never asked the filer what x holds")
	}
	applied := make(chan error, 1)
	go func() {
		applied <- wfs.metaCache.ApplyMetadataResponse(context.Background(), event, meta_cache.SubscriberMetadataResponseApplyOptions)
	}()
	waitAttributeReadFrame(t, "invalidateOpenFileHandle", "AcquireLock")
	release.Do(func() { close(resume) })
	code := <-synced
	if err := <-applied; err != nil {
		t.Fatalf("apply peer event: %v", err)
	}
	wfs.metaCache.WaitForEntryInvalidations()

	want := "WWWW" + run.old[4:]
	if code != fuse.OK {
		// Not acknowledged is allowed, acknowledged and not stored is not;
		// with y known here the write is expected to reach it.
		t.Fatalf("fsync after the peer unlinked x: %v", code)
	}
	run.wantContent(t, "y", want)
	if fake.stored("x") != nil {
		t.Fatal("the flush recreated x")
	}
	if wfs.handleDeleted(run.fh) {
		t.Fatal("the event of the peer's unlink of x marked the handle on y deleted")
	}

	// The descriptor keeps writing through y, and close stores it.
	run.pwrite(t, "ZZZZ", 4)
	flush := &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: run.inode, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}, Fh: run.handle}
	if code := wfs.Flush(make(chan struct{}), flush); code != fuse.OK {
		t.Fatalf("close: %v", code)
	}
	run.wantContent(t, "y", "WWWWZZZZ"+run.old[8:])
}

// The file loses its last name known here between the refusal at the removed
// name and the attempt through the other one. That attempt stores nothing, so
// the refused flush is not acknowledged.
func TestFlushRefusedAtRemovedNameThenUnlinkedIsNotAcknowledged(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	peerDelete(t, fake, "tmp")
	table := wfs.metadataPublicationTable()
	held := table.AcquireLock("test", "/final", util.SharedLock)
	done := make(chan fuse.Status, 1)
	go func() { done <- appendAndFlush(t, wfs, fh, 2) }()
	waitForPublicationWaiter(t, table, "/final")
	unlinkInRoot(t, wfs, "final")
	table.ReleaseLock("/final", held)
	if code := <-done; code == fuse.OK {
		t.Fatal("a flush refused at the removed name and skipped at the unlinked one was acknowledged")
	}
	for _, name := range []string{"tmp", "final"} {
		if fake.stored(name) != nil {
			t.Fatalf("the flush recreated %s", name)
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

// A peer removed both names, and the event of the last one arrives first. The
// other name this mount still knows holds nothing for the handle to go on
// under.
func TestPeerUnlinkOfLastNameArrivingFirstMarksHandleDeleted(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	peerDelete(t, fake, "final")
	peerUnlink(t, wfs, fake, "tmp")
	if !fh.isDeleted {
		t.Fatalf("the handle of a file with no names left went on under %s", fh.FullPath())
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

// A peer's delete of one name of a closed hard-linked file arrives after the
// cache already shows what holds the name now.
func TestDelayedPeerUnlinkAfterAnotherFileTookTheName(t *testing.T) {
	link := func(name, id string, inode uint64) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, HardLinkId: []byte(id), HardLinkCounter: 2, Attributes: &filer_pb.FuseAttributes{Inode: inode, FileMode: 0o600}}
	}
	plain := &filer_pb.Entry{Name: "tmp", Attributes: &filer_pb.FuseAttributes{Inode: 77, FileMode: 0o600}}
	for _, tc := range []struct {
		name  string
		taker *filer_pb.Entry
		// ownInode: the table has the taker at the name under its own inode
		ownInode bool
		open     bool
		dropped  bool
	}{
		{"plain file", plain, false, false, true},
		{"hard link", link("tmp", "other", 77), false, false, true},
		{"hard link under its own inode", link("tmp", "other", 77), true, false, false},
		{"open hard link under its own inode", link("tmp", "other", 77), true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			wfs.inodeToPath.MarkChildrenCached("/")
			ctx := context.Background()
			for _, entry := range []*filer_pb.Entry{link("tmp", "link", 42), link("final", "link", 42), link("third", "other", 77)} {
				if err := wfs.metaCache.InsertEntry(ctx, filer.FromPbEntry("/", entry), 1); err != nil {
					t.Fatalf("insert %s: %v", entry.Name, err)
				}
			}
			inode := wfs.inodeToPath.Lookup("/final", 1, false, true, 42, true)
			holder := inode
			if tc.ownInode {
				holder = wfs.inodeToPath.Lookup("/third", 1, false, true, 77, true)
			}
			wfs.inodeToPath.AddPath(holder, "/tmp")
			var fh *FileHandle
			if tc.open {
				fh, _, _, _ = wfs.fhMap.AcquireFileHandle(wfs, holder, link("third", "other", 77), 0, 0)
			}
			took := &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: 20, EventNotification: &filer_pb.EventNotification{NewEntry: tc.taker}}
			if err := wfs.applyLocalMetadataEvent(ctx, took); err != nil {
				t.Fatalf("apply the newer entry: %v", err)
			}
			del := &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: 10, EventNotification: &filer_pb.EventNotification{OldEntry: link("tmp", "link", 42)}}
			deliverPeerDelete(t, wfs, del)

			got, found := wfs.inodeToPath.GetInode("/tmp")
			if tc.dropped && found && got == inode {
				t.Fatal("/tmp still maps to the file that lost it")
			}
			if !tc.dropped && (!found || got != holder) {
				t.Fatalf("/tmp maps to %d (%v), want %d", got, found, holder)
			}
			if fh != nil && (fh.isDeleted || fh.linkRefresh != nil) {
				t.Fatalf("the handle on the file that has /tmp was moved: deleted %v, link refresh %x", fh.isDeleted, fh.linkRefresh)
			}
			if path, status := wfs.inodeToPath.GetPath(inode); status != fuse.OK || path != "/final" {
				t.Fatalf("the file answers to %q (%v), want /final", path, status)
			}
		})
	}
}

// The directory is not cached, so only the event says what holds the name: a
// hard link a lookup put there under its own inode keeps it.
func TestDelayedPeerOverwriteInUncachedDirKeepsTakersName(t *testing.T) {
	link := func(name, id string, inode uint64) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, HardLinkId: []byte(id), HardLinkCounter: 2, Attributes: &filer_pb.FuseAttributes{Inode: inode, FileMode: 0o600}}
	}
	plain := &filer_pb.Entry{Name: "tmp", Attributes: &filer_pb.FuseAttributes{Inode: 77, FileMode: 0o600}}
	for _, tc := range []struct {
		name    string
		taker   *filer_pb.Entry
		holder  uint64
		dropped bool
	}{
		{"hard link under its own inode", link("tmp", "other", 77), 77, false},
		{"hard link still on the old inode", link("tmp", "other", 77), 42, true},
		{"plain file on the old inode", plain, 42, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			wfs.inodeToPath.Lookup("/final", 1, false, true, 42, true)
			wfs.inodeToPath.Lookup("/third", 1, false, true, 77, true)
			wfs.inodeToPath.Lookup("/tmp", 1, false, true, tc.holder, true)
			event := &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: 10, EventNotification: &filer_pb.EventNotification{OldEntry: link("tmp", "link", 42), NewEntry: tc.taker}}
			deliverPeerDelete(t, wfs, event)

			got, found := wfs.inodeToPath.GetInode("/tmp")
			if tc.dropped && found && got == tc.holder {
				t.Fatal("/tmp still maps to the file that lost it")
			}
			if !tc.dropped && (!found || got != tc.holder) {
				t.Fatalf("/tmp maps to %d (%v), want %d", got, found, tc.holder)
			}
		})
	}
}

// peerOverwrite stores another file at name in place, as a write through the
// filer's HTTP API does, and returns the update event.
func peerOverwrite(t *testing.T, fake *hardLinkFiler, name string) *filer_pb.SubscribeMetadataResponse {
	t.Helper()
	old := fake.stored(name)
	fake.mu.Lock()
	defer fake.mu.Unlock()
	stored := fake.store(&filer_pb.Entry{
		Name:       name,
		Chunks:     []*filer_pb.FileChunk{linkHandleChunk(50, 0)},
		Attributes: &filer_pb.FuseAttributes{FileMode: 0o600, Uid: 2000, Gid: 20, FileSize: 100, Crtime: 5, Mtime: 5, Ctime: 5},
	})
	fake.stamp++
	return &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: fake.stamp, EventNotification: &filer_pb.EventNotification{OldEntry: old, NewEntry: stored}}
}

// A peer writes another file in place over one name of a hard-linked file:
// one update event, no delete.
func TestPeerOverwrittenAliasLeavesClosedInode(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	wfs.openMtimeCache = map[uint64][2]int64{}
	linkInRoot(t, wfs, inode, "final")
	wfs.ReleaseHandle(fh.fh)
	var dropped atomic.Value
	oldEntry, oldInode := kernelEntryNotify, kernelInodeNotify
	kernelEntryNotify = func(_ *fuse.Server, _ uint64, name string) fuse.Status {
		dropped.Store(name)
		return fuse.OK
	}
	kernelInodeNotify = func(*fuse.Server, uint64, int64, int64) fuse.Status { return fuse.OK }
	t.Cleanup(func() { kernelEntryNotify, kernelInodeNotify = oldEntry, oldInode })
	wfs.fuseServer = &fuse.Server{}
	deliverPeerDelete(t, wfs, peerOverwrite(t, fake, "tmp"))
	if got, found := wfs.inodeToPath.GetInode("/tmp"); found && got == inode {
		t.Fatal("/tmp still maps to the file that lost it")
	}
	// The kernel would go on opening the old inode by that name.
	if dropped.Load() != "tmp" {
		t.Fatalf("kernel lookup dropped: %v, want tmp", dropped.Load())
	}
	if path, status := wfs.inodeToPath.GetPath(inode); status != fuse.OK || path != "/final" {
		t.Fatalf("the file answers to %q (%v), want /final", path, status)
	}
}

// A peer's update of the hard-linked file itself takes no name from it.
func TestPeerUpdatedAliasStaysWithClosedInode(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	wfs.openMtimeCache = map[uint64][2]int64{}
	linkInRoot(t, wfs, inode, "final")
	wfs.ReleaseHandle(fh.fh)
	old := fake.stored("tmp")
	updated := proto.Clone(old).(*filer_pb.Entry)
	updated.Attributes.FileMode = 0o640
	fake.mu.Lock()
	event := &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: fake.stamp + 1, EventNotification: &filer_pb.EventNotification{OldEntry: old, NewEntry: updated}}
	fake.mu.Unlock()
	deliverPeerDelete(t, wfs, event)
	if paths := wfs.inodeToPath.GetAllPaths(inode); len(paths) != 2 {
		t.Fatalf("after a peer's chmod of tmp the file answers to %v, want both names", paths)
	}
}

func TestPeerOverwrittenAliasKeepsOpenHandlePublishing(t *testing.T) {
	for _, dirty := range []bool{false, true} {
		t.Run(map[bool]string{false: "clean", true: "dirty"}[dirty], func(t *testing.T) {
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
			deliverPeerDelete(t, wfs, peerOverwrite(t, fake, "tmp"))
			if fh.isDeleted {
				t.Fatal("a peer writing over one of two names marked the open handle deleted")
			}
			if got := fh.FullPath(); got != "/final" {
				t.Fatalf("the handle is at %s, want /final", got)
			}
			if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
				t.Fatalf("flush after the peer overwrite: %v", code)
			}
			wantStored(t, fake, "final", chunks, 1)
			if taker := fake.stored("tmp"); taker == nil || len(taker.HardLinkId) > 0 || len(taker.Chunks) != 1 || taker.Chunks[0].Fid.FileKey != 50 {
				t.Fatalf("the flush changed the file that took tmp: %v", taker)
			}
		})
	}
}

// A lookup gives the name to the file a peer put there before the event that
// took it from the hard-linked file arrives, so the name leads to the open
// handle no more. The event still tells the handle which name it has left.
func TestLookupAheadOfPeerEventMovesOpenHandle(t *testing.T) {
	for _, tc := range []struct {
		name string
		take func(t *testing.T, fake *hardLinkFiler) *filer_pb.SubscribeMetadataResponse
	}{
		{"overwritten", func(t *testing.T, fake *hardLinkFiler) *filer_pb.SubscribeMetadataResponse {
			return peerOverwrite(t, fake, "tmp")
		}},
		{"removed and created", func(t *testing.T, fake *hardLinkFiler) *filer_pb.SubscribeMetadataResponse {
			removed := peerDelete(t, fake, "tmp")
			peerOverwrite(t, fake, "tmp")
			return removed
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs, fake, fh, inode := openLinkTestFile(t)
			wfs.readAuth = newReadAuth(wfs)
			linkInRoot(t, wfs, inode, "final")
			wfs.readAuth.TrackHandle("/tmp", fh)
			event := tc.take(t, fake)
			var out fuse.EntryOut
			if code := wfs.Lookup(make(chan struct{}), &fuse.InHeader{NodeId: 1}, "tmp", &out); code != fuse.OK || out.NodeId == inode {
				t.Fatalf("lookup of the replaced name: %v, inode %d, the old file has %d", code, out.NodeId, inode)
			}
			deliverPeerDelete(t, wfs, event)
			if fh.isDeleted {
				t.Fatal("the handle of a file that still has a name is marked deleted")
			}
			if saved := util.FullPath(fh.savedDir).Child(fh.savedName); saved != "/final" {
				t.Fatalf("without the table the handle would publish to %s, want /final", saved)
			}
			if got := wfs.readAuth.paths[linkHandleChunk(1, 0).GetFileIdString()]; got != "/final" {
				t.Fatalf("the read token of the file's chunk is asked for under %q, want /final", got)
			}
			if fh.linkRefresh == nil {
				t.Fatal("the next flush would not read the link count the peer's change left")
			}
			if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
				t.Fatalf("flush after the event: %v", code)
			}
			wantStored(t, fake, "final", 2, 1)
			if taker := fake.stored("tmp"); len(taker.HardLinkId) > 0 || len(taker.Chunks) != 1 || taker.Chunks[0].Fid.FileKey != 50 {
				t.Fatalf("the flush changed the file that took tmp: %v", taker)
			}
		})
	}
}

// The names of a file whose entry has no inode number can be open as an inode
// each. Whichever of them had the name, its handle hears that it is lost.
func TestLostNameReachesEveryHandleOfTheFile(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	wfs.inodeToPath.RemovePath("/final", nil)
	second := wfs.inodeToPath.Lookup("/final", 1, false, true, 0, true)
	other, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, second, fake.stored("final"), fake.stamp, 0)
	t.Cleanup(func() { other.dirtyPages.Destroy() })
	for range 20 { // whatever order the map gives them in
		fh.linkRefresh, other.linkRefresh = nil, nil
		wfs.hardLinkLostName(meta_cache.EntryInvalidation{Path: "/gone", LiveHardLinkId: fh.baseEntry.Load().HardLinkId})
		if fh.linkRefresh == nil || other.linkRefresh == nil {
			t.Fatalf("the next flush reads what the filer stores: %v and %v, want both", fh.linkRefresh != nil, other.linkRefresh != nil)
		}
	}
	other.linkRefresh = nil
	wfs.hardLinkLostName(meta_cache.EntryInvalidation{Path: "/tmp", LiveHardLinkId: fh.baseEntry.Load().HardLinkId})
	if other.linkRefresh == nil {
		t.Fatal("the handle at the name kept the other one from hearing of it")
	}
}

// With writeback caching a close leaves its flush to the release of the file.
// Between the two, a lookup here gives the name the file was open by to the
// one a peer has put there, ahead of the event. The flush goes to the name the
// file still has.
func TestQueuedCloseWhoseNameALookupGaveAway(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Chunks, e.Attributes.FileSize = append(e.Chunks, linkHandleChunk(2, 100)), 200
	})
	fh.dirtyMetadata, fh.writebackContentError = true, new(atomic.Bool)
	wfs.option.WritebackCache = true
	wfs.pendingAsyncFlush, wfs.asyncFlushCh = map[uint64]chan struct{}{}, make(chan *asyncFlushItem, 1)
	if code := wfs.doFlush(context.Background(), fh, 1000, 20, true, 0); code != fuse.OK {
		t.Fatalf("close: %v", code)
	}

	peerOverwrite(t, fake, "tmp")
	var found fuse.EntryOut
	if code := wfs.Lookup(make(chan struct{}), &fuse.InHeader{NodeId: 1}, "tmp", &found); code != fuse.OK || found.NodeId == inode {
		t.Fatalf("lookup tmp: %v, inode %d", code, found.NodeId)
	}
	wfs.ReleaseHandle(fh.fh)
	wfs.processAsyncFlushItem(<-wfs.asyncFlushCh)
	wantStored(t, fake, "final", 2, 1)
	wantStored(t, fake, "tmp", 1, 0)
}

// A listing replies with an entry it read before a link here gave the name to
// another file. That file keeps the name, whether the link came before the
// entry's turn or, with the kernel forgetting the name, while it was replied.
func TestListingKeepsANameLinkedMeanwhile(t *testing.T) {
	for _, at := range []string{"tmp", "x"} {
		t.Run("linked at "+at, func(t *testing.T) {
			wfs, fake, _, inode := openLinkTestFile(t)
			wfs.dhMap = NewDirectoryHandleToInode()
			linkInRoot(t, wfs, inode, "final")
			peerOverwrite(t, fake, "x")
			var found fuse.EntryOut
			if code := wfs.Lookup(make(chan struct{}), &fuse.InHeader{NodeId: 1}, "x", &found); code != fuse.OK {
				t.Fatalf("lookup x: %v", code)
			}
			wfs.inodeToPath.MarkChildrenCached("/")
			for _, name := range []string{"tmp", "final", "x"} {
				if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", fake.stored(name)), 1); err != nil {
					t.Fatalf("cache %s: %v", name, err)
				}
			}
			var listed []string
			sink := &interruptedSink{benchSink: benchSink{plus: true, takesRef: true, sinkLimit: 16}, onAdd: func(name string) {
				if listed = append(listed, name); name == at {
					wfs.inodeToPath.Forget(found.NodeId, 1, nil, nil)
					wfs.inodeToPath.AddPath(inode, "/x")
				}
			}}
			dh, _ := wfs.AcquireDirectoryHandle()
			defer wfs.ReleaseDirectoryHandle(dh)
			if code := wfs.doReadDirectory(context.Background(), &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: 1}, Fh: uint64(dh), Size: 1 << 20}, sink, true); code != fuse.OK {
				t.Fatalf("readdirplus: %v", code)
			}
			if got := strings.Join(listed, " "); !strings.HasSuffix(got, "final tmp x") {
				t.Fatalf("listed %q", got)
			}
			if got, _ := wfs.inodeToPath.GetInode("/x"); got != inode {
				t.Fatalf("after the listing /x maps to %d, want %d", got, inode)
			}
		})
	}
}

// The kernel never forgets an entry the reply had no room for.
func TestListedEntryThatDoesNotFitHoldsNoReference(t *testing.T) {
	wfs, fake, _, _ := openLinkTestFile(t)
	wfs.dhMap = NewDirectoryHandleToInode()
	peerOverwrite(t, fake, "a")
	peerOverwrite(t, fake, "b")
	wfs.inodeToPath.MarkChildrenCached("/")
	for _, name := range []string{"a", "b"} {
		if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", fake.stored(name)), 1); err != nil {
			t.Fatalf("cache %s: %v", name, err)
		}
	}
	dh, _ := wfs.AcquireDirectoryHandle()
	defer wfs.ReleaseDirectoryHandle(dh)
	sink := &benchSink{plus: true, takesRef: true, sinkLimit: 3} // ".", ".." and a
	if code := wfs.doReadDirectory(context.Background(), &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: 1}, Fh: uint64(dh), Size: 1 << 20}, sink, true); code != fuse.OK || sink.count != 3 {
		t.Fatalf("readdirplus: %v, %d entries", code, sink.count)
	}
	if !wfs.inodeToPath.HasPath("/a") || wfs.inodeToPath.HasPath("/b") {
		t.Fatalf("the table has /a %v, /b %v, want only the one the kernel got", wfs.inodeToPath.HasPath("/a"), wfs.inodeToPath.HasPath("/b"))
	}
}

type interruptedSink struct {
	benchSink
	onAdd func(name string)
}

func (s *interruptedSink) AddEntryPlus(entry fuse.DirEntry) *fuse.EntryOut {
	s.onAdd(entry.Name)
	return s.benchSink.AddEntryPlus(entry)
}
