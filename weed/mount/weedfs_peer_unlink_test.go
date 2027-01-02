//go:build !freebsd

package mount

import (
	"context"
	"fmt"
	"io"
	"os"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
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

// The read of the surviving name fails once. The handle moves there all the
// same and reads it again, instead of failing the write as a refused one, which
// would fence a writeback inode.
func TestFlushBeforePeerUnlinkEventRereadsSurvivor(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	fh.writebackContentError = new(atomic.Bool)
	wfs.option.WritebackCache = true
	fh.dirtyContent = true
	peerDelete(t, fake, "tmp")
	fake.mu.Lock()
	fake.failName, fake.failLookups = "final", 1
	fake.mu.Unlock()
	if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
		t.Fatalf("flush after a failed read of the surviving name: %v", code)
	}
	wantStored(t, fake, "final", 2, 1)
	if got := fh.FullPath(); got != "/final" || fh.writebackContentError.Load() {
		t.Fatalf("the handle publishes through %s, fenced %v; want /final, not fenced", got, fh.writebackContentError.Load())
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
	dropped := recordKernelDrops(t, wfs)

	deliverPeerDelete(t, wfs, event)
	if got := dropped(); len(got) != 1 || got[0] != "tmp" {
		t.Fatalf("kernel lookups dropped %v, want [tmp]", got)
	}
}

// recordKernelDrops has the test take the names whose lookup the mount tells
// the kernel to drop from here on.
func recordKernelDrops(t *testing.T, wfs *WFS) (dropped func() []string) {
	t.Helper()
	var mu sync.Mutex
	var names []string
	oldEntry, oldInode := kernelEntryNotify, kernelInodeNotify
	kernelEntryNotify = func(_ *fuse.Server, _ uint64, name string) fuse.Status {
		mu.Lock()
		defer mu.Unlock()
		names = append(names, name)
		return fuse.OK
	}
	kernelInodeNotify = func(*fuse.Server, uint64, int64, int64) fuse.Status { return fuse.OK }
	t.Cleanup(func() { kernelEntryNotify, kernelInodeNotify = oldEntry, oldInode })
	wfs.fuseServer = &fuse.Server{}
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), names...)
	}
}

// A name the filer no longer has is taken off the inode ahead of its event by
// a flush, an open for reading and one for writing. Nothing here tells then
// that an open by that name is not meant for this file, so the kernel is told
// to drop its lookup at once.
func TestNameDroppedBeforeItsEventLeavesTheKernel(t *testing.T) {
	for name, drop := range map[string]func(t *testing.T, wfs *WFS, fh *FileHandle, inode uint64){
		"flush": func(t *testing.T, wfs *WFS, fh *FileHandle, inode uint64) {
			if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
				t.Fatalf("flush: %v", code)
			}
		},
		"open for reading": func(t *testing.T, wfs *WFS, fh *FileHandle, inode uint64) {
			wfs.ReleaseHandle(fh.fh)
			openInode(t, wfs, inode, uint32(os.O_RDONLY))
		},
		"open for writing": func(t *testing.T, wfs *WFS, fh *FileHandle, inode uint64) {
			wfs.inodeToPath.MarkChildrenCached("/")
			openInode(t, wfs, inode, uint32(os.O_WRONLY))
		},
	} {
		t.Run(name, func(t *testing.T) {
			if name == "open for writing" && runtime.GOOS != "linux" {
				t.Skip("only Linux walks the path again on ESTALE")
			}
			wfs, fake, fh, inode := openLinkTestFile(t)
			wfs.openMtimeCache = map[uint64][2]int64{}
			linkInRoot(t, wfs, inode, "final")
			peerDelete(t, fake, "tmp")
			dropped := recordKernelDrops(t, wfs)
			drop(t, wfs, fh, inode)
			if _, found := wfs.inodeToPath.GetInode("/tmp"); found {
				t.Fatal("the inode kept the name that is gone")
			}
			for deadline := time.Now().Add(5 * time.Second); len(dropped()) == 0 && time.Now().Before(deadline); {
				time.Sleep(time.Millisecond)
			}
			if got := dropped(); len(got) != 1 || got[0] != "tmp" {
				t.Fatalf("kernel lookups dropped %v, want [tmp]", got)
			}
		})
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

// openInode opens inode the way the kernel does, by its nodeid.
func openInode(t *testing.T, wfs *WFS, inode uint64, flags uint32) (*FileHandle, fuse.Status) {
	t.Helper()
	in := &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: inode, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}, Flags: flags}
	out := &fuse.OpenOut{}
	if code := wfs.Open(make(chan struct{}), in, out); code != fuse.OK {
		return nil, code
	}
	t.Cleanup(func() { wfs.ReleaseHandle(FileHandleId(out.Fh)) })
	return wfs.GetHandle(FileHandleId(out.Fh)), fuse.OK
}

// lookupInRoot returns the inode a lookup of name finds, or 0 when it is gone.
func lookupInRoot(t *testing.T, wfs *WFS, name string) uint64 {
	t.Helper()
	out := &fuse.EntryOut{}
	switch code := wfs.Lookup(nil, &fuse.InHeader{NodeId: 1}, name, out); code {
	case fuse.OK:
		return out.NodeId
	case fuse.ENOENT:
		return 0
	default:
		t.Fatalf("lookup %s: %v", name, code)
		return 0
	}
}

// The kernel opens the closed file by its nodeid after another mount removed
// the inode's first name and before the delete's event arrives. Which name the
// caller used only a new walk of the path tells, so on Linux ESTALE asks for
// one, and that open reaches the file through its other name.
func TestOpenBeforePeerUnlinkEventReachesSurvivor(t *testing.T) {
	for _, flags := range []uint32{uint32(os.O_WRONLY), uint32(os.O_RDONLY)} {
		wfs, fake, fh, inode := openLinkTestFile(t)
		wfs.openMtimeCache = map[uint64][2]int64{}
		linkInRoot(t, wfs, inode, "final")
		wfs.ReleaseHandle(fh.fh)
		peerDelete(t, fake, "tmp")
		reopened, code := openInode(t, wfs, inode, flags)
		if runtime.GOOS == "linux" {
			if code != fuse.Status(syscall.ESTALE) {
				t.Fatalf("open after the peer unlinked the other name: %v, want ESTALE", code)
			}
			if got := lookupInRoot(t, wfs, "final"); got != inode {
				t.Fatalf("final looked up as inode %d, want %d", got, inode)
			}
			reopened, code = openInode(t, wfs, inode, flags)
		}
		if code != fuse.OK {
			t.Fatalf("open after the peer unlinked the other name: %v", code)
		}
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
}

// Another mount removes one name of a file and a program here writes that name
// anew before the event arrives, while the kernel still resolves it to the old
// file. The open does not reach that file, whose content lives on under its
// other name: the walk repeated after ESTALE finds the name gone, so the
// program creates it. The name may be the inode's first or not, the file may
// be open here, and a cached listing may still show the name.
func TestOpenForWriteOfANameAPeerRemoved(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("only Linux walks the path again on ESTALE")
	}
	for _, removed := range []string{"tmp", "final"} {
		for _, cached := range []bool{false, true} {
			for _, open := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/cached=%v/open=%v", removed, cached, open), func(t *testing.T) {
					wfs, fake, fh, inode := openLinkTestFile(t)
					wfs.openMtimeCache = map[uint64][2]int64{}
					if cached {
						wfs.inodeToPath.MarkChildrenCached("/")
					}
					linkInRoot(t, wfs, inode, "final")
					if !open {
						wfs.ReleaseHandle(fh.fh)
					}
					peerDelete(t, fake, removed)
					if _, code := openInode(t, wfs, inode, uint32(os.O_WRONLY)); code != fuse.Status(syscall.ESTALE) {
						t.Fatalf("open for writing, %s removed: %v, want ESTALE", removed, code)
					}
					if got := lookupInRoot(t, wfs, removed); got != 0 {
						t.Fatalf("%s still looked up as inode %d", removed, got)
					}
					survivor := map[string]string{"tmp": "final", "final": "tmp"}[removed]
					if got := lookupInRoot(t, wfs, survivor); got != inode {
						t.Fatalf("%s looked up as inode %d, want %d", survivor, got, inode)
					}
					reopened, code := openInode(t, wfs, inode, uint32(os.O_WRONLY))
					if code != fuse.OK {
						t.Fatalf("open by the name that is left: %v", code)
					}
					if code := appendAndFlush(t, wfs, reopened, 2); code != fuse.OK {
						t.Fatalf("flush: %v", code)
					}
					wantStored(t, fake, survivor, 2, 1)
				})
			}
		}
	}
}

// Another mount puts a new file at one name of a file. An open for writing by
// the other name does not take the new file's entry for this inode's.
func TestOpenForWriteBesideANameAPeerReplaced(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("only Linux walks the path again on ESTALE")
	}
	for name, linkId := range map[string][]byte{"plain file": nil, "hard link": []byte("another file's link")} {
		t.Run(name, func(t *testing.T) {
			wfs, fake, fh, inode := openLinkTestFile(t)
			wfs.openMtimeCache = map[uint64][2]int64{}
			linkInRoot(t, wfs, inode, "final")
			wfs.ReleaseHandle(fh.fh)
			replacement := &filer_pb.Entry{
				Name:       "tmp",
				Chunks:     []*filer_pb.FileChunk{linkHandleChunk(5, 0)},
				Attributes: &filer_pb.FuseAttributes{Inode: 43, FileMode: 0o600, Uid: 2000, Gid: 20, FileSize: 100, Crtime: 2, Mtime: 2, Ctime: 2},
				HardLinkId: linkId,
			}
			if linkId != nil {
				replacement.HardLinkCounter = 2
			}
			fake.mu.Lock()
			fake.store(replacement)
			fake.mu.Unlock()
			if _, code := openInode(t, wfs, inode, uint32(os.O_WRONLY)); code != fuse.Status(syscall.ESTALE) {
				t.Fatalf("open for writing, tmp replaced: %v, want ESTALE", code)
			}
			if got := lookupInRoot(t, wfs, "tmp"); got == inode || got == 0 {
				t.Fatalf("the new file at tmp looked up as inode %d, the old file's is %d", got, inode)
			}
			// An open by the other name is told to look it up first.
			if got := lookupInRoot(t, wfs, "final"); got != inode {
				t.Fatalf("final looked up as inode %d, want %d", got, inode)
			}
			reopened, code := openInode(t, wfs, inode, uint32(os.O_WRONLY))
			if code != fuse.OK {
				t.Fatalf("open by the name that is left: %v", code)
			}
			if code := appendAndFlush(t, wfs, reopened, 2); code != fuse.OK {
				t.Fatalf("flush: %v", code)
			}
			wantStored(t, fake, "final", 2, 1)
			wantStored(t, fake, "tmp", 1, replacement.HardLinkCounter)
		})
	}
}

// Another hard-linked file took one of the names and stores the same inode
// number, as two files made at one path within a second do. An open handle
// tells which of them the inode is. With none open both names are looked up
// again, and an open reaches the file at the name it came by.
func TestOpenForWriteBesideAFileWithTheSameInodeNumber(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("only Linux walks the path again on ESTALE")
	}
	for _, taken := range []string{"tmp", "final"} {
		for _, open := range []bool{false, true} {
			t.Run(taken+map[bool]string{false: "/closed", true: "/open"}[open], func(t *testing.T) {
				wfs, fake, fh, inode := openLinkTestFile(t)
				wfs.openMtimeCache = map[uint64][2]int64{}
				linkInRoot(t, wfs, inode, "final")
				kept := map[string]string{"tmp": "final", "final": "tmp"}[taken]
				if !open {
					wfs.ReleaseHandle(fh.fh)
				}
				fake.mu.Lock()
				fake.store(&filer_pb.Entry{
					Name:            taken,
					Chunks:          []*filer_pb.FileChunk{linkHandleChunk(5, 0)},
					Attributes:      &filer_pb.FuseAttributes{Inode: inode, FileMode: 0o600, Uid: 2000, Gid: 20, FileSize: 100, Crtime: 2, Mtime: 2, Ctime: 2},
					HardLinkId:      []byte("another file's link"),
					HardLinkCounter: 2,
				})
				fake.mu.Unlock()
				if _, code := openInode(t, wfs, inode, uint32(os.O_WRONLY)); code != fuse.Status(syscall.ESTALE) {
					t.Fatalf("open for writing, %s replaced: %v, want ESTALE", taken, code)
				}
				if open {
					if names := wfs.inodeToPath.GetAllPaths(inode); len(names) != 1 || names[0] != util.FullPath("/"+kept) {
						t.Fatalf("the open file keeps the names %v, want /%s", names, kept)
					}
					// The walk finds the other file, open beside this one now.
					other, code := openInode(t, wfs, lookupInRoot(t, wfs, taken), uint32(os.O_WRONLY))
					if code != fuse.OK || other == fh {
						t.Fatalf("open of %s after the walk: %v, the other file's handle: %v", taken, code, other == fh)
					}
					for _, handle := range []*FileHandle{other, fh} {
						if code := appendAndFlush(t, wfs, handle, 2); code != fuse.OK {
							t.Fatalf("flush at %s: %v", handle.FullPath(), code)
						}
					}
					wantStored(t, fake, kept, 2, 1)
					wantStored(t, fake, taken, 2, 2)
					return
				}
				// The kernel repeats a walk once. The open above was kept's first.
				for i, name := range []string{kept, taken} {
					var reopened *FileHandle
					code := fuse.Status(syscall.ESTALE)
					for walk := 0; walk <= i && code == fuse.Status(syscall.ESTALE); walk++ {
						reopened, code = openInode(t, wfs, lookupInRoot(t, wfs, name), uint32(os.O_WRONLY))
					}
					if code != fuse.OK {
						t.Fatalf("open of %s: %v", name, code)
					}
					if code := appendAndFlush(t, wfs, reopened, 2); code != fuse.OK {
						t.Fatalf("flush of %s: %v", name, code)
					}
					wfs.ReleaseHandle(reopened.fh)
				}
				wantStored(t, fake, kept, 2, 1)
				wantStored(t, fake, taken, 2, 2)
			})
		}
	}
}

// However this mount comes by a name of the file that stores the number of an
// open one, the name gets an inode of its own and keeps it, and so do the
// file's other names, also once the open one is closed. A name of the open
// file itself shares that file's.
func TestHardLinkWithTheInodeNumberOfAnOpenFile(t *testing.T) {
	for _, via := range []string{"lookup", "create", "listing"} {
		t.Run(via, func(t *testing.T) {
			wfs, fake, fh, inode := openLinkTestFile(t)
			wfs.openMtimeCache = map[uint64][2]int64{}
			wfs.dhMap = NewDirectoryHandleToInode()
			linkInRoot(t, wfs, inode, "final")
			wfs.inodeToPath.RemovePath("/final", nil)
			fake.mu.Lock()
			for _, name := range []string{"other", "second", "third"} {
				fake.store(&filer_pb.Entry{Name: name, HardLinkId: []byte("another file's link"), HardLinkCounter: 3,
					Attributes: &filer_pb.FuseAttributes{Inode: inode, FileMode: 0o600, Uid: 2000, Gid: 20, Crtime: 2, Mtime: 2, Ctime: 2}})
			}
			fake.mu.Unlock()
			if via == "listing" {
				wfs.inodeToPath.MarkChildrenCached("/")
				for _, name := range []string{"tmp", "final", "other", "second"} {
					if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", fake.stored(name)), 1); err != nil {
						t.Fatalf("cache %s: %v", name, err)
					}
				}
			}
			comeBy := func(name string) uint64 {
				switch via {
				case "create":
					in, out := &fuse.CreateIn{InHeader: fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}, Flags: uint32(os.O_WRONLY)}, &fuse.CreateOut{}
					if code := wfs.Create(make(chan struct{}), in, name, out); code != fuse.OK {
						t.Fatalf("create %s: %v", name, code)
					}
					t.Cleanup(func() { wfs.ReleaseHandle(FileHandleId(out.Fh)) })
				case "listing":
					dh, _ := wfs.AcquireDirectoryHandle()
					defer wfs.ReleaseDirectoryHandle(dh)
					in := &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: 1}, Fh: uint64(dh), Size: 1 << 20}
					if code := wfs.doReadDirectory(context.Background(), in, &benchSink{plus: true, takesRef: true, sinkLimit: 16}, true); code != fuse.OK {
						t.Fatalf("readdirplus: %v", code)
					}
				default:
					return lookupInRoot(t, wfs, name)
				}
				got, _ := wfs.inodeToPath.GetInode(util.FullPath("/" + name))
				return got
			}
			own := comeBy("other")
			if own == inode || own == 0 {
				t.Fatalf("the other file's name has inode %d, the open file %d", own, inode)
			}
			if again := comeBy("other"); again != own {
				t.Fatalf("the name moved from inode %d to %d", own, again)
			}
			if out := (&fuse.EntryOut{}); wfs.Lookup(nil, &fuse.InHeader{NodeId: own}, ".", out) != fuse.OK || out.NodeId != own {
				t.Fatalf("a handle of inode %d does not decode, node id %d", own, out.NodeId)
			}
			if got := comeBy("second"); got != own {
				t.Fatalf("another name of the file has inode %d, want %d", got, own)
			}
			if got := comeBy("final"); got != inode {
				t.Fatalf("a name of the open file has inode %d, want %d", got, inode)
			}
			wfs.ReleaseHandle(fh.fh)
			if via == "listing" {
				if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", fake.stored("third")), 1); err != nil {
					t.Fatalf("cache third: %v", err)
				}
			}
			if got := comeBy("third"); got != own {
				t.Fatalf("a name looked up once the open file closed has inode %d, want %d", got, own)
			}
		})
	}
}

// The kernel forgets the link id's inode while a handle on it still drains, as
// after a close with -writebackCache: a lookup finds the inode that handle has,
// so an open waits for its flush.
func TestHardLinkKeepsTheInodeOfADrainingHandle(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	wfs.openMtimeCache = map[uint64][2]int64{}
	linkInRoot(t, wfs, inode, "final")
	fake.mu.Lock()
	fake.store(&filer_pb.Entry{Name: "other", HardLinkId: []byte("another file's link"), HardLinkCounter: 2,
		Attributes: &filer_pb.FuseAttributes{Inode: inode, FileMode: 0o600, Uid: 2000, Gid: 20, Crtime: 2, Mtime: 2, Ctime: 2}})
	fake.mu.Unlock()
	own := lookupInRoot(t, wfs, "other")
	if _, code := openInode(t, wfs, own, uint32(os.O_WRONLY)); code != fuse.OK {
		t.Fatalf("open: %v", code)
	}
	wfs.ReleaseHandle(fh.fh)
	wfs.inodeToPath.Forget(own, 1, nil, nil)
	if got := lookupInRoot(t, wfs, "other"); got != own {
		t.Fatalf("the name has inode %d, its handle %d", got, own)
	}
}

// Removing one name of a hard link kept off an open file's inode number brings
// its other names the new link count, not the open file's.
func TestUnlinkOfAHardLinkOnItsLinkIdInode(t *testing.T) {
	wfs, fake, _, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	fake.mu.Lock()
	for _, name := range []string{"other", "second"} {
		fake.store(&filer_pb.Entry{Name: name, HardLinkId: []byte("another file's link"), HardLinkCounter: 2,
			Attributes: &filer_pb.FuseAttributes{Inode: inode, FileMode: 0o600, Uid: 1000, Gid: 20, Crtime: 2, Mtime: 2, Ctime: 2}})
	}
	fake.mu.Unlock()
	wfs.inodeToPath.MarkChildrenCached("/")
	for _, name := range []string{"tmp", "final", "other", "second"} {
		if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", fake.stored(name)), 0); err != nil {
			t.Fatalf("cache %s: %v", name, err)
		}
	}
	if own := lookupInRoot(t, wfs, "other"); own == inode || lookupInRoot(t, wfs, "second") != own {
		t.Fatalf("the names of the other file are not on an inode of their own")
	}
	unlinkInRoot(t, wfs, "other")
	second, _, err := wfs.metaCache.FindEntry(context.Background(), "/second")
	if err != nil || second.HardLinkCounter != 1 {
		t.Fatalf("the remaining name: %+v, %v; want one link", second, err)
	}
}

// The kernel forgets a listed name's inode, and the open file storing its
// number closes, while the listing replies: the listing enters the name again,
// and the reply carries the inode it counted.
func TestListingRacingForgetRepliesTheInodeItCounts(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	wfs.dhMap = NewDirectoryHandleToInode()
	linkInRoot(t, wfs, inode, "final")
	fake.mu.Lock()
	fake.store(&filer_pb.Entry{Name: "other", HardLinkId: []byte("another file's link"), HardLinkCounter: 2,
		Attributes: &filer_pb.FuseAttributes{Inode: inode, FileMode: 0o600, Uid: 2000, Gid: 20, Crtime: 2, Mtime: 2, Ctime: 2}})
	fake.mu.Unlock()
	own := lookupInRoot(t, wfs, "other")
	wfs.inodeToPath.MarkChildrenCached("/")
	for _, name := range []string{"tmp", "final", "other"} {
		if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", fake.stored(name)), 1); err != nil {
			t.Fatalf("cache %s: %v", name, err)
		}
	}
	sink := &forgetSink{benchSink: benchSink{plus: true, takesRef: true, sinkLimit: 16}, onAdd: func(entry fuse.DirEntry) {
		if entry.Name == "other" {
			wfs.ReleaseHandle(fh.fh)
			wfs.inodeToPath.Forget(own, 1, nil, nil)
		}
	}}
	dh, _ := wfs.AcquireDirectoryHandle()
	defer wfs.ReleaseDirectoryHandle(dh)
	in := &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: 1}, Fh: uint64(dh), Size: 1 << 20}
	if code := wfs.doReadDirectory(context.Background(), in, sink, true); code != fuse.OK {
		t.Fatalf("readdirplus: %v", code)
	}
	for i, out := range sink.attrs {
		if out.NodeId != 0 && !wfs.inodeToPath.HasInode(out.NodeId) {
			t.Fatalf("the reply carries inode %d, which the table does not hold", out.NodeId)
		}
		if out.NodeId != 0 && (sink.inodes[i] != out.NodeId || out.Attr.Ino != out.NodeId) {
			t.Fatalf("the reply lists inode %d with node id %d and attributes of %d", sink.inodes[i], out.NodeId, out.Attr.Ino)
		}
	}
}

type forgetSink struct {
	benchSink
	onAdd func(fuse.DirEntry)
}

func (s *forgetSink) AddEntryPlus(entry fuse.DirEntry) *fuse.EntryOut {
	s.onAdd(entry)
	return s.benchSink.AddEntryPlus(entry)
}

// A peer gives the open file its first other name, and the event has yet to
// arrive: the handle knows no link id, and the new name is still the file's.
func TestLookupOfTheFirstLinkAPeerGaveAnOpenFile(t *testing.T) {
	wfs, fake, _, inode := openLinkTestFile(t)
	linked := fake.stored("tmp")
	linked.HardLinkId, linked.HardLinkCounter = []byte("link"), 2
	fake.mu.Lock()
	for _, linked.Name = range []string{"tmp", "final"} {
		fake.store(linked)
	}
	fake.mu.Unlock()
	if got := lookupInRoot(t, wfs, "final"); got != inode {
		t.Fatalf("the new name has inode %d, the open file %d", got, inode)
	}
}

// The same with only the removed name known here, which a cached listing still
// shows. The file loses its name on this mount, so the one created at the name
// gets an inode of its own, and the other name, looked up later, the old one.
func TestOpenForWriteOfTheOnlyKnownNameAPeerRemoved(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("only Linux walks the path again on ESTALE")
	}
	for _, open := range []bool{false, true} {
		t.Run(fmt.Sprintf("open=%v", open), func(t *testing.T) {
			wfs, fake, fh, inode := openLinkTestFile(t)
			wfs.openMtimeCache = map[uint64][2]int64{}
			wfs.option.DefaultPermissions = true
			wfs.inodeToPath.MarkChildrenCached("/")
			linkInRoot(t, wfs, inode, "final")
			wfs.inodeToPath.RemovePath("/final", nil)
			if !open {
				wfs.ReleaseHandle(fh.fh)
			}
			peerDelete(t, fake, "tmp")
			if _, code := openInode(t, wfs, inode, uint32(os.O_WRONLY)); code != fuse.Status(syscall.ESTALE) {
				t.Fatalf("open for writing, tmp removed: %v, want ESTALE", code)
			}
			if got := lookupInRoot(t, wfs, "tmp"); got != 0 {
				t.Fatalf("tmp still looked up as inode %d", got)
			}
			created := &fuse.CreateOut{}
			in := &fuse.CreateIn{InHeader: fuse.InHeader{NodeId: 1}, Flags: uint32(os.O_WRONLY), Mode: 0o600}
			if code := wfs.Create(make(chan struct{}), in, "tmp", created); code != fuse.OK {
				t.Fatalf("create tmp: %v", code)
			}
			t.Cleanup(func() { wfs.ReleaseHandle(FileHandleId(created.Fh)) })
			if created.NodeId == inode {
				t.Fatalf("the new file at tmp got the inode of the file that is final: %d", inode)
			}
			if got := lookupInRoot(t, wfs, "final"); got != inode {
				t.Fatalf("final looked up as inode %d, want %d", got, inode)
			}
		})
	}
}

// The names are asked for only when a hard-linked file is opened for writing,
// and an open does not fail over them: not when the filer does not answer, nor
// when the table numbers the file otherwise than its entry does.
func TestOpenAsksForNamesOnlyToWriteAHardLink(t *testing.T) {
	for _, tc := range []struct {
		name          string
		flags         int
		linked        bool
		failing       bool
		renumbered    bool
		wantedLookups int
	}{
		{name: "plain file", flags: os.O_RDWR},
		{name: "hard link read", flags: os.O_RDONLY, linked: true},
		{name: "hard link written", flags: os.O_RDWR, linked: true, wantedLookups: 2},
		{name: "another inode number", flags: os.O_RDWR, linked: true, renumbered: true, wantedLookups: 2},
		{name: "no answer", flags: os.O_RDWR, linked: true, failing: true, wantedLookups: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if runtime.GOOS != "linux" {
				tc.wantedLookups = 0
			}
			wfs, fake, fh, inode := openLinkTestFile(t)
			wfs.openMtimeCache = map[uint64][2]int64{}
			wfs.inodeToPath.MarkChildrenCached("/")
			if tc.linked {
				linkInRoot(t, wfs, inode, "final")
			} else if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", fake.stored("tmp")), 1); err != nil {
				t.Fatal(err)
			}
			wfs.ReleaseHandle(fh.fh)
			fake.mu.Lock()
			if tc.renumbered {
				for _, blob := range fake.blobs {
					blob.Attributes.Inode = inode + 1
				}
			}
			if tc.failing {
				fake.deleted, fake.failName, fake.failLookups = true, "tmp", 1<<30
			}
			fake.mu.Unlock()
			lookups := map[string]bool{}
			var mu sync.Mutex
			fake.onLookup(func(_ context.Context, name string) {
				mu.Lock()
				defer mu.Unlock()
				lookups[name] = true
			})
			if _, code := openInode(t, wfs, inode, uint32(tc.flags)); code != fuse.OK {
				t.Fatalf("open: %v", code)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(lookups) != tc.wantedLookups {
				t.Fatalf("the open looked up %v, want %d names", lookups, tc.wantedLookups)
			}
		})
	}
}

// The mount gave the open file a second name, and what its handle and the
// entries say does not show whose link id they carry: every name stays.
func TestOpenForWriteKeepsNamesItCannotTell(t *testing.T) {
	wfs, fake, _, inode := openLinkTestFile(t)
	wfs.openMtimeCache = map[uint64][2]int64{}
	fake.mu.Lock()
	for _, name := range []string{"tmp", "final"} {
		linked := fake.resolve("tmp")
		linked.Name, linked.HardLinkId, linked.HardLinkCounter, linked.Attributes.Inode = name, []byte("link"), 2, 0
		fake.store(linked)
	}
	fake.mu.Unlock()
	wfs.inodeToPath.AddPath(inode, "/final")
	if _, code := openInode(t, wfs, inode, uint32(os.O_WRONLY)); code != fuse.OK {
		t.Fatalf("open for writing: %v", code)
	}
	if names := wfs.inodeToPath.GetAllPaths(inode); len(names) != 2 {
		t.Fatalf("the open left the file %v, want both names", names)
	}
}

// This mount renames a name of the file while the file is opened for writing:
// the filer has moved the name and the table has not. The open waits for that,
// so the inode keeps the name it moved to.
func TestOpenForWriteDuringALocalRenameKeepsTheNewName(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("only Linux walks the path again on ESTALE")
	}
	wfs, fake, fh, inode := openLinkTestFile(t)
	wfs.openMtimeCache = map[uint64][2]int64{}
	linkInRoot(t, wfs, inode, "final")
	wfs.ReleaseHandle(fh.fh)
	unlock := wfs.lockRenamePublication("/final", "/moved")
	fake.mu.Lock()
	fake.records["moved"] = &filer_pb.Entry{Name: "moved", HardLinkId: fake.records["final"].HardLinkId}
	delete(fake.records, "final")
	fake.mu.Unlock()
	asked := make(chan struct{})
	var once sync.Once
	fake.onLookup(func(_ context.Context, name string) {
		if name == "final" {
			once.Do(func() { close(asked) })
		}
	})
	opened := make(chan fuse.Status, 1)
	go func() {
		_, code := openInode(t, wfs, inode, uint32(os.O_WRONLY))
		opened <- code
	}()
	<-asked
	time.Sleep(50 * time.Millisecond)
	wfs.inodeToPath.MovePath("/final", "/moved", inode)
	unlock()
	if code := <-opened; code != fuse.Status(syscall.ESTALE) {
		t.Fatalf("open during the rename: %v, want ESTALE", code)
	}
	if got, found := wfs.inodeToPath.GetInode("/moved"); !found || got != inode {
		t.Fatalf("/moved maps to %d (%v), want %d", got, found, inode)
	}
}

// Another mount removed the inode's first name and put another file at its
// other name. The open does not take that file for this inode: ESTALE has
// Linux look the name up again, the other systems get ENOENT.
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
		if code := wfs.Open(make(chan struct{}), in, &fuse.OpenOut{}); code != staleStatus() {
			t.Fatalf("open through a name that holds another file (inode %d, link id %x): %v, want %v", replacement.inode, replacement.hardLinkId, code, staleStatus())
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
	for name, remove := range map[string]func(t *testing.T, wfs *WFS, fake *hardLinkFiler){
		"here": func(t *testing.T, wfs *WFS, _ *hardLinkFiler) { unlinkInRoot(t, wfs, "final") },
		"by a peer, with a name not known here": func(t *testing.T, wfs *WFS, fake *hardLinkFiler) {
			linkByPeer(fake, "final", "other")
			peerUnlink(t, wfs, fake, "final")
			peerDelete(t, fake, "other")
		},
	} {
		t.Run(name, func(t *testing.T) {
			wfs, fake, fh, inode := openLinkTestFile(t)
			linkInRoot(t, wfs, inode, "final")
			peerDelete(t, fake, "tmp")
			table := wfs.metadataPublicationTable()
			held := table.AcquireLock("test", "/final", util.SharedLock)
			done := make(chan fuse.Status, 1)
			go func() { done <- appendAndFlush(t, wfs, fh, 2) }()
			waitForPublicationWaiter(t, table, "/final")
			remove(t, wfs, fake)
			table.ReleaseLock("/final", held)
			if code := <-done; code == fuse.OK {
				t.Fatal("a flush refused at the removed name and skipped at the unlinked one was acknowledged")
			}
			for _, name := range []string{"tmp", "final"} {
				if fake.stored(name) != nil {
					t.Fatalf("the flush recreated %s", name)
				}
			}
		})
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

// The filer has on record a name of the file that this mount does not know. A
// flush refused at the lost name goes there, past names on record that the file
// does not have any more, and the handle keeps to the file when the event of the
// lost name comes.
func TestFlushBeforePeerUnlinkEventFollowsTheRecordedName(t *testing.T) {
	for name, c := range map[string]struct {
		change func(t *testing.T, fake *hardLinkFiler) *filer_pb.SubscribeMetadataResponse
		links  int32
	}{
		"removed": {func(t *testing.T, fake *hardLinkFiler) *filer_pb.SubscribeMetadataResponse {
			return peerDelete(t, fake, "tmp")
		}, 1},
		"renamed": {func(_ *testing.T, fake *hardLinkFiler) *filer_pb.SubscribeMetadataResponse {
			return peerRename(fake, "tmp", "aside")
		}, 2},
	} {
		t.Run(name, func(t *testing.T) {
			wfs, fake, fh := openUnnamedLink(t)
			dropped := recordKernelDrops(t, wfs)
			event := c.change(t, fake)
			fake.mu.Lock()
			fake.store(&filer_pb.Entry{Name: "another", Attributes: &filer_pb.FuseAttributes{Inode: 43, Crtime: 5, Mtime: 5}})
			fake.recordsPaths, fake.stalePaths = true, []string{"/gone", "/tmp", "/another"}
			fake.mu.Unlock()

			if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
				t.Fatalf("flush before the event: %v", code)
			}
			wantChunks(t, "/final", fake.stored("final"), 1, 2)
			if names := dropped(); !slices.Contains(names, "tmp") {
				t.Fatalf("the kernel still opens the file by /tmp, dropped: %v", names)
			}
			applyPeerEvent(t, wfs, event)
			if code := appendAndFlush(t, wfs, fh, 3); code != fuse.OK || fh.isDeleted {
				t.Fatalf("flush after the event: %v, marked deleted %v", code, fh.isDeleted)
			}
			wantChunks(t, "/final", fake.stored("final"), 1, 2, 3)
			wantStored(t, fake, "final", 3, c.links)
			if fake.stored("tmp") != nil {
				t.Fatal("the flush recreated tmp")
			}
		})
	}
}

// A name on record is no use to the flush outside the directory that is mounted,
// nor once it is gone as well, and a filer that fails to look one up is not asked
// for the rest: the flush is refused, and stores the file nowhere. The next one
// goes by what the filer has then, and has nothing to do for a removed file.
func TestFlushDoesNotFollowEveryRecordedName(t *testing.T) {
	for name, c := range map[string]struct {
		prepare func(t *testing.T, wfs *WFS, fake *hardLinkFiler)
		next    fuse.Status
		stored  []uint64
	}{
		"outside the mount": {func(_ *testing.T, wfs *WFS, _ *hardLinkFiler) {
			wfs.option.FilerMountRootPath = "/mounted"
		}, fuse.EIO, []uint64{1}},
		"gone right after it was looked up": {func(t *testing.T, wfs *WFS, fake *hardLinkFiler) {
			var once sync.Once
			fake.lookupAnswered = func(name string) {
				if name == "final" {
					once.Do(func() { applyPeerEvent(t, wfs, peerDelete(t, fake, name)) })
				}
			}
		}, fuse.OK, nil},
		"not looked up": {func(_ *testing.T, _ *WFS, fake *hardLinkFiler) {
			fake.stalePaths, fake.failName, fake.failLookups = []string{"/gone"}, "gone", 1<<30
		}, fuse.OK, []uint64{1, 2, 3}},
	} {
		for _, told := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, event first %v", name, told), func(t *testing.T) {
				wfs, fake, fh := openUnnamedLink(t)
				event := peerDelete(t, fake, "tmp")
				if told {
					applyPeerEvent(t, wfs, event)
				}
				fake.recordsPaths = true
				c.prepare(t, wfs, fake)
				if code := appendAndFlush(t, wfs, fh, 2); code != fuse.EIO {
					t.Fatalf("flush: %v, want %v", code, fuse.EIO)
				}
				if left := fake.stored("final"); left != nil {
					wantChunks(t, "/final", left, 1)
				}

				fake.mu.Lock()
				fake.failLookups = 0
				fake.mu.Unlock()
				if code := appendAndFlush(t, wfs, fh, 3); code != c.next {
					t.Fatalf("the next flush: %v, want %v", code, c.next)
				}
				if left := fake.stored("final"); left != nil || c.stored != nil {
					wantChunks(t, "/final", left, c.stored...)
				}
				if fake.stored("tmp") != nil {
					t.Fatal("the flush recreated tmp")
				}
			})
		}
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
					fh.dirtyMetadata.Store(true)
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

// The entry of an open file still has the name the file was opened by, which
// another mount removed. An attribute change goes to the name that is left.
func TestAttributeChangeAfterPeerUnlinkReachesSurvivor(t *testing.T) {
	wfs, fake, _, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	peerUnlink(t, wfs, fake, "tmp")
	header := fuse.InHeader{NodeId: inode, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}
	chmod := &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: header, Valid: fuse.FATTR_MODE, Mode: 0o640}}
	if code := wfs.SetAttr(make(chan struct{}), chmod, &fuse.AttrOut{}); code != fuse.OK {
		t.Fatalf("chmod: %v", code)
	}
	if code := wfs.SetXAttr(make(chan struct{}), &fuse.SetXAttrIn{InHeader: header}, "user.test", []byte("v")); code != fuse.OK {
		t.Fatalf("setxattr: %v", code)
	}
	stored := fake.stored("final")
	if mode := stored.Attributes.FileMode & 0o777; mode != 0o640 || string(stored.Extended[XATTR_PREFIX+"user.test"]) != "v" {
		t.Fatalf("final has mode %o and attributes %v", mode, stored.Extended)
	}
}

// While an attribute change is under way, a peer renames another open file over
// the path. Its filer's clock is behind, so the event looks older than the
// answer to the change, which is not for that file, nor for the name in the
// cache. A file another client wrote
// carries no inode number. When both files are written meanwhile, the change is
// kept for the next flush of the file it was made to.
func TestAttributeChangeAnsweredAfterPeerReplacedTheName(t *testing.T) {
	for _, tc := range []struct {
		otherInode uint64
		written    bool
	}{{43, false}, {0, false}, {43, true}, {0, true}} {
		otherInode := tc.otherInode
		t.Run(fmt.Sprintf("inode %d, written %v", otherInode, tc.written), func(t *testing.T) {
			wfs, fake, changed, inode := openLinkTestFile(t)
			linkInRoot(t, wfs, inode, "final")
			other := fake.store(&filer_pb.Entry{
				Name:       "other",
				Chunks:     []*filer_pb.FileChunk{linkHandleChunk(7, 0), linkHandleChunk(8, 100)},
				Attributes: &filer_pb.FuseAttributes{Inode: otherInode, FileMode: 0o600, Uid: 2000, Gid: 20, FileSize: 200, Crtime: 1, Mtime: 1, Ctime: 1},
			})
			fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, wfs.inodeToPath.Lookup("/other", 1, false, false, otherInode, true), other, other.CommitTsNs, 0)
			t.Cleanup(func() { fh.dirtyPages.Destroy() })
			fh.RememberPath("/other")
			wfs.inodeToPath.MarkChildrenCached("/")
			for _, name := range []string{"tmp", "final", "other"} {
				if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", fake.stored(name)), 0); err != nil {
					t.Fatalf("cache %s: %v", name, err)
				}
			}
			changed.entryVersionSignature.Store(7)
			replaced := fake.stored("tmp")
			fake.beforeUpdate = func() {
				fake.beforeUpdate = nil
				changed.dirtyMetadata.Store(tc.written)
				fh.dirtyMetadata.Store(tc.written)
				applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: fake.stamp - 2, EventNotification: &filer_pb.EventNotification{
					OldEntry: replaced, Signatures: []int32{5}}})
				applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: fake.stamp - 1, EventNotification: &filer_pb.EventNotification{
					OldEntry: other, NewEntry: &filer_pb.Entry{Name: "tmp", Chunks: other.Chunks, Attributes: other.Attributes}, NewParentPath: "/", Signatures: []int32{5}}})
			}
			header := fuse.InHeader{NodeId: inode, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}
			chmod := &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: header, Valid: fuse.FATTR_MODE, Mode: 0o640}}
			if code := wfs.SetAttr(make(chan struct{}), chmod, &fuse.AttrOut{}); code != fuse.OK {
				t.Fatalf("chmod: %v", code)
			}
			if held := fh.GetEntry().GetEntry(); fh.FullPath() != "/tmp" || held.Attributes.Inode != otherInode || len(held.Chunks) != 2 {
				t.Fatalf("the other file is open at %s with inode %d and %d chunks", fh.FullPath(), held.Attributes.Inode, len(held.Chunks))
			}
			if mode := fh.GetEntry().GetEntry().Attributes.FileMode & 0o777; mode != 0o600 {
				t.Fatalf("the other file took mode %o", mode)
			}
			if mode := changed.GetEntry().GetEntry().Attributes.FileMode & 0o777; mode != 0o640 {
				t.Fatalf("the changed file holds mode %o", mode)
			}
			if cached, _, err := wfs.metaCache.FindEntry(context.Background(), "/tmp"); err != nil || len(cached.GetChunks()) != 2 || cached.Attr.Mode&0o777 != 0o600 {
				t.Fatalf("the cache has at /tmp %+v, %v; want the other file", cached, err)
			}
		})
	}
}

// A file another client wrote, so without an inode number, is open and has a
// second name. A peer removed the name it was opened by, and the second name
// is given to another file while a chmod is under way.
func TestAttributeChangeSparesFileThatTookTheLastName(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.option.FilerMountRootPath = "/"
	fake := &hardLinkFiler{records: map[string]*filer_pb.Entry{}, blobs: map[string]*filer_pb.Entry{}}
	startFakeFiler(t, wfs, fake)
	stored := fake.store(&filer_pb.Entry{
		Name:       "tmp",
		Chunks:     []*filer_pb.FileChunk{linkHandleChunk(1, 0)},
		Attributes: &filer_pb.FuseAttributes{FileMode: 0o600, Uid: 2000, Gid: 20, FileSize: 100, Crtime: 1, Mtime: 1, Ctime: 1},
	})
	inode := wfs.inodeToPath.Lookup("/tmp", 1, false, false, 0, true)
	wfs.mapPbIdFromFilerToLocal(stored)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, stored, stored.CommitTsNs, 0)
	t.Cleanup(func() { fh.dirtyPages.Destroy() })
	fh.RememberPath("/tmp")
	linkInRoot(t, wfs, inode, "final")
	peerUnlink(t, wfs, fake, "tmp")
	fake.beforeUpdate = func() {
		fake.beforeUpdate = nil
		fake.store(&filer_pb.Entry{
			Name:       "final",
			Chunks:     []*filer_pb.FileChunk{linkHandleChunk(7, 0), linkHandleChunk(8, 100)},
			Attributes: &filer_pb.FuseAttributes{FileMode: 0o600, Uid: 2000, Gid: 20, FileSize: 200, Crtime: 2, Mtime: 2, Ctime: 2},
		})
	}
	header := fuse.InHeader{NodeId: inode, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}
	chmod := &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: header, Valid: fuse.FATTR_MODE, Mode: 0o640}}
	if code := wfs.SetAttr(make(chan struct{}), chmod, &fuse.AttrOut{}); code != fuse.Status(syscall.ESTALE) {
		t.Fatalf("chmod: %v, want ESTALE", code)
	}
	if mode := fake.stored("final").Attributes.FileMode & 0o777; mode != 0o600 {
		t.Fatalf("the file that took the name has mode %o", mode)
	}
}

// A file another client wrote has neither an inode number nor a link id. A
// peer renames another file over its name while a chmod is under way, and the
// mount has the event before it retries.
func TestAttributeChangeSparesFileRenamedOverAnUnnumberedOne(t *testing.T) {
	for _, known := range []bool{false, true} {
		t.Run(fmt.Sprintf("other file known %v", known), func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			wfs.option.FilerMountRootPath = "/"
			fake := &hardLinkFiler{records: map[string]*filer_pb.Entry{}, blobs: map[string]*filer_pb.Entry{}}
			startFakeFiler(t, wfs, fake)
			stored := fake.store(&filer_pb.Entry{
				Name:       "tmp",
				Chunks:     []*filer_pb.FileChunk{linkHandleChunk(1, 0)},
				Attributes: &filer_pb.FuseAttributes{FileMode: 0o600, Uid: 2000, Gid: 20, FileSize: 100, Crtime: 1, Mtime: 1, Ctime: 1},
			})
			inode := wfs.inodeToPath.Lookup("/tmp", 1, false, false, 0, true)
			wfs.mapPbIdFromFilerToLocal(stored)
			fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, stored, stored.CommitTsNs, 0)
			t.Cleanup(func() { fh.dirtyPages.Destroy() })
			fh.RememberPath("/tmp")
			other := fake.store(&filer_pb.Entry{
				Name:       "other",
				Chunks:     []*filer_pb.FileChunk{linkHandleChunk(7, 0), linkHandleChunk(8, 100)},
				Attributes: &filer_pb.FuseAttributes{FileMode: 0o600, Uid: 2000, Gid: 20, FileSize: 200, Crtime: 2, Mtime: 2, Ctime: 2},
			})
			if known {
				wfs.inodeToPath.Lookup("/other", 2, false, false, 0, true)
			}
			fake.beforeUpdate = func() {
				fake.beforeUpdate = nil
				delete(fake.records, "other")
				moved := proto.Clone(other).(*filer_pb.Entry)
				moved.Name = "tmp"
				fake.store(moved)
				applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: fake.stamp, EventNotification: &filer_pb.EventNotification{
					OldEntry: other, NewEntry: moved, NewParentPath: "/", Signatures: []int32{5}}})
			}
			header := fuse.InHeader{NodeId: inode, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}
			chmod := &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: header, Valid: fuse.FATTR_MODE, Mode: 0o640}}
			if code := wfs.SetAttr(make(chan struct{}), chmod, &fuse.AttrOut{}); code != fuse.Status(syscall.ESTALE) {
				t.Fatalf("chmod: %v, want ESTALE", code)
			}
			if mode := fake.stored("tmp").Attributes.FileMode & 0o777; mode != 0o600 {
				t.Fatalf("the file renamed over the name has mode %o", mode)
			}
		})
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

// openUnnamedLink opens /tmp, which has a hard link /final this mount does not
// know.
func openUnnamedLink(t *testing.T) (*WFS, *hardLinkFiler, *FileHandle) {
	t.Helper()
	wfs, fake, fh, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	wfs.inodeToPath.RemovePath("/final", nil)
	return wfs, fake, fh
}

// With no other name known here, the handle stops rather than recreating the
// removed one. The file lives on without the writes, so the flush fails.
func TestPeerUnlinkedAliasWithUnknownSurvivorStops(t *testing.T) {
	wfs, fake, fh := openUnnamedLink(t)
	peerUnlink(t, wfs, fake, "tmp")
	if fh.isDeleted {
		t.Fatal("the handle of a file with a surviving name is marked deleted")
	}
	if code := appendAndFlush(t, wfs, fh, 2); code != fuse.EIO {
		t.Fatalf("flush: %v, want %v", code, fuse.EIO)
	}
	if fake.stored("tmp") != nil {
		t.Fatal("the flush recreated tmp")
	}
}

// peerReplaceTmp renames another file, /source, over /tmp the way another mount
// does and returns the events: the filer logs a delete and a rename.
func peerReplaceTmp(t *testing.T, fake *hardLinkFiler) []*filer_pb.SubscribeMetadataResponse {
	t.Helper()
	removed := peerDelete(t, fake, "tmp")
	source := &filer_pb.Entry{Name: "source", Chunks: []*filer_pb.FileChunk{linkHandleChunk(50, 0)}, Attributes: &filer_pb.FuseAttributes{Inode: 43, Crtime: 5, Mtime: 5}}
	target := proto.Clone(source).(*filer_pb.Entry)
	target.Name = "tmp"
	fake.mu.Lock()
	defer fake.mu.Unlock()
	moved := &filer_pb.EventNotification{OldEntry: source, NewEntry: fake.store(target), NewParentPath: "/"}
	return []*filer_pb.SubscribeMetadataResponse{removed, {Directory: "/", TsNs: fake.stamp, EventNotification: moved}}
}

// The open file loses the only name this mount knows and lives on under another.
// Nothing stores what is written through the handle until that name is known
// here or told by the filer, so no flush before acknowledges it. The next one
// then stores all of it, also when a reader closes the file, and has nothing to
// do once that name is gone as well.
func TestFlushOfAFileWithoutAKnownName(t *testing.T) {
	sleep, retries := metadataFlushSleep, 0
	metadataFlushSleep = func(context.Context, time.Duration) { retries++ }
	t.Cleanup(func() { metadataFlushSleep = sleep })
	for name, take := range map[string]func(t *testing.T, wfs *WFS, fake *hardLinkFiler, fh *FileHandle){
		"a peer removes it": func(t *testing.T, wfs *WFS, fake *hardLinkFiler, _ *FileHandle) {
			peerUnlink(t, wfs, fake, "tmp")
		},
		"a peer replaces it": func(t *testing.T, wfs *WFS, fake *hardLinkFiler, _ *FileHandle) {
			for _, event := range peerReplaceTmp(t, fake) {
				applyPeerEvent(t, wfs, event)
			}
		},
		"a peer replaces it, the cache is ahead": func(t *testing.T, wfs *WFS, fake *hardLinkFiler, fh *FileHandle) {
			wfs.inodeToPath.MarkChildrenCached("/")
			cacheStored(t, wfs, fake, "tmp")
			cacheStored(t, wfs, fake, "final")
			held := wfs.fhLockTable.AcquireLock("test", fh.fh, util.ExclusiveLock)
			for _, event := range peerReplaceTmp(t, fake) {
				if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), event, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
					t.Fatal(err)
				}
			}
			wfs.fhLockTable.ReleaseLock(fh.fh, held)
			wfs.metaCache.WaitForEntryInvalidations()
		},
		"a peer replaces it, the filer logs the rename alone": func(t *testing.T, wfs *WFS, fake *hardLinkFiler, _ *FileHandle) {
			wfs.inodeToPath.Lookup("/source", 5, false, false, 43, true)
			applyPeerEvent(t, wfs, peerReplaceTmp(t, fake)[1])
		},
		"the same, with a file not looked up here": func(t *testing.T, wfs *WFS, fake *hardLinkFiler, _ *FileHandle) {
			dropped := recordKernelDrops(t, wfs)
			applyPeerEvent(t, wfs, peerReplaceTmp(t, fake)[1])
			if names := dropped(); !slices.Contains(names, "tmp") {
				t.Fatalf("the kernel still opens the lost file by /tmp, dropped: %v", names)
			}
		},
		"this mount removes it": func(t *testing.T, wfs *WFS, _ *hardLinkFiler, _ *FileHandle) {
			unlinkInRoot(t, wfs, "tmp")
		},
		"this mount removes it, the filer tells no count": func(t *testing.T, wfs *WFS, fake *hardLinkFiler, _ *FileHandle) {
			fake.noDeleteEvents = true
			unlinkInRoot(t, wfs, "tmp")
		},
		"this mount removes another file's link that took it": func(t *testing.T, wfs *WFS, fake *hardLinkFiler, _ *FileHandle) {
			peerDelete(t, fake, "tmp")
			fake.mu.Lock()
			fake.store(&filer_pb.Entry{Name: "tmp", HardLinkId: []byte("another"), HardLinkCounter: 1, Attributes: &filer_pb.FuseAttributes{Inode: 43, Crtime: 5, Mtime: 5}})
			fake.mu.Unlock()
			unlinkInRoot(t, wfs, "tmp")
		},
		"this mount replaces it": func(t *testing.T, wfs *WFS, fake *hardLinkFiler, _ *FileHandle) {
			renameNewOver(t, wfs, fake, "tmp")
		},
	} {
		for then, find := range map[string]func(t *testing.T, wfs *WFS, fake *hardLinkFiler, inode uint64) (now string){
			"looked up": func(t *testing.T, wfs *WFS, _ *hardLinkFiler, inode uint64) string {
				if got := lookupInRoot(t, wfs, "final"); got != inode {
					t.Fatalf("/final is inode %d, want the open file's %d", got, inode)
				}
				return "final"
			},
			"told by an event": func(t *testing.T, wfs *WFS, fake *hardLinkFiler, _ uint64) string {
				applyPeerEvent(t, wfs, peerRename(fake, "final", "kept"))
				return "kept"
			},
			"told by the filer": func(_ *testing.T, _ *WFS, fake *hardLinkFiler, _ uint64) string {
				fake.recordsPaths = true
				return "final"
			},
			"gone": func(t *testing.T, _ *WFS, fake *hardLinkFiler, _ uint64) string {
				peerDelete(t, fake, "final")
				return ""
			},
		} {
			t.Run(name+", then "+then, func(t *testing.T) {
				wfs, fake, fh := openUnnamedLink(t)
				take(t, wfs, fake, fh)
				retries = 0
				if code := appendAndFlush(t, wfs, fh, 2); code != fuse.EIO || fh.isDeleted || retries != 0 {
					t.Fatalf("flush while the file lives on: %v after %d retries, want %v at once; marked deleted %v", code, retries, fuse.EIO, fh.isDeleted)
				}
				creates := fake.creates
				if err := wfs.flushFileMetadata(fh); err != nil || fake.creates != creates {
					t.Fatalf("the periodic flush sent %d creates: %v", fake.creates-creates, err)
				}
				wantStored(t, fake, "final", 1, 1)
				if taker := fake.stored("tmp"); taker != nil {
					wantChunks(t, "/tmp", taker, 50)
				}

				now := find(t, wfs, fake, fh.inode)
				if now == "" {
					for _, answer := range []string{"error", "denied", "gone"} {
						fake.failKvGets, fake.denyKvGets = answer == "error", answer == "denied"
						gone := answer == "gone"
						want := map[bool]fuse.Status{false: fuse.EIO, true: fuse.OK}[gone]
						if code := appendAndFlush(t, wfs, fh, 3); code != want || fh.isDeleted != gone {
							t.Fatalf("flush of the removed file, the filer answers %q: %v, want %v; marked deleted %v", answer, code, want, fh.isDeleted)
						}
					}
					if fake.stored("final") != nil {
						t.Fatal("the flush recreated /final")
					}
					return
				}
				if code := wfs.doFlush(context.Background(), fh, 1000, 20, false, 0); code != fuse.OK {
					t.Fatalf("a reader's close: %v", code)
				}
				wantChunks(t, "/"+now, fake.stored(now), 1, 2)
				if code := appendAndFlush(t, wfs, fh, 3); code != fuse.OK {
					t.Fatalf("flush once /%s is known: %v", now, code)
				}
				wantChunks(t, "/"+now, fake.stored(now), 1, 2, 3)
				if taker := fake.stored("tmp"); taker != nil {
					wantChunks(t, "/tmp", taker, 50)
				}
			})
		}
	}
}

// A writeback mount flushes the file after its close was acknowledged. No name
// known here does not mean the file is gone: the writes reach a name found by
// then, or are kept for recovery while the file lives on under another.
func TestDeferredFlushOfAFileWithoutAKnownName(t *testing.T) {
	sleep := metadataFlushSleep
	metadataFlushSleep = func(context.Context, time.Duration) {}
	t.Cleanup(func() { metadataFlushSleep = sleep })
	for name, c := range map[string]struct {
		lose    func(t *testing.T, wfs *WFS, fake *hardLinkFiler)
		stored  string
		chunks  int
		records int
	}{
		"lives on": {func(t *testing.T, wfs *WFS, fake *hardLinkFiler) {
			peerUnlink(t, wfs, fake, "tmp")
		}, "final", 1, 1},
		"named by an event since": {func(t *testing.T, wfs *WFS, fake *hardLinkFiler) {
			peerUnlink(t, wfs, fake, "tmp")
			applyPeerEvent(t, wfs, peerRename(fake, "final", "kept"))
		}, "kept", 2, 0},
		"gone": {func(t *testing.T, wfs *WFS, fake *hardLinkFiler) {
			peerUnlink(t, wfs, fake, "tmp")
			peerDelete(t, fake, "final")
		}, "", 0, 0},
		"replaced, the handle is not told yet": {func(t *testing.T, wfs *WFS, fake *hardLinkFiler) {
			peerReplaceTmp(t, fake)
			wfs.inodeToPath.Lookup("/source", 5, false, false, 43, true)
			wfs.inodeToPath.MovePath("/source", "/tmp", 43)
			wantInodeAt(t, wfs, "/tmp", 43)
		}, "final", 1, 1},
	} {
		t.Run(name, func(t *testing.T) {
			wfs, fake, fh := openUnnamedLink(t)
			wfs.option.CacheDirForWrite = t.TempDir()
			c.lose(t, wfs, fake)
			fh.UpdateEntry(func(e *filer_pb.Entry) {
				e.Chunks = append(e.Chunks, linkHandleChunk(2, 100))
				e.Attributes.FileSize = 200
			})
			fh.dirtyMetadata.Store(true)
			wfs.completeAsyncFlush(fh)
			if records, err := globFailedContent(t, wfs); err != nil || len(records) != c.records {
				t.Fatalf("recovery records %v, want %d: %v", records, c.records, err)
			}
			if c.stored != "" {
				wantStored(t, fake, c.stored, c.chunks, 1)
			} else if fake.stored("final") != nil {
				t.Fatal("the flush recreated /final")
			}
			if taker := fake.stored("tmp"); taker != nil {
				wantChunks(t, "/tmp", taker, 50)
			}
		})
	}
}

// The name an open file lost can hold a file with the same inode number by now.
// A read that asks the filer again does not take that file's content.
func TestReadOfAFileWithoutAKnownNameKeepsItsContent(t *testing.T) {
	wfs, fake, fh := openUnnamedLink(t)
	peerUnlink(t, wfs, fake, "tmp")
	fake.mu.Lock()
	fake.store(&filer_pb.Entry{Name: "tmp", Chunks: []*filer_pb.FileChunk{linkHandleChunk(50, 0)}, Attributes: &filer_pb.FuseAttributes{Inode: fh.inode, Crtime: 5, Mtime: 5}})
	fake.mu.Unlock()
	if fh.refreshEntryForRead(context.Background()) {
		t.Error("the handle took an entry from the name it lost")
	}
	wantChunks(t, "the open file", fh.GetEntry().GetEntry(), 1)
}

// A create of the lost name waits for this lease.
func TestFileWithoutAKnownNameGivesUpNameLease(t *testing.T) {
	wfs, fake, fh := openUnnamedLink(t)
	wfs.option.SSES3CSIWrite = true
	fh.dlmLock.Store(cluster.NewLockClient(wfs.option.GrpcDialOption, wfs.option.FilerAddresses[0]).
		StartLongLivedLock("/tmp", "the open file", nil, time.Second))
	peerUnlink(t, wfs, fake, "tmp")
	if fh.dlmLock.Load() != nil {
		t.Fatal("the handle kept the lease of the name it lost")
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
	fh.dirtyMetadata.Store(true)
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
				fh.dirtyMetadata.Store(true)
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
			if saved := fh.lastKnownPath(); saved != "/final" {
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
	fh.dirtyMetadata.Store(true)
	fh.writebackContentError = new(atomic.Bool)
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

// The event of a peer's rename comes when the old name has another directory
// already. A program that works in that one has nothing but its inode, and
// creates its files where the inode leads.
func TestLateRenameLeavesTheNextDirectoryAtTheName(t *testing.T) {
	const earlier, next = 41, 71
	out, old := util.FullPath("/dir/out"), util.FullPath("/dir/old")
	late, soon, later := -100*time.Millisecond, 100*time.Millisecond, 5*time.Second
	for name, tc := range map[string]struct {
		lookups []uint64 // the numbers the directories at the name are stored with, in turn
		listed  bool     // the kernel has it from a listing
		renamed uint64
		at      time.Duration // the stamp of the rename, from now
		moves   bool
	}{
		"another directory":                       {[]uint64{next}, false, earlier, late, false},
		"another one, listed":                     {[]uint64{next}, true, earlier, late, false},
		"another one, under the earlier inode":    {[]uint64{earlier, next}, false, earlier, late, false},
		"another one, a filer's clock is ahead":   {[]uint64{next}, false, earlier, soon, false},
		"the directory itself":                    {[]uint64{next}, false, next, late, true},
		"itself, under the earlier inode":         {[]uint64{earlier, next}, false, next, late, true},
		"itself, its number in use elsewhere":     {[]uint64{1}, false, 1, late, true},
		"itself, listed, its number in use":       {[]uint64{1}, true, 1, late, true},
		"itself, not looked up since it is there": {[]uint64{earlier}, false, next, later, true},
		"itself, only listed since it is there":   {[]uint64{earlier, next}, true, next, later, true},
		"no number known here":                    {[]uint64{0}, false, earlier, late, true},
		"an event that does not tell the number":  {[]uint64{next}, false, 0, late, true},
	} {
		t.Run(name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			wfs.inodeToPath.Lookup("/dir", 1, true, false, 0, true)
			dropped := recordKernelDrops(t, wfs)
			var inode uint64
			for _, number := range tc.lookups {
				if tc.listed {
					inode = wfs.inodeToPath.LookupListed(0, out, 1, true, false, number, 0, 0)
				} else {
					inode = wfs.inodeToPath.Lookup(out, 1, true, false, number, true)
				}
			}
			seen := time.Unix(0, wfs.inodeToPath.dirStates[inode].fileInodeNs)
			wfs.onEntryInvalidation(meta_cache.EntryInvalidation{Path: out, RenamedTo: old, WasDirectory: true, Inode: tc.renamed, TsNs: seen.Add(tc.at).UnixNano()})

			want := out
			if tc.moves {
				want = old
			}
			if got, _ := wfs.inodeToPath.GetPath(inode); got != want {
				t.Errorf("the inode leads to %s, want %s", got, want)
			}
			if names := dropped(); !tc.moves && len(names) > 0 {
				t.Errorf("the kernel is told to drop %v, where a program can be working", names)
			}
		})
	}
}

// A peer removes the directory and makes another at the name, which this mount
// has from a listing only. Which one has the name is not known then, and the
// event of the new one's rename moves the inode, also within a second of the
// lookup. A late removal of another directory leaves the number of the one here.
func TestRenameAfterThePathLostItsDirectory(t *testing.T) {
	const earlier, next = 41, 71
	out, old := util.FullPath("/dir/out"), util.FullPath("/dir/old")
	for name, tc := range map[string]struct {
		lookup, removed, renamed uint64
		moves                    bool
	}{
		"the directory at the name removed": {earlier, earlier, next, true},
		"a late removal of another":         {next, 7, earlier, false},
	} {
		t.Run(name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			wfs.inodeToPath.Lookup("/dir", 1, true, false, 0, true)
			inode := wfs.inodeToPath.Lookup(out, 1, true, false, tc.lookup, true)
			seen := time.Unix(0, wfs.inodeToPath.dirStates[inode].fileInodeNs)
			wfs.onEntryInvalidation(meta_cache.EntryInvalidation{Path: out, Deleted: true, WasDirectory: true, Inode: tc.removed, TsNs: seen.UnixNano()})
			wfs.inodeToPath.LookupListed(0, out, 1, true, false, next, 0, 0)
			wfs.onEntryInvalidation(meta_cache.EntryInvalidation{Path: out, RenamedTo: old, WasDirectory: true, Inode: tc.renamed, TsNs: seen.Add(100 * time.Millisecond).UnixNano()})

			want := out
			if tc.moves {
				want = old
			}
			if got, _ := wfs.inodeToPath.GetPath(inode); got != want {
				t.Errorf("the inode leads to %s, want %s", got, want)
			}
		})
	}
}
