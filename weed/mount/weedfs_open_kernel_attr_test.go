package mount

import (
	"context"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	hpb "github.com/seaweedfs/seaweedfs/weed/pb/mount_handover_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const kernelAttrTestFile = util.FullPath("/dir/file")

// kernelAttrTest is a mount holding /dir/file in its metadata cache, as after
// a peer's events, with the notifies it sends to the kernel recorded and a
// clock that only advance moves.
type kernelAttrTest struct {
	t        *testing.T
	wfs      *WFS
	dirInode uint64
	inode    uint64
	version  int64

	mu       sync.Mutex
	now      time.Time
	notifies []kernelAttrNotify
	// duringNotify runs once, inside the next notify: after the mount decided
	// to send it and before the kernel has it. notifyStatus is what it returns.
	duringNotify func()
	notifyStatus fuse.Status
}

type kernelAttrNotify struct {
	inode       uint64
	off, length int64
}

func newKernelAttrTest(t *testing.T) *kernelAttrTest {
	t.Helper()
	k := &kernelAttrTest{t: t, wfs: newInvalidateTestWFS(t), now: time.Unix(1_700_000_000, 0)}
	k.wfs.fuseServer = &fuse.Server{}
	k.wfs.attrValidSec = 1
	k.wfs.kernelAttrNow = func() time.Time {
		k.mu.Lock()
		defer k.mu.Unlock()
		return k.now
	}
	k.wfs.openMtimeCache = make(map[uint64][2]int64)

	old := kernelInodeNotify
	kernelInodeNotify = func(_ *fuse.Server, inode uint64, off, length int64) fuse.Status {
		k.mu.Lock()
		k.notifies = append(k.notifies, kernelAttrNotify{inode: inode, off: off, length: length})
		during, status := k.duringNotify, k.notifyStatus
		k.duringNotify = nil
		k.mu.Unlock()
		if during != nil {
			during()
		}
		return status
	}
	t.Cleanup(func() { kernelInodeNotify = old })

	k.wfs.inodeToPath.MarkChildrenCached(util.FullPath("/"))
	k.dirInode = k.wfs.inodeToPath.Lookup(util.FullPath("/dir"), 1, true, false, 0, true)
	k.wfs.inodeToPath.MarkChildrenCached(util.FullPath("/dir"))
	k.inode = k.wfs.inodeToPath.Lookup(kernelAttrTestFile, 1, false, false, 0, true)
	return k
}

func kernelAttrTestEntry(size uint64, mtime int64, mtimeNs int32) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name:       "file",
		Attributes: &filer_pb.FuseAttributes{FileSize: size, Mtime: mtime, MtimeNs: mtimeNs, Crtime: 1, FileMode: 0o644},
	}
}

// advance moves the mount's clock.
func (k *kernelAttrTest) advance(d time.Duration) {
	k.mu.Lock()
	k.now = k.now.Add(d)
	k.mu.Unlock()
}

// expire moves the clock past the time the kernel may trust a reply sent now.
func (k *kernelAttrTest) expire() {
	k.advance(k.wfs.kernelAttrLifetime() + time.Nanosecond)
}

// store puts a version of the file in the metadata cache without running the
// invalidation worker: the state an open finds after the subscription applied
// a peer's event and before the worker got to it.
func (k *kernelAttrTest) store(size uint64, mtime int64, mtimeNs int32) {
	k.t.Helper()
	k.version++
	entry := filer.FromPbEntry("/dir", kernelAttrTestEntry(size, mtime, mtimeNs))
	if err := k.wfs.metaCache.InsertEntry(context.Background(), entry, k.version); err != nil {
		k.t.Fatalf("store entry: %v", err)
	}
}

// getAttr answers a GETATTR, an attribute reply for the file's node id.
func (k *kernelAttrTest) getAttr() fuse.Attr {
	k.t.Helper()
	out := &fuse.AttrOut{}
	if status := k.wfs.GetAttr(nil, &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: k.inode}}, out); status != fuse.OK {
		k.t.Fatalf("GetAttr: %v", status)
	}
	return out.Attr
}

// open answers an OPEN and releases the handle, returning the reply's flags.
func (k *kernelAttrTest) open(flags uint32) uint32 {
	k.t.Helper()
	if !openMayNotifyKernel(runtime.GOOS) {
		k.t.Skip("an open notifies the kernel on Linux only")
	}
	out := &fuse.OpenOut{}
	if status := k.wfs.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: k.inode}, Flags: flags}, out); status != fuse.OK {
		k.t.Fatalf("Open: %v", status)
	}
	k.wfs.ReleaseHandle(FileHandleId(out.Fh))
	return out.OpenFlags
}

// keepOpen answers an OPEN whose handle stays open until the test ends.
func (k *kernelAttrTest) keepOpen(flags uint32) *FileHandle {
	k.t.Helper()
	if !openMayNotifyKernel(runtime.GOOS) {
		k.t.Skip("an open notifies the kernel on Linux only")
	}
	out := &fuse.OpenOut{}
	if status := k.wfs.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: k.inode}, Flags: flags}, out); status != fuse.OK {
		k.t.Fatalf("Open: %v", status)
	}
	k.t.Cleanup(func() { k.wfs.ReleaseHandle(FileHandleId(out.Fh)) })
	return k.wfs.GetHandle(FileHandleId(out.Fh))
}

// fileNotifies takes the notifies sent for the file's node id so far.
func (k *kernelAttrTest) fileNotifies() []kernelAttrNotify {
	k.mu.Lock()
	defer k.mu.Unlock()
	var sent []kernelAttrNotify
	for _, n := range k.notifies {
		if n.inode == k.inode {
			sent = append(sent, n)
		}
	}
	k.notifies = nil
	return sent
}

// wantAttrNotify fails unless exactly one notify was sent for the file since
// the last check, for its attributes only.
func (k *kernelAttrTest) wantAttrNotify(when string) {
	k.t.Helper()
	sent := k.fileNotifies()
	if len(sent) != 1 || sent[0].off != -1 {
		k.t.Fatalf("%s: notifies %+v, want one with offset -1", when, sent)
	}
}

func (k *kernelAttrTest) wantNoNotify(when string) {
	k.t.Helper()
	if sent := k.fileNotifies(); len(sent) != 0 {
		k.t.Fatalf("%s: notifies %+v, want none", when, sent)
	}
}

// OPEN carries no attributes. When the entry an open serves is not the one the
// kernel last got attributes for, the kernel reads its bytes under the other
// entry's size unless told to ask again.
func TestOpenInvalidatesKernelAttrOfChangedEntry(t *testing.T) {
	for _, tc := range []struct {
		name    string
		size    uint64
		mtime   int64
		mtimeNs int32
	}{
		{name: "longer", size: 200, mtime: 1001},
		{name: "shorter", size: 50, mtime: 1001},
		{name: "size only", size: 200, mtime: 1000},
		{name: "mtime only", size: 100, mtime: 1001},
		{name: "mtime nanoseconds only", size: 100, mtime: 1000, mtimeNs: 1},
	} {
		for how, flags := range map[string]uint32{"read": syscall.O_RDONLY, "write": syscall.O_WRONLY, "read and write": syscall.O_RDWR} {
			t.Run(tc.name+"/"+how, func(t *testing.T) {
				k := newKernelAttrTest(t)
				k.store(100, 1000, 0)
				if attr := k.getAttr(); attr.Size != 100 {
					t.Fatalf("attribute reply size %d, want 100", attr.Size)
				}
				k.wantNoNotify("attribute reply")

				k.store(tc.size, tc.mtime, tc.mtimeNs)
				k.open(flags)
				k.wantAttrNotify("open of the changed entry")
			})
		}
	}
}

// The common case costs nothing: an open that serves the entry the kernel just
// got attributes for, from a GETATTR or a LOOKUP, leaves them alone.
func TestOpenAfterMatchingAttrReplyIsQuiet(t *testing.T) {
	t.Run("getattr", func(t *testing.T) {
		k := newKernelAttrTest(t)
		k.store(100, 1000, 5)
		k.getAttr()
		k.open(syscall.O_RDONLY)
		k.open(syscall.O_RDONLY)
		k.wantNoNotify("opens after a matching GETATTR")
	})
	t.Run("lookup", func(t *testing.T) {
		k := newKernelAttrTest(t)
		k.store(100, 1000, 5)
		out := &fuse.EntryOut{}
		if status := k.wfs.Lookup(nil, &fuse.InHeader{NodeId: k.dirInode}, "file", out); status != fuse.OK {
			t.Fatalf("Lookup: %v", status)
		}
		if out.NodeId != k.inode || out.Attr.Size != 100 {
			t.Fatalf("lookup reply node %d size %d, want node %d size 100", out.NodeId, out.Attr.Size, k.inode)
		}
		k.open(syscall.O_RDONLY)
		k.wantNoNotify("open after a matching LOOKUP")
	})
}

// The reply to the GETATTR the invalidation causes is recorded again, so the
// following opens of the unchanged entry are quiet.
func TestAttrReplyAfterInvalidationQuietsNextOpen(t *testing.T) {
	k := newKernelAttrTest(t)
	k.store(100, 1000, 0)
	k.getAttr()
	k.store(200, 1001, 0)
	k.open(syscall.O_RDONLY)
	k.wantAttrNotify("open of the changed entry")

	// The kernel trusts nothing until it has asked: there is nothing to drop.
	k.open(syscall.O_RDONLY)
	k.wantNoNotify("second open before any attribute reply")

	if attr := k.getAttr(); attr.Size != 200 {
		t.Fatalf("attribute reply size %d, want 200", attr.Size)
	}
	k.open(syscall.O_RDONLY)
	k.open(syscall.O_RDONLY)
	k.wantNoNotify("opens after the new attribute reply")
}

// A node id with no record has no reply the kernel still trusts: the kernel
// asks by itself, and neither an open nor a peer's event has to tell it.
func TestOpenWithoutAttrRecordIsQuiet(t *testing.T) {
	t.Run("no reply yet", func(t *testing.T) {
		k := newKernelAttrTest(t)
		k.store(100, 1000, 0)
		k.open(syscall.O_RDONLY)
		k.open(syscall.O_RDONLY)
		k.wantNoNotify("opens with no record")
	})
	t.Run("forgotten", func(t *testing.T) {
		k := newKernelAttrTest(t)
		k.store(100, 1000, 0)
		k.getAttr()
		recorded := func() bool {
			k.wfs.openMtimeMu.Lock()
			defer k.wfs.openMtimeMu.Unlock()
			_, found := k.wfs.kernelAttrs[k.inode]
			return found
		}
		if !recorded() {
			t.Fatal("attribute reply left no record")
		}
		k.wfs.Forget(k.inode, 2)
		if recorded() {
			t.Fatal("record survived the forget of its node id")
		}
	})
	t.Run("peer event", func(t *testing.T) {
		k := newKernelAttrTest(t)
		k.store(100, 1000, 0)
		k.apply(kernelAttrTestEvent(200, 1001, time.Now().UnixNano(), 2))
		k.wantNoNotify("peer event for a file with no record")
	})
}

// A record older than attrValidSec and the margin counts as absent: the kernel
// stopped trusting those attributes, whatever they were.
func TestExpiredAttrRecordCountsAsAbsent(t *testing.T) {
	for _, tc := range []struct {
		name   string
		age    time.Duration
		notify bool
	}{
		{name: "within attrValidSec", age: time.Second, notify: true},
		{name: "within the margin", age: time.Second + kernelAttrMargin, notify: true},
		{name: "past the margin", age: time.Second + kernelAttrMargin + time.Nanosecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k := newKernelAttrTest(t)
			k.store(100, 1000, 0)
			k.getAttr()
			k.store(200, 1001, 0)
			k.advance(tc.age)
			k.open(syscall.O_RDONLY)
			if tc.notify {
				k.wantAttrNotify("open of the changed entry")
			} else {
				k.wantNoNotify("open of the changed entry")
			}
		})
	}
	t.Run("mixed", func(t *testing.T) {
		k := newKernelAttrTest(t)
		k.store(100, 1000, 0)
		k.getAttr()
		k.store(200, 1001, 0)
		k.getAttr()
		k.expire()
		k.open(syscall.O_RDONLY)
		k.wantNoNotify("open after two differing replies expired")
	})
	t.Run("a reply renews it", func(t *testing.T) {
		k := newKernelAttrTest(t)
		k.store(100, 1000, 0)
		k.getAttr()
		k.advance(time.Second)
		k.getAttr()
		k.store(200, 1001, 0)
		k.advance(time.Second + kernelAttrMargin)
		k.open(syscall.O_RDONLY)
		k.wantAttrNotify("open within attrValidSec of the second reply")
	})
	// The expired reply was applied or dropped long ago: it does not make
	// the record of a differing one mixed.
	t.Run("differing reply after expiry", func(t *testing.T) {
		k := newKernelAttrTest(t)
		k.store(100, 1000, 0)
		k.getAttr()
		k.expire()
		k.store(200, 1001, 0)
		k.getAttr()
		k.open(syscall.O_RDONLY)
		k.wantNoNotify("open after the only reply the kernel trusts")
	})
	t.Run("peer event", func(t *testing.T) {
		k := newKernelAttrTest(t)
		k.store(100, 1000, 0)
		k.getAttr()
		k.expire()
		k.apply(kernelAttrTestEvent(200, 1001, time.Now().UnixNano(), 2))
		k.wantNoNotify("peer event after the record expired")
	})
}

// A change through this mount leaves the kernel's attributes to the kernel,
// which may keep them: an open refreshes until a reply or their expiry.
func TestOpenAfterLocalChangeInvalidates(t *testing.T) {
	t.Run("changed through this mount", func(t *testing.T) {
		k := newKernelAttrTest(t)
		k.store(100, 1000, 0)
		k.getAttr()
		k.wfs.invalidateOpenMtimeCache(k.inode)
		k.open(syscall.O_RDONLY)
		k.wantAttrNotify("open after a local change")
		k.open(syscall.O_RDONLY)
		k.wantNoNotify("second open after a local change")
	})
	t.Run("reply since", func(t *testing.T) {
		k := newKernelAttrTest(t)
		k.store(100, 1000, 0)
		k.getAttr()
		k.wfs.invalidateOpenMtimeCache(k.inode)
		k.store(200, 1001, 0)
		k.getAttr()
		k.open(syscall.O_RDONLY)
		k.wantNoNotify("open after the reply that followed a local change")
	})
	t.Run("expired", func(t *testing.T) {
		k := newKernelAttrTest(t)
		k.store(100, 1000, 0)
		k.getAttr()
		k.wfs.invalidateOpenMtimeCache(k.inode)
		k.expire()
		k.open(syscall.O_RDONLY)
		k.wantNoNotify("open after the attributes a local change left expired")
	})
	t.Run("no record", func(t *testing.T) {
		k := newKernelAttrTest(t)
		k.store(100, 1000, 0)
		k.wfs.invalidateOpenMtimeCache(k.inode)
		k.open(syscall.O_RDONLY)
		k.wantNoNotify("open after a local change with no reply before it")
	})
}

var kernelAttrTestReply = &fuse.Attr{Mode: syscall.S_IFREG | 0o644, Size: 1}

// fillKernelAttrs sends attribute replies for other node ids until the record
// is full, and returns the next unused one.
func (k *kernelAttrTest) fillKernelAttrs() uint64 {
	k.t.Helper()
	inode := uint64(1 << 40)
	for k.kernelAttrCount() < kernelAttrsMaxSize {
		k.wfs.noteKernelAttr(inode, kernelAttrTestReply)
		inode++
	}
	return inode
}

func (k *kernelAttrTest) kernelAttrCount() int {
	k.wfs.openMtimeMu.Lock()
	defer k.wfs.openMtimeMu.Unlock()
	return len(k.wfs.kernelAttrs)
}

// A full record gives up a reply the kernel still trusts, which may be this
// file's: for attrValidSec and the margin an open without a record refreshes.
func TestOpenAfterEvictionOfValidAttrRecord(t *testing.T) {
	k := newKernelAttrTest(t)
	k.store(100, 1000, 0)
	next := k.fillKernelAttrs()
	k.open(syscall.O_RDONLY)
	k.wantNoNotify("open with no record while the record of others is full")

	k.wfs.noteKernelAttr(next, kernelAttrTestReply)
	if count := k.kernelAttrCount(); count != kernelAttrsMaxSize {
		t.Fatalf("record holds %d entries, want %d", count, kernelAttrsMaxSize)
	}
	k.open(syscall.O_RDONLY)
	k.wantAttrNotify("open with no record after the eviction of a valid one")
	k.advance(time.Second + kernelAttrMargin)
	k.open(syscall.O_RDONLY)
	k.wantAttrNotify("open with no record at the end of the window")

	k.advance(time.Nanosecond)
	k.open(syscall.O_RDONLY)
	k.wantNoNotify("open with no record after the window")
}

// An open whose own record is there is judged by it, eviction or not.
func TestOpenWithAttrRecordAfterEvictionIsQuiet(t *testing.T) {
	k := newKernelAttrTest(t)
	k.store(100, 1000, 0)
	k.fillKernelAttrs()
	k.getAttr()
	if evictedAt := k.wfs.kernelAttrsEvictedAt; !evictedAt.Equal(k.now) {
		t.Fatalf("eviction remembered at %v, want %v", evictedAt, k.now)
	}
	k.open(syscall.O_RDONLY)
	k.wantNoNotify("open with a matching record after an eviction")
}

// A mount that took over from another has no record of what that one sent
// and the kernel still trusts: the same as an eviction.
func TestOpenAfterHandoverImportInvalidates(t *testing.T) {
	k := newKernelAttrTest(t)
	k.store(100, 1000, 0)
	k.wfs.importOverlays(&handoverImport{identity: &hpb.Identity{}})
	k.open(syscall.O_RDONLY)
	k.wantAttrNotify("open with no record after a handover")
	k.expire()
	k.open(syscall.O_RDONLY)
	k.wantNoNotify("open with no record after the window")
}

// The kernel applies the first reply to arrive and drops one it had asked for
// before that. Once two replies differed, the last one recorded need not be
// the one the kernel holds, so matching it is not enough.
func TestOpenAfterDifferingAttrRepliesInvalidates(t *testing.T) {
	k := newKernelAttrTest(t)
	k.store(100, 1000, 0)
	k.getAttr()
	k.store(200, 1001, 0)
	k.getAttr()
	k.open(syscall.O_RDONLY)
	k.wantAttrNotify("open after two differing replies")

	k.getAttr()
	k.open(syscall.O_RDONLY)
	k.wantNoNotify("open after the replies agree again")
}

// The attribute refresh does not touch what decides FOPEN_KEEP_CACHE.
func TestOpenKeepCacheUnchangedByAttrRefresh(t *testing.T) {
	k := newKernelAttrTest(t)
	k.store(100, 1000, 0)
	k.getAttr()
	if flags := k.open(syscall.O_RDONLY); flags&fuse.FOPEN_KEEP_CACHE != 0 {
		t.Error("first open set FOPEN_KEEP_CACHE")
	}
	if flags := k.open(syscall.O_RDONLY); flags&fuse.FOPEN_KEEP_CACHE == 0 {
		t.Error("second open of the same mtime did not set FOPEN_KEEP_CACHE")
	}
	k.wantNoNotify("opens of the unchanged entry")

	k.store(200, 1001, 0)
	if flags := k.open(syscall.O_RDONLY); flags&fuse.FOPEN_KEEP_CACHE != 0 {
		t.Error("open after an mtime change set FOPEN_KEEP_CACHE")
	}
	k.wantAttrNotify("open of the changed entry")
	if flags := k.open(syscall.O_RDONLY); flags&fuse.FOPEN_KEEP_CACHE == 0 {
		t.Error("open after the invalidating one did not set FOPEN_KEEP_CACHE")
	}
}

// An open for writing refreshes where an open for reading does, and nowhere else.
// None does with writeback caching, where the kernel keeps its own size for a
// regular file.
func TestOpenLeavesKernelAttrAlone(t *testing.T) {
	t.Run("write open", func(t *testing.T) {
		k := newKernelAttrTest(t)
		k.store(100, 1000, 0)
		k.open(syscall.O_WRONLY)
		k.wantNoNotify("write open with no record")
		k.getAttr()
		k.open(syscall.O_WRONLY)
		k.open(syscall.O_RDWR)
		k.wantNoNotify("write opens after a matching GETATTR")
		k.wfs.invalidateOpenMtimeCache(k.inode)
		k.open(syscall.O_WRONLY)
		k.wantAttrNotify("write open after a local change")
		k.open(syscall.O_WRONLY)
		k.wantNoNotify("second write open after a local change")
	})
	t.Run("writeback cache", func(t *testing.T) {
		k := newKernelAttrTest(t)
		k.wfs.option.WritebackCache = true
		k.store(100, 1000, 0)
		k.getAttr()
		k.store(200, 1001, 0)
		k.open(syscall.O_RDONLY)
		k.wantNoNotify("open with writeback caching")
	})
}

// The kernel is also told of a change to a file that a program here holds open, when
// the open comes before the event has done that.
func TestOpenOfAnOpenFileInvalidatesKernelAttr(t *testing.T) {
	for how, flags := range map[string]uint32{"read": syscall.O_RDONLY, "write": syscall.O_WRONLY, "read and write": syscall.O_RDWR} {
		t.Run(how, func(t *testing.T) {
			k := newKernelAttrTest(t)
			k.store(4096, 1000, 0) // whole pages: none is dropped as the file grows
			fh := k.keepOpen(flags)
			k.getAttr()
			k.open(flags)
			k.wantNoNotify("open after a matching GETATTR")
			k.version++
			fh.installAckedEntry(kernelAttrTestEntry(8192, 1001, 0), k.version, 0)
			k.open(flags)
			k.wantAttrNotify("open that finds another entry")
			k.open(flags)
			k.wantNoNotify("open after the notify")
		})
	}
}

// No open waits for the flush of another program, which has the handle's lock: the
// kernel is told to ask, unless it does so by itself.
func TestOpenDuringAFlushDoesNotWait(t *testing.T) {
	for how, flags := range map[string]uint32{"read": syscall.O_RDONLY, "write": syscall.O_WRONLY, "read and write": syscall.O_RDWR} {
		for _, late := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, late replies %v", how, late), func(t *testing.T) {
				k := newKernelAttrTest(t)
				k.wfs.lateAttrReplies = late
				k.store(100, 1000, 0)
				fh := k.keepOpen(syscall.O_RDWR)
				k.getAttr()
				flush := k.wfs.fhLockTable.AcquireLock("flush", fh.fh, util.ExclusiveLock)
				endFlush := sync.OnceFunc(func() { k.wfs.fhLockTable.ReleaseLock(fh.fh, flush) })
				defer endFlush() // before the cleanup of keepOpen, which takes the lock
				open := func() {
					t.Helper()
					opened := make(chan struct{})
					go func() {
						defer close(opened)
						k.open(flags)
					}()
					select {
					case <-opened:
					case <-time.After(10 * time.Second):
						endFlush()
						<-opened
						t.Fatal("the open waits for the flush")
					}
				}
				open()
				k.wantAttrNotify("open during the flush")
				open()
				if late {
					k.wantAttrNotify("open that a reply from before the notify may follow")
				} else {
					k.wantNoNotify("open when the kernel trusts no reply")
				}
				endFlush()
				if late {
					k.expire()
				}
				k.getAttr()
				k.open(flags)
				k.wantNoNotify("open after the flush")
			})
		}
	}
}

func kernelAttrTestEvent(size uint64, mtime int64, tsNs int64, signatures ...int32) *filer_pb.SubscribeMetadataResponse {
	return &filer_pb.SubscribeMetadataResponse{
		Directory: "/dir",
		TsNs:      tsNs,
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "file"},
			NewEntry:      kernelAttrTestEntry(size, mtime, 0),
			NewParentPath: "/dir",
			Signatures:    signatures,
		},
	}
}

func (k *kernelAttrTest) apply(event *filer_pb.SubscribeMetadataResponse) {
	k.t.Helper()
	if err := k.wfs.metaCache.ApplyMetadataResponse(context.Background(), event, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
		k.t.Fatalf("apply event: %v", err)
	}
	k.wfs.metaCache.WaitForEntryInvalidations()
}

// A peer's change to a file no handle holds also drops the kernel's
// attributes from the invalidation worker, so a stat shows it at once.
func TestPeerEventInvalidatesKernelAttr(t *testing.T) {
	const peer = 2
	t.Run("changed", func(t *testing.T) {
		k := newKernelAttrTest(t)
		k.store(100, 1000, 0)
		k.getAttr()
		k.apply(kernelAttrTestEvent(200, 1001, time.Now().UnixNano(), peer))
		k.wantAttrNotify("peer event")

		if attr := k.getAttr(); attr.Size != 200 {
			t.Fatalf("attribute reply size %d, want 200", attr.Size)
		}
		k.open(syscall.O_RDONLY)
		k.wantNoNotify("open after the reply that followed the event")
	})
	t.Run("already replied", func(t *testing.T) {
		k := newKernelAttrTest(t)
		k.store(200, 1001, 0)
		k.getAttr()
		k.apply(kernelAttrTestEvent(200, 1001, time.Now().UnixNano(), peer))
		k.wantNoNotify("peer event the kernel has the attributes of")
	})
	t.Run("own event", func(t *testing.T) {
		k := newKernelAttrTest(t)
		k.store(100, 1000, 0)
		k.getAttr()
		k.apply(kernelAttrTestEvent(200, 1001, time.Now().UnixNano(), k.wfs.signature))
		k.wantNoNotify("this mount's own event")
	})
	t.Run("open handle", func(t *testing.T) {
		k := newKernelAttrTest(t)
		k.store(100, 1000, 0)
		k.getAttr()
		out := &fuse.OpenOut{}
		if status := k.wfs.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: k.inode}, Flags: syscall.O_RDONLY}, out); status != fuse.OK {
			t.Fatalf("Open: %v", status)
		}
		defer k.wfs.ReleaseHandle(FileHandleId(out.Fh))
		k.apply(kernelAttrTestEvent(100, 1001, time.Now().UnixNano(), peer))
		k.wantAttrNotify("peer event for a file with an open handle")
	})
}

// With writeback caching the kernel keeps the size and the times it has for an inode, and
// takes those of a peer's change only with a new one: the names of the file are dropped, or
// those of an open file once it is closed.
func TestPeerEventRenewsKernelInodeUnderWriteback(t *testing.T) {
	const peer = 2
	names := []string{"file", "link"}
	setup := func(t *testing.T, writeback bool) (k *kernelAttrTest, wantDropped func(when string, want []string)) {
		k = newKernelAttrTest(t)
		k.wfs.option.WritebackCache = writeback
		k.wfs.inodeToPath.AddPath(k.inode, "/dir/link")
		k.store(100, 1000, 0)
		dropped := recordKernelDrops(t, k.wfs)
		seen := 0
		return k, func(when string, want []string) {
			t.Helper()
			for end := time.Now().Add(5 * time.Second); len(dropped()) < seen+len(want) && time.Now().Before(end); {
				time.Sleep(time.Millisecond)
			}
			got := dropped()[seen:]
			seen += len(got)
			slices.Sort(got)
			if !slices.Equal(got, want) {
				t.Fatalf("%s: kernel lookups dropped %v, want %v", when, got, want)
			}
		}
	}
	open := func(k *kernelAttrTest) *FileHandle {
		out := &fuse.OpenOut{}
		if status := k.wfs.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: k.inode}, Flags: syscall.O_RDONLY}, out); status != fuse.OK {
			t.Fatalf("Open: %v", status)
		}
		return k.wfs.GetHandle(FileHandleId(out.Fh))
	}
	t.Run("closed", func(t *testing.T) {
		k, wantDropped := setup(t, true)
		k.apply(kernelAttrTestEvent(200, 1001, time.Now().UnixNano(), peer))
		wantDropped("peer event", names)
	})
	t.Run("open", func(t *testing.T) {
		k, wantDropped := setup(t, true)
		fh := open(k)
		k.apply(kernelAttrTestEvent(200, 1001, time.Now().UnixNano(), peer))
		wantDropped("peer event for an open file", nil)
		k.wfs.ReleaseHandle(fh.fh)
		wantDropped("close", names)
		k.wfs.ReleaseHandle(open(k).fh)
		wantDropped("open and close since", nil)
	})
	t.Run("closed with its flush to come", func(t *testing.T) {
		k, wantDropped := setup(t, true)
		k.wfs.asyncFlushCh = make(chan *asyncFlushItem, 1)
		fh := open(k)
		fh.asyncFlushPending.Store(true)
		k.wfs.ReleaseHandle(fh.fh)
		k.apply(kernelAttrTestEvent(200, 1001, time.Now().UnixNano(), peer))
		wantDropped("peer event before the flush", nil)
		k.wfs.processAsyncFlushItem(<-k.wfs.asyncFlushCh)
		wantDropped("flush", names)
	})
	t.Run("opened again", func(t *testing.T) {
		k, wantDropped := setup(t, true)
		fh := open(k)
		k.wfs.renewKernelInode(k.inode, kernelAttrTestFile) // the end of an earlier handle
		wantDropped("close of an earlier handle", nil)
		k.wfs.ReleaseHandle(fh.fh)
		wantDropped("close", names)
	})
	t.Run("forgotten by the kernel and looked up since", func(t *testing.T) {
		k, wantDropped := setup(t, true)
		fh := open(k)
		k.apply(kernelAttrTestEvent(200, 1001, time.Now().UnixNano(), peer))
		k.wfs.Forget(k.inode, 2)
		k.wfs.inodeToPath.Lookup(kernelAttrTestFile, 1, false, false, k.inode+1, true)
		k.wfs.ReleaseHandle(fh.fh)
		wantDropped("close", []string{"file"})
	})
	t.Run("own event", func(t *testing.T) {
		k, wantDropped := setup(t, true)
		fh := open(k)
		k.apply(kernelAttrTestEvent(200, 1001, time.Now().UnixNano(), k.wfs.signature))
		k.wfs.ReleaseHandle(fh.fh)
		wantDropped("own event", nil)
	})
	t.Run("no writeback caching", func(t *testing.T) {
		k, wantDropped := setup(t, false)
		k.apply(kernelAttrTestEvent(200, 1001, time.Now().UnixNano(), peer))
		fh := open(k)
		k.apply(kernelAttrTestEvent(300, 1002, time.Now().UnixNano(), peer))
		k.wfs.ReleaseHandle(fh.fh)
		wantDropped("peer events", nil)
	})
}

func TestKernelAttrRecordIsBounded(t *testing.T) {
	wfs := &WFS{fhMap: NewFileHandleToInode()}
	attr := &fuse.Attr{Mode: syscall.S_IFREG | 0o644, Size: 1}
	for inode := uint64(1); inode <= kernelAttrsMaxSize+100; inode++ {
		wfs.noteKernelAttr(inode, attr)
	}
	if size := len(wfs.kernelAttrs); size > kernelAttrsMaxSize {
		t.Errorf("record holds %d entries, more than %d", size, kernelAttrsMaxSize)
	}
	wfs.noteKernelAttr(1<<40, &fuse.Attr{Mode: syscall.S_IFDIR | 0o755})
	if _, found := wfs.kernelAttrs[1<<40]; found {
		t.Error("recorded a directory")
	}
}

// A full record drops what expired before it gives up a reply the kernel
// still trusts, and only the latter counts as an eviction.
func TestKernelAttrRecordEvictsExpiredFirst(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	wfs := &WFS{fhMap: NewFileHandleToInode(), attrValidSec: 1, kernelAttrNow: func() time.Time { return now }}
	const half = kernelAttrsMaxSize / 2
	inode := uint64(0)
	note := func(count int) (first, last uint64) {
		first = inode + 1
		for i := 0; i < count; i++ {
			inode++
			wfs.noteKernelAttr(inode, kernelAttrTestReply)
		}
		return first, inode
	}
	held := func(first, last uint64) (count int) {
		for i := first; i <= last; i++ {
			if _, found := wfs.kernelAttrs[i]; found {
				count++
			}
		}
		return count
	}

	oldFirst, oldLast := note(half)
	now = now.Add(wfs.kernelAttrLifetime() + time.Nanosecond)
	validFirst, validLast := note(half)
	if size := len(wfs.kernelAttrs); size != kernelAttrsMaxSize {
		t.Fatalf("record holds %d entries, want it full at %d", size, kernelAttrsMaxSize)
	}

	note(1)
	if count := held(oldFirst, oldLast); count != 0 {
		t.Errorf("%d expired records left in a full record", count)
	}
	if count := held(validFirst, validLast); count != half {
		t.Errorf("%d of %d valid records left while expired ones could go", count, half)
	}
	if !wfs.kernelAttrsEvictedAt.IsZero() {
		t.Error("dropping expired records counted as the eviction of a valid one")
	}

	// Nothing is expired now: the next one in costs the oldest valid record.
	note(half - 1)
	if size := len(wfs.kernelAttrs); size != kernelAttrsMaxSize || !wfs.kernelAttrsEvictedAt.IsZero() {
		t.Fatalf("record holds %d entries, evicted at %v, want it full with no eviction", size, wfs.kernelAttrsEvictedAt)
	}
	now = now.Add(time.Millisecond)
	note(1)
	if size := len(wfs.kernelAttrs); size != kernelAttrsMaxSize {
		t.Errorf("record holds %d entries, want %d", size, kernelAttrsMaxSize)
	}
	if !wfs.kernelAttrsEvictedAt.Equal(now) {
		t.Errorf("eviction of a valid record remembered at %v, want %v", wfs.kernelAttrsEvictedAt, now)
	}
	if held(validFirst, validFirst) != 0 || held(validFirst+1, inode) != kernelAttrsMaxSize {
		t.Error("the record evicted is not the oldest valid one")
	}

	// Once they expire they go first again, all of them.
	evictedAt := wfs.kernelAttrsEvictedAt
	now = now.Add(wfs.kernelAttrLifetime() + time.Nanosecond)
	_, last := note(1)
	if size := len(wfs.kernelAttrs); size != 1 || held(last, last) != 1 {
		t.Errorf("record holds %d entries after all others expired, want the new one only", size)
	}
	if !wfs.kernelAttrsEvictedAt.Equal(evictedAt) {
		t.Error("dropping expired records counted as the eviction of a valid one")
	}
}

// A full record gives up the reply sent first. A renewed record counts from its
// last reply: the ones sent between its two replies go before it does.
func TestKernelAttrRecordEvictsOldestReply(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	wfs := &WFS{fhMap: NewFileHandleToInode(), attrValidSec: 1, kernelAttrNow: func() time.Time { return now }}
	note := func(inode uint64) {
		now = now.Add(time.Microsecond)
		wfs.noteKernelAttr(inode, kernelAttrTestReply)
	}
	held := func(inode uint64) bool {
		_, found := wfs.kernelAttrs[inode]
		return found
	}
	const size = uint64(kernelAttrsMaxSize)
	for inode := uint64(1); inode <= size; inode++ {
		note(inode)
	}
	note(1)
	if len(wfs.kernelAttrs) != kernelAttrsMaxSize || !wfs.kernelAttrsEvictedAt.IsZero() {
		t.Fatalf("record holds %d entries, evicted at %v, want it full with no eviction", len(wfs.kernelAttrs), wfs.kernelAttrsEvictedAt)
	}

	// Inode 1 came in first and was renewed last: 2 is the oldest now.
	for inode := size + 1; inode < 2*size; inode++ {
		note(inode)
		if oldest := inode - size + 1; held(oldest) || !held(oldest+1) || !held(1) {
			t.Fatalf("reply for inode %d: holds inode %d %t, inode %d %t, the renewed one %t, want only the first gone",
				inode, oldest, held(oldest), oldest+1, held(oldest+1), held(1))
		}
		if !wfs.kernelAttrsEvictedAt.Equal(now) {
			t.Fatalf("eviction for inode %d remembered at %v, want %v", inode, wfs.kernelAttrsEvictedAt, now)
		}
	}
	// Every reply sent before the renewal is gone: the renewed one is next.
	note(2 * size)
	if held(1) || !held(size+1) || len(wfs.kernelAttrs) != kernelAttrsMaxSize {
		t.Errorf("holds the renewed inode %t, the one after it %t, %d entries, want the renewed one gone", held(1), held(size+1), len(wfs.kernelAttrs))
	}
}

// Every way a record goes takes it out of the order as well, and a renewal
// moves it to the back without adding it again.
func TestKernelAttrOrderFollowsRecords(t *testing.T) {
	k := newKernelAttrTest(t)
	same := kernelAttr{size: kernelAttrTestReply.Size}
	want := func(when string, inodes ...uint64) {
		t.Helper()
		k.wfs.openMtimeMu.Lock()
		defer k.wfs.openMtimeMu.Unlock()
		var ordered []uint64
		for element := k.wfs.kernelAttrOrder.Front(); element != nil; element = element.Next() {
			record := element.Value.(*kernelAttrRecord)
			if k.wfs.kernelAttrs[record.inode] != element {
				t.Fatalf("%s: inode %d is in the order and not in the record", when, record.inode)
			}
			ordered = append(ordered, record.inode)
		}
		if fmt.Sprint(ordered) != fmt.Sprint(inodes) || len(k.wfs.kernelAttrs) != len(inodes) {
			t.Fatalf("%s: order %v with %d records, want %v", when, ordered, len(k.wfs.kernelAttrs), inodes)
		}
	}
	for inode := uint64(101); inode <= 105; inode++ {
		k.wfs.noteKernelAttr(inode, kernelAttrTestReply)
		k.advance(time.Millisecond)
	}
	want("five replies", 101, 102, 103, 104, 105)
	k.wfs.noteKernelAttr(102, kernelAttrTestReply)
	want("a renewal", 101, 103, 104, 105, 102)
	k.wfs.forgetKernelAttr(103)
	want("a forget", 101, 104, 105, 102)
	k.wfs.refreshKernelAttr(104, kernelAttr{size: 2})
	want("a refresh for a changed entry", 101, 105, 102)
	k.wfs.refreshKernelAttr(105, same)
	want("a refresh for the entry replied", 101, 105, 102)

	k.expire()
	k.wfs.refreshKernelAttr(105, same)
	want("a refresh after expiry", 101, 102)
	k.wfs.noteKernelAttr(101, kernelAttrTestReply)
	want("a reply after expiry", 102, 101)
}

// refusingFiler refuses to store an entry, with a status nothing retries.
type refusingFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
}

func (refusingFiler) CreateEntry(context.Context, *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	return nil, status.Error(codes.PermissionDenied, "refused")
}

func (refusingFiler) UpdateEntry(context.Context, *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	return nil, status.Error(codes.PermissionDenied, "refused")
}

// A SetAttr that fails after its reply was recorded leaves the kernel with the
// attributes it had, and the record matching the entry the handle holds.
func TestOpenAfterFailedSetAttrInvalidates(t *testing.T) {
	k := newKernelAttrTest(t)
	startFakeFiler(t, k.wfs, refusingFiler{})
	k.store(100, 1000, 0)
	k.getAttr()
	held := &fuse.OpenOut{}
	if code := k.wfs.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: k.inode}, Flags: syscall.O_RDWR}, held); code != fuse.OK {
		t.Fatalf("Open: %v", code)
	}
	defer k.wfs.ReleaseHandle(FileHandleId(held.Fh))

	in := &fuse.SetAttrIn{}
	in.NodeId, in.Valid, in.Size = k.inode, fuse.FATTR_SIZE, 50
	if code := k.wfs.SetAttr(nil, in, &fuse.AttrOut{}); code == fuse.OK {
		t.Fatal("SetAttr succeeded with a filer that refuses the entry")
	}
	k.wantNoNotify("failed SetAttr")
	k.open(syscall.O_RDONLY)
	k.wantAttrNotify("open after a failed SetAttr")
}

// resizeFiler answers the flush of a resized handle. during runs first, with
// the entry the flush sends: the SetAttr that flushes has yet to return.
type resizeFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	during func(flushed *filer_pb.Entry)
	refuse bool
}

func (f *resizeFiler) CreateEntry(_ context.Context, r *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	if f.during != nil {
		f.during(r.Entry)
	}
	if f.refuse {
		return nil, status.Error(codes.PermissionDenied, "refused")
	}
	return &filer_pb.CreateEntryResponse{}, nil
}

// A SetAttr that resizes an open file records its reply, then flushes the size
// after the handle's locks. The kernel has the reply only once SetAttr returns:
// an open that serves the new size before that must not take it for sent.
func TestOpenDuringResizingSetAttrInvalidates(t *testing.T) {
	for _, tc := range []struct {
		name         string
		open, refuse bool
	}{
		{name: "open during the flush", open: true},
		{name: "open during a refused flush", open: true, refuse: true},
		{name: "no open meanwhile"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k := newKernelAttrTest(t)
			fake := &resizeFiler{refuse: tc.refuse}
			if tc.open {
				// What an open does that read the handle's entry before the
				// flush took the handle's lock, and compares it now.
				fake.during = func(flushed *filer_pb.Entry) {
					k.wfs.refreshKernelAttr(k.inode, kernelAttrOf(flushed))
				}
			}
			startFakeFiler(t, k.wfs, fake)
			k.store(100, 1000, 0)
			k.getAttr()
			held := &fuse.OpenOut{}
			if code := k.wfs.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: k.inode}, Flags: syscall.O_RDWR}, held); code != fuse.OK {
				t.Fatalf("Open: %v", code)
			}
			defer k.wfs.ReleaseHandle(FileHandleId(held.Fh))

			in := &fuse.SetAttrIn{}
			in.NodeId, in.Valid, in.Size = k.inode, fuse.FATTR_SIZE, 50
			if code := k.wfs.SetAttr(nil, in, &fuse.AttrOut{}); (code == fuse.OK) == tc.refuse {
				t.Fatalf("SetAttr: %v with a filer that refuses the entry: %t", code, tc.refuse)
			}
			if tc.open {
				k.wantAttrNotify("open before the SetAttr replied")
			}
			if !tc.refuse {
				// The kernel has the reply now, and its record says so.
				k.open(syscall.O_RDONLY)
				k.wantNoNotify("open after the SetAttr replied")
			}
		})
	}
}

// A notify reaches the kernel some time after the mount decided to send it.
// Until then the record stays, as unknown, for what happens meanwhile.
func TestOpenWhileNotifyIsOnItsWay(t *testing.T) {
	changed := func(t *testing.T) *kernelAttrTest {
		k := newKernelAttrTest(t)
		k.store(100, 1000, 0)
		k.getAttr()
		k.store(200, 1001, 0)
		return k
	}
	// The kernel answers the second open under the size it still trusts,
	// unless that open sends a notify of its own.
	for how, flags := range map[string]uint32{"another open": syscall.O_RDONLY, "another open for writing": syscall.O_WRONLY} {
		t.Run(how, func(t *testing.T) {
			k := changed(t)
			k.duringNotify = func() { k.open(flags) }
			k.open(flags)
			if sent := k.fileNotifies(); len(sent) != 2 || sent[0].off != -1 || sent[1].off != -1 {
				t.Fatalf("notifies %+v, want one of each open with offset -1", sent)
			}
			k.open(flags)
			k.wantNoNotify("open after both notifies reached the kernel")
		})
	}
	// The reply may reach the kernel after the notify: its record stays.
	t.Run("attribute reply", func(t *testing.T) {
		k := changed(t)
		k.duringNotify = func() { k.getAttr() }
		k.open(syscall.O_RDONLY)
		k.wantAttrNotify("open of the changed entry")
		k.open(syscall.O_RDONLY)
		k.wantNoNotify("open of the entry replied during the notify")
		k.store(300, 1002, 0)
		k.open(syscall.O_RDONLY)
		k.wantAttrNotify("open after the entry changed again")
	})
	for how, flags := range map[string]uint32{"failed notify": syscall.O_RDONLY, "failed notify of an open for writing": syscall.O_WRONLY} {
		t.Run(how, func(t *testing.T) {
			k := changed(t)
			k.notifyStatus = fuse.EIO
			k.keepOpen(flags)
			k.wantAttrNotify("open of the changed entry")
			k.notifyStatus = fuse.OK
			k.open(flags)
			k.wantAttrNotify("open after a notify that failed")
			k.open(flags)
			k.wantNoNotify("open after the notify reached the kernel")
		})
	}
}

// lookup answers a LOOKUP of the file, an attribute reply for its node id that
// takes a lookup reference.
func (k *kernelAttrTest) lookup() {
	k.t.Helper()
	out := &fuse.EntryOut{}
	if status := k.wfs.Lookup(nil, &fuse.InHeader{NodeId: k.dirInode}, "file", out); status != fuse.OK {
		k.t.Fatalf("Lookup: %v", status)
	}
	if out.NodeId != k.inode {
		k.t.Fatalf("lookup reply node %d, want %d", out.NodeId, k.inode)
	}
}

// readDirPlus answers a READDIRPLUS of the directory, an attribute reply for
// the node id of each entry.
func (k *kernelAttrTest) readDirPlus() {
	k.t.Helper()
	if k.wfs.dhMap == nil {
		k.wfs.dhMap = NewDirectoryHandleToInode()
	}
	dhid, _ := k.wfs.AcquireDirectoryHandle()
	defer k.wfs.ReleaseDirectoryHandle(dhid)
	sink := &plusSink{}
	if status := k.wfs.doReadDirectory(context.Background(), &fuse.ReadIn{
		InHeader: fuse.InHeader{NodeId: k.dirInode},
		Fh:       uint64(dhid),
		Size:     1 << 20,
	}, sink, true); status != fuse.OK {
		k.t.Fatalf("readdirplus: %v", status)
	}
	// "." and "..", then the file.
	if len(sink.inodes) != 3 || sink.inodes[2] != k.inode {
		k.t.Fatalf("readdirplus entries %v, want the file's node id %d last of three", sink.inodes, k.inode)
	}
}

func (k *kernelAttrTest) recorded() bool {
	k.wfs.openMtimeMu.Lock()
	defer k.wfs.openMtimeMu.Unlock()
	return k.wfs.kernelAttrRecordOf(k.inode) != nil
}

// A reply that names a node id the kernel does not have yet creates the inode
// when it arrives, with the attributes it carries. A notify sent before that
// finds no inode and drops nothing: the kernel goes on to trust the reply, so
// the next open has to send the notify again.
func TestNotifyBeforeKernelHasInode(t *testing.T) {
	const peer = 2
	// pending leaves an attribute reply recorded and a peer's change notified
	// to a kernel that has no such inode.
	pending := func(t *testing.T) *kernelAttrTest {
		k := newKernelAttrTest(t)
		k.store(100, 1000, 0)
		k.lookup()
		k.notifyStatus = fuse.ENOENT
		k.apply(kernelAttrTestEvent(200, 1001, time.Now().UnixNano(), peer))
		k.wantAttrNotify("peer event")
		k.notifyStatus = fuse.OK
		return k
	}
	for _, tc := range []struct {
		name  string
		reply func(k *kernelAttrTest)
		event func() *filer_pb.SubscribeMetadataResponse
	}{
		{name: "lookup then update", reply: (*kernelAttrTest).lookup},
		{name: "readdirplus then update", reply: (*kernelAttrTest).readDirPlus},
		// A writer that replaces the file: the event names the tmp file it
		// renamed over it, which this mount never looked up.
		{name: "lookup then rename over it", reply: (*kernelAttrTest).lookup, event: func() *filer_pb.SubscribeMetadataResponse {
			event := kernelAttrTestEvent(200, 1001, time.Now().UnixNano(), peer)
			event.EventNotification.OldEntry = &filer_pb.Entry{Name: "file.tmp"}
			return event
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k := newKernelAttrTest(t)
			k.store(100, 1000, 0)
			tc.reply(k)
			k.wantNoNotify("attribute reply")

			event := kernelAttrTestEvent(200, 1001, time.Now().UnixNano(), peer)
			if tc.event != nil {
				event = tc.event()
			}
			k.notifyStatus = fuse.ENOENT
			k.apply(event)
			k.wantAttrNotify("peer event")

			// The reply has arrived: the kernel sends OPEN for the inode it made.
			k.notifyStatus = fuse.OK
			k.open(syscall.O_RDONLY)
			k.wantAttrNotify("open after a notify the kernel had no inode for")
			k.open(syscall.O_RDONLY)
			k.wantNoNotify("open after the notify reached the inode")
		})
	}
	t.Run("next peer event", func(t *testing.T) {
		k := pending(t)
		k.apply(kernelAttrTestEvent(300, 1002, time.Now().UnixNano(), peer))
		k.wantAttrNotify("peer event after a notify the kernel had no inode for")
		k.open(syscall.O_RDONLY)
		k.wantNoNotify("open after the notify reached the inode")
	})
	t.Run("still no inode", func(t *testing.T) {
		k := pending(t)
		k.notifyStatus = fuse.ENOENT
		k.apply(kernelAttrTestEvent(300, 1002, time.Now().UnixNano(), peer))
		k.wantAttrNotify("second peer event")
		k.notifyStatus = fuse.OK
		k.open(syscall.O_RDONLY)
		k.wantAttrNotify("open after two notifies the kernel had no inode for")
	})
	// The kernel keeps the reply it applies first and drops one it asked for
	// before that: the first reply may still be the one it trusts.
	t.Run("differing reply", func(t *testing.T) {
		for name, reply := range map[string]func(k *kernelAttrTest){
			"after the notify":  func(k *kernelAttrTest) { k.readDirPlus() },
			"during the notify": func(k *kernelAttrTest) {},
		} {
			t.Run(name, func(t *testing.T) {
				k := newKernelAttrTest(t)
				k.store(100, 1000, 0)
				k.lookup()
				// Refreshed from here, not by an event: the reply during the
				// notify is then built on the test's goroutine, and in the
				// file's notify, not in the one for the directory's listing.
				k.store(200, 1001, 0)
				if name == "during the notify" {
					k.duringNotify = k.readDirPlus
				}
				k.notifyStatus = fuse.ENOENT
				k.wfs.refreshKernelAttr(k.inode, kernelAttr{size: 200, mtime: 1001})
				k.wantAttrNotify("change of the file")
				k.notifyStatus = fuse.OK
				reply(k)
				k.open(syscall.O_RDONLY)
				k.wantAttrNotify("open after a second reply that matches the entry")
				k.open(syscall.O_RDONLY)
				k.wantNoNotify("open after the notify reached the inode")
			})
		}
	})
	t.Run("attribute reply after the notify reached the inode", func(t *testing.T) {
		k := pending(t)
		k.open(syscall.O_RDONLY)
		k.wantAttrNotify("open after a notify the kernel had no inode for")
		if attr := k.getAttr(); attr.Size != 200 {
			t.Fatalf("attribute reply size %d, want 200", attr.Size)
		}
		k.open(syscall.O_RDONLY)
		k.wantNoNotify("open after the reply that followed the notify")
	})
	t.Run("expires", func(t *testing.T) {
		k := pending(t)
		k.advance(time.Second + kernelAttrMargin)
		k.open(syscall.O_RDONLY)
		k.wantAttrNotify("open at the end of the time the kernel trusts the reply")

		k = pending(t)
		k.expire()
		k.open(syscall.O_RDONLY)
		k.wantNoNotify("open after the kernel stopped trusting the reply")
		if k.recorded() {
			t.Fatal("the expired record stayed")
		}
	})
	t.Run("forgotten", func(t *testing.T) {
		k := pending(t)
		if !k.recorded() {
			t.Fatal("no record after a notify the kernel had no inode for")
		}
		k.wfs.Forget(k.inode, 2) // the lookup of the setup and the one of pending
		if k.recorded() {
			t.Fatal("record survived the forget of its node id")
		}
	})
	t.Run("evicted", func(t *testing.T) {
		k := pending(t)
		k.advance(time.Millisecond)
		next := k.fillKernelAttrs()
		k.wfs.noteKernelAttr(next, kernelAttrTestReply)
		if count := k.kernelAttrCount(); count != kernelAttrsMaxSize {
			t.Fatalf("record holds %d entries, want %d", count, kernelAttrsMaxSize)
		}
		if k.recorded() {
			t.Fatal("the oldest record was not the one evicted")
		}
		k.open(syscall.O_RDONLY)
		k.wantAttrNotify("open after the eviction of the record")
	})
	// A kernel without the notify keeps nothing to try again for.
	t.Run("no notify support", func(t *testing.T) {
		k := newKernelAttrTest(t)
		k.store(100, 1000, 0)
		k.lookup()
		k.notifyStatus = fuse.ENOSYS
		k.apply(kernelAttrTestEvent(200, 1001, time.Now().UnixNano(), peer))
		k.wantAttrNotify("peer event")
		if k.recorded() {
			t.Fatal("record kept for a kernel that takes no notify")
		}
	})
}

// A kernel before 5.8 applies an attribute reply after a notify even when it
// had asked for it before, and trusts it for attrValidSec: until the last such
// reply expires, one notify does not settle what an open finds.
func TestNotifyBeforeLateAttrReply(t *testing.T) {
	const peer = 2
	start := func(t *testing.T) *kernelAttrTest {
		k := newKernelAttrTest(t)
		k.wfs.lateAttrReplies = true
		k.store(100, 1000, 0)
		k.getAttr()
		return k
	}
	// notified leaves a reply recorded and a peer's change notified before the
	// kernel applied it.
	notified := func(t *testing.T) *kernelAttrTest {
		k := start(t)
		k.apply(kernelAttrTestEvent(200, 1001, time.Now().UnixNano(), peer))
		k.wantAttrNotify("peer event")
		return k
	}
	// pollUntil has an open notify and the kernel ask again every so often
	// until end from now, and wants the open after that quiet.
	pollUntil := func(k *kernelAttrTest, end time.Duration) {
		k.t.Helper()
		const step = 300 * time.Millisecond
		for ; end > step; end -= step {
			k.open(syscall.O_RDONLY)
			k.wantAttrNotify(fmt.Sprintf("open %v before the late reply expires", end))
			k.getAttr()
			k.advance(step)
		}
		k.advance(end)
		k.open(syscall.O_RDONLY)
		k.wantAttrNotify("open just before the late reply expires")
		k.getAttr()
		k.advance(time.Nanosecond)
		k.open(syscall.O_RDONLY)
		k.wantNoNotify("open after the late reply expired")
	}

	t.Run("no reply since", func(t *testing.T) {
		k := notified(t)
		k.open(syscall.O_RDONLY)
		k.wantAttrNotify("open after the peer event's notify")
		k.open(syscall.O_RDONLY)
		k.wantAttrNotify("open after another open's notify")
		k.expire()
		k.open(syscall.O_RDONLY)
		k.wantNoNotify("open after the late reply expired")
		if k.recorded() {
			t.Error("the expired record stayed")
		}
	})
	// The replies that follow carry what the open serves. They do not keep an
	// earlier one alive: a file opened all the time gets quiet again.
	t.Run("matching replies since", func(t *testing.T) {
		k := notified(t)
		pollUntil(k, k.wfs.kernelAttrLifetime())
	})
	t.Run("matching reply before the last notify", func(t *testing.T) {
		k := notified(t)
		k.advance(time.Second)
		k.getAttr()
		k.open(syscall.O_RDONLY)
		k.wantAttrNotify("open before the late reply expires")
		k.advance(k.wfs.kernelAttrLifetime() - time.Second + time.Nanosecond)
		k.open(syscall.O_RDONLY)
		k.wantNoNotify("open after the late reply expired")
	})
	t.Run("changed again", func(t *testing.T) {
		k := notified(t)
		k.advance(time.Second)
		k.getAttr()
		k.apply(kernelAttrTestEvent(300, 1002, time.Now().UnixNano(), peer))
		k.wantAttrNotify("second peer event")
		pollUntil(k, k.wfs.kernelAttrLifetime())
	})
	t.Run("changed again with no reply between", func(t *testing.T) {
		k := notified(t)
		k.advance(time.Second)
		k.apply(kernelAttrTestEvent(300, 1002, time.Now().UnixNano(), peer))
		k.wantAttrNotify("second peer event")
		pollUntil(k, k.wfs.kernelAttrLifetime()-time.Second)
	})
	t.Run("two differing replies", func(t *testing.T) {
		k := start(t)
		k.store(200, 1001, 0)
		k.advance(time.Second)
		k.getAttr()
		pollUntil(k, k.wfs.kernelAttrLifetime())
	})
	t.Run("reply during the notify", func(t *testing.T) {
		k := start(t)
		k.store(200, 1001, 0)
		k.duringNotify = func() { k.getAttr() }
		k.open(syscall.O_RDONLY)
		k.wantAttrNotify("open of the changed entry")
		pollUntil(k, k.wfs.kernelAttrLifetime())
	})
	// A reply that carries current does not move the end of the late one.
	t.Run("later reply during the notify", func(t *testing.T) {
		k := start(t)
		k.store(200, 1001, 0)
		k.duringNotify = func() {
			k.advance(time.Second)
			k.getAttr()
		}
		k.open(syscall.O_RDONLY)
		k.wantAttrNotify("open of the changed entry")
		pollUntil(k, k.wfs.kernelAttrLifetime()-time.Second)
	})
	t.Run("later reply during a notify the kernel had no inode for", func(t *testing.T) {
		k := start(t)
		k.store(200, 1001, 0)
		k.duringNotify = func() {
			k.advance(time.Second)
			k.readDirPlus()
		}
		k.notifyStatus = fuse.ENOENT
		k.wfs.refreshKernelAttr(k.inode, kernelAttr{size: 200, mtime: 1001})
		k.wantAttrNotify("change of the file")
		k.notifyStatus = fuse.OK
		pollUntil(k, k.wfs.kernelAttrLifetime()-time.Second)
	})
	t.Run("kernel without the inode at first", func(t *testing.T) {
		k := start(t)
		k.notifyStatus = fuse.ENOENT
		k.apply(kernelAttrTestEvent(200, 1001, time.Now().UnixNano(), peer))
		k.wantAttrNotify("peer event")
		k.notifyStatus = fuse.OK
		pollUntil(k, k.wfs.kernelAttrLifetime())
	})
	// The record that replaces an evicted one knows nothing of the late reply.
	t.Run("record evicted", func(t *testing.T) {
		k := start(t)
		k.wfs.noteKernelAttr(k.fillKernelAttrs(), kernelAttrTestReply)
		if k.recorded() {
			t.Fatal("the record was not evicted")
		}
		k.apply(kernelAttrTestEvent(200, 1001, time.Now().UnixNano(), peer))
		k.wantAttrNotify("peer event")
		k.getAttr()
		k.open(syscall.O_RDONLY)
		k.wantAttrNotify("open before the late reply expires")
		k.expire()
		k.getAttr()
		k.open(syscall.O_RDONLY)
		k.wantNoNotify("open after the late reply expired")
	})
	// A notify sent only for an evicted record leaves the reply before it on
	// its way: a later change is still compared with that reply.
	t.Run("notified for an eviction", func(t *testing.T) {
		k := newKernelAttrTest(t)
		k.wfs.lateAttrReplies = true
		k.store(100, 1000, 0)
		k.fillKernelAttrs()
		k.getAttr()
		k.advance(time.Second)
		k.getAttr()
		k.open(syscall.O_RDONLY)
		k.wantAttrNotify("open while the evicted record may be trusted")
		k.advance(k.wfs.kernelAttrLifetime() - time.Second + time.Nanosecond)
		k.open(syscall.O_RDONLY)
		k.wantNoNotify("open after the eviction window")
		k.apply(kernelAttrTestEvent(200, 1001, time.Now().UnixNano(), peer))
		k.wantAttrNotify("peer event while the reply before the notify may be trusted")
	})
	// What a notify on its way is for is not hidden from another one.
	t.Run("two opens notified for an eviction", func(t *testing.T) {
		k := start(t)
		next := k.fillKernelAttrs()
		k.getAttr()
		k.wfs.noteKernelAttr(next, kernelAttrTestReply)
		k.advance(time.Second)
		k.getAttr()
		k.duringNotify = func() { k.open(syscall.O_RDONLY) }
		k.open(syscall.O_RDONLY)
		if !k.recorded() {
			t.Fatal("the record went with a notify that does not retire its reply")
		}
		k.advance(k.wfs.kernelAttrLifetime() - time.Second + time.Nanosecond)
		k.notifies = nil
		k.apply(kernelAttrTestEvent(200, 1001, time.Now().UnixNano(), peer))
		k.wantAttrNotify("peer event after the eviction window")
	})
	t.Run("two opens notified, a change between them", func(t *testing.T) {
		k := start(t)
		next := k.fillKernelAttrs()
		k.getAttr()
		k.wfs.noteKernelAttr(next, kernelAttrTestReply)
		k.advance(time.Second)
		k.getAttr()
		sent, first, second := make(chan struct{}), make(chan struct{}), make(chan struct{})
		k.duringNotify = func() {
			// The event sends none for an open file. The second open ends last.
			k.apply(kernelAttrTestEvent(100, 1001, time.Now().UnixNano(), peer))
			k.duringNotify = func() { close(sent); <-first }
			go func() {
				defer close(second)
				k.open(syscall.O_RDONLY)
			}()
			select {
			case <-sent:
			case <-second:
			}
		}
		k.open(syscall.O_RDONLY)
		close(first)
		<-second
		k.fileNotifies()
		pollUntil(k, k.wfs.kernelAttrLifetime())
	})
	// What has no late reply costs no more than with a newer kernel.
	t.Run("unchanged entry", func(t *testing.T) {
		k := start(t)
		k.open(syscall.O_RDONLY)
		k.open(syscall.O_RDONLY)
		k.wantNoNotify("opens after a matching reply")
	})
	t.Run("changed through this mount", func(t *testing.T) {
		k := start(t)
		k.wfs.invalidateOpenMtimeCache(k.inode)
		k.store(200, 1001, 0)
		k.open(syscall.O_RDONLY)
		k.wantAttrNotify("open after a local change")
		k.open(syscall.O_RDONLY)
		k.wantNoNotify("second open after a local change")
		k.getAttr()
		k.open(syscall.O_RDONLY)
		k.wantNoNotify("open after the reply that followed")
	})
}

// The kernel says which FUSE version it speaks when the mount starts.
func TestKernelTakesLateAttrReply(t *testing.T) {
	for minor, want := range map[uint32]bool{
		27: true,  // Linux 4.19
		31: true,  // 5.2 to 5.9
		32: false, // 5.10
		40: false,
	} {
		if got := kernelTakesLateAttrReply(minor); got != want {
			t.Errorf("kernelTakesLateAttrReply(%d) = %t, want %t", minor, got, want)
		}
	}
	wfs := &WFS{fhMap: NewFileHandleToInode()}
	wfs.Init(&fuse.Server{}) // answers with version 7.0
	if want := runtime.GOOS != "windows"; wfs.lateAttrReplies != want {
		t.Errorf("Init set lateAttrReplies %t, want %t", wfs.lateAttrReplies, want)
	}
}

// A handler sends the notify before its reply, while the kernel waits for the
// reply: only where the kernel was shown to take no lock that open holds.
func TestOpenMayNotifyKernelOnLinuxOnly(t *testing.T) {
	for goos, want := range map[string]bool{"linux": true, "freebsd": false, "darwin": false, "windows": false} {
		if got := openMayNotifyKernel(goos); got != want {
			t.Errorf("openMayNotifyKernel(%q) = %t, want %t", goos, got, want)
		}
	}
}

// BenchmarkNoteKernelAttrNewFiles records replies for new regular files at a
// steady rate, with attrValidSec at 1: around kernelAttrsMaxSize per record
// lifetime the record is full of replies that are about to expire.
func BenchmarkNoteKernelAttrNewFiles(b *testing.B) {
	for _, rate := range []int{2000, 4000, 8000, 20000, 100000} {
		b.Run(fmt.Sprintf("perSec=%d", rate), func(b *testing.B) {
			now := time.Unix(1_700_000_000, 0)
			step := time.Second / time.Duration(rate)
			wfs := &WFS{fhMap: NewFileHandleToInode(), attrValidSec: 1}
			wfs.kernelAttrNow = func() time.Time { return now }
			attr := &fuse.Attr{Mode: syscall.S_IFREG}
			for i := 0; i < 3*rate+20000; i++ {
				attr.Size = uint64(i)
				wfs.noteKernelAttr(uint64(i+1), attr)
				now = now.Add(step)
			}
			base := uint64(10_000_000)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				attr.Size = uint64(i)
				wfs.noteKernelAttr(base+uint64(i), attr)
				now = now.Add(step)
			}
		})
	}
}

// failingPageFilerServer serves the first page of a directory and fails the
// listing of the next.
type failingPageFilerServer struct {
	listingFilerServer
}

func (s *failingPageFilerServer) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	if req.StartFromFileName != "" {
		return status.Error(codes.Internal, "listing failed")
	}
	return s.listingFilerServer.ListEntries(req, stream)
}

// plusSink collects the node ids of READDIRPLUS entries, accepting at most
// limit of them when limit is set, the way a kernel reply buffer does.
type plusSink struct {
	limit   int
	inodes  []uint64
	lastOff uint64
}

func (s *plusSink) AddEntry(entry fuse.DirEntry) bool {
	return s.AddEntryPlus(entry) != nil
}

func (s *plusSink) AddEntryPlus(entry fuse.DirEntry) *fuse.EntryOut {
	if s.limit > 0 && len(s.inodes) >= s.limit {
		return nil
	}
	s.inodes = append(s.inodes, entry.Ino)
	s.lastOff = entry.Off
	return &fuse.EntryOut{}
}

func (s *plusSink) TakesLookupRef() bool { return false }

// A READDIRPLUS that fails after filling entries sends the kernel none of
// them: their attributes must not count as what it holds.
func TestFailedReadDirPlusLeavesAttrRecordsUnknown(t *testing.T) {
	dir := util.FullPath("/d")
	var names []string
	for i := 0; i < batchSize; i++ {
		names = append(names, fmt.Sprintf("f%05d", i))
	}
	wfs := newPagingWFS(t, dir, nil, 0)
	now := time.Unix(1_700_000_000, 0)
	wfs.kernelAttrNow = func() time.Time { return now }
	startFakeFiler(t, wfs, &failingPageFilerServer{listingFilerServer{names: names}})
	dirInode, _ := wfs.inodeToPath.GetInode(dir)
	if !wfs.inodeToPath.MarkDirectoryReadThrough(dir, time.Now()) {
		t.Fatal("directory did not enter read-through mode")
	}
	dhid, _ := wfs.AcquireDirectoryHandle()
	defer wfs.ReleaseDirectoryHandle(dhid)
	readDirPlus := func(sink *plusSink, offset uint64) fuse.Status {
		return wfs.doReadDirectory(context.Background(), &fuse.ReadIn{
			InHeader: fuse.InHeader{NodeId: dirInode},
			Fh:       uint64(dhid),
			Offset:   offset,
			Size:     1 << 20,
		}, sink, true)
	}

	// The first reply takes part of the page; the second takes the rest and
	// then fails listing the next page.
	sent := &plusSink{limit: 10}
	if code := readDirPlus(sent, 0); code != fuse.OK {
		t.Fatalf("first readdirplus: %v", code)
	}
	failed := &plusSink{}
	if code := readDirPlus(failed, sent.lastOff); code == fuse.OK {
		t.Fatal("second readdirplus succeeded, want the next page to fail it")
	}
	if len(failed.inodes) == 0 {
		t.Fatal("the failed readdirplus filled no entries")
	}

	wfs.openMtimeMu.Lock()
	defer wfs.openMtimeMu.Unlock()
	for _, inode := range sent.inodes {
		if record := wfs.kernelAttrRecordOf(inode); record != nil && record.unknown {
			t.Fatalf("the record of inode %d from a reply that was sent is unknown", inode)
		}
	}
	for _, inode := range failed.inodes {
		if record := wfs.kernelAttrRecordOf(inode); record != nil && !record.unknown {
			t.Fatalf("the record of inode %d counts the failed reply as sent", inode)
		}
	}
}
