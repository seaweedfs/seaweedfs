package mount

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/mount/page_writer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

func TestWholeFileServerCopyCandidate(t *testing.T) {
	wfs := newCopyRangeTestWFS()

	srcPath := util.FullPath("/src.txt")
	dstPath := util.FullPath("/dst.txt")
	srcInode := wfs.inodeToPath.Lookup(srcPath, 1, false, false, 0, true)
	dstInode := wfs.inodeToPath.Lookup(dstPath, 1, false, false, 0, true)

	srcHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, srcInode, &filer_pb.Entry{
		Name: "src.txt",
		Attributes: &filer_pb.FuseAttributes{
			FileMode: 0100644,
			FileSize: 5,
			Inode:    srcInode,
		},
		Content: []byte("hello"),
	}, 0, 0)
	dstHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, dstInode, &filer_pb.Entry{
		Name: "dst.txt",
		Attributes: &filer_pb.FuseAttributes{
			FileMode: 0100644,
			Inode:    dstInode,
		},
	}, 0, 0)

	srcHandle.RememberPath(srcPath)
	dstHandle.RememberPath(dstPath)

	in := &fuse.CopyFileRangeIn{
		FhIn:   uint64(srcHandle.fh),
		FhOut:  uint64(dstHandle.fh),
		OffIn:  0,
		OffOut: 0,
		Len:    8,
	}

	copyRequest, ok := wholeFileServerCopyCandidate(srcHandle, dstHandle, in)
	if !ok {
		t.Fatal("expected whole-file server copy candidate")
	}
	srcHandle.sseStage = &sseCSIStage{dirty: true}
	if _, ok := wholeFileServerCopyCandidate(srcHandle, dstHandle, in); ok {
		t.Fatal("server copy would miss unflushed SSE-S3 bytes")
	}
	srcHandle.sseStage = nil
	srcHandle.GetEntry().RemoteEntry = &filer_pb.RemoteEntry{RemoteSize: 5}
	if _, ok := wholeFileServerCopyCandidate(srcHandle, dstHandle, in); !ok {
		t.Fatal("no server copy of a remote file with its content in the entry")
	}
	srcHandle.GetEntry().Content = nil
	if _, ok := wholeFileServerCopyCandidate(srcHandle, dstHandle, in); ok {
		t.Fatal("server copy of a file that is only on the remote")
	}
	srcHandle.GetEntry().Content, srcHandle.GetEntry().RemoteEntry = []byte("hello"), nil
	if copyRequest.srcPath != srcPath {
		t.Fatalf("source path = %q, want %q", copyRequest.srcPath, srcPath)
	}
	if copyRequest.dstPath != dstPath {
		t.Fatalf("destination path = %q, want %q", copyRequest.dstPath, dstPath)
	}
	if copyRequest.sourceSize != 5 {
		t.Fatalf("source size = %d, want 5", copyRequest.sourceSize)
	}
	if copyRequest.srcInode == 0 || copyRequest.dstInode == 0 {
		t.Fatalf("expected inode preconditions, got src=%d dst=%d", copyRequest.srcInode, copyRequest.dstInode)
	}

	srcHandle.dirtyMetadata.Store(true)
	if _, ok := wholeFileServerCopyCandidate(srcHandle, dstHandle, in); ok {
		t.Fatal("dirty source handle should disable whole-file server copy")
	}
	srcHandle.dirtyMetadata.Store(false)

	for _, h := range []*FileHandle{srcHandle, dstHandle} {
		h.dirtyContent = true
		if _, ok := wholeFileServerCopyCandidate(srcHandle, dstHandle, in); ok {
			t.Fatal("handle with unpublished content should disable whole-file server copy")
		}
		h.dirtyContent = false
	}

	in.Len = 4
	if _, ok := wholeFileServerCopyCandidate(srcHandle, dstHandle, in); ok {
		t.Fatal("short copy request should disable whole-file server copy")
	}
}

func TestCopyFileRangeUsesServerSideWholeFileCopy(t *testing.T) {
	wfs := newCopyRangeTestWFS()

	srcPath := util.FullPath("/src.txt")
	dstPath := util.FullPath("/dst.txt")
	srcInode := wfs.inodeToPath.Lookup(srcPath, 1, false, false, 0, true)
	dstInode := wfs.inodeToPath.Lookup(dstPath, 1, false, false, 0, true)

	srcHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, srcInode, &filer_pb.Entry{
		Name: "src.txt",
		Attributes: &filer_pb.FuseAttributes{
			FileMode: 0100644,
			FileSize: 5,
			Inode:    srcInode,
		},
		Content: []byte("hello"),
	}, 0, 0)
	dstHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, dstInode, &filer_pb.Entry{
		Name: "dst.txt",
		Attributes: &filer_pb.FuseAttributes{
			FileMode: 0100644,
			Inode:    dstInode,
		},
	}, 0, 0)

	srcHandle.RememberPath(srcPath)
	dstHandle.RememberPath(dstPath)

	originalCopy := performServerSideWholeFileCopy
	defer func() {
		performServerSideWholeFileCopy = originalCopy
	}()

	var called bool
	performServerSideWholeFileCopy = func(cancel <-chan struct{}, gotWFS *WFS, copyRequest wholeFileServerCopyRequest) (*filer_pb.Entry, entryVersion, serverSideWholeFileCopyOutcome, error) {
		called = true
		if gotWFS != wfs {
			t.Fatalf("wfs = %p, want %p", gotWFS, wfs)
		}
		if copyRequest.srcPath != srcPath {
			t.Fatalf("source path = %q, want %q", copyRequest.srcPath, srcPath)
		}
		if copyRequest.dstPath != dstPath {
			t.Fatalf("destination path = %q, want %q", copyRequest.dstPath, dstPath)
		}
		return &filer_pb.Entry{
			Name: "dst.txt",
			Attributes: &filer_pb.FuseAttributes{
				FileMode: 0100644,
				FileSize: 5,
				Mime:     "text/plain; charset=utf-8",
			},
			Content: []byte("hello"),
		}, entryVersion{tsNs: 2000}, serverSideWholeFileCopyCommitted, nil
	}

	written, status := wfs.CopyFileRange(make(chan struct{}), &fuse.CopyFileRangeIn{
		FhIn:   uint64(srcHandle.fh),
		FhOut:  uint64(dstHandle.fh),
		OffIn:  0,
		OffOut: 0,
		Len:    8,
	})
	if status != fuse.OK {
		t.Fatalf("CopyFileRange status = %v, want OK", status)
	}
	if written != 5 {
		t.Fatalf("CopyFileRange wrote %d bytes, want 5", written)
	}
	if !called {
		t.Fatal("expected server-side whole-file copy path to be used")
	}

	gotEntry := dstHandle.GetEntry().GetEntry()
	if gotEntry.Attributes == nil || gotEntry.Attributes.FileSize != 5 {
		t.Fatalf("destination size = %v, want 5", gotEntry.GetAttributes().GetFileSize())
	}
	if string(gotEntry.Content) != "hello" {
		t.Fatalf("destination content = %q, want %q", string(gotEntry.Content), "hello")
	}
	if dstHandle.dirtyMetadata.Load() {
		t.Fatal("server-side whole-file copy should leave destination handle clean")
	}
}

func TestCopyFileRangeDoesNotFallbackAfterCommittedServerCopyRefreshFailure(t *testing.T) {
	wfs := newCopyRangeTestWFSWithMetaCache(t)

	srcPath := util.FullPath("/src.txt")
	dstPath := util.FullPath("/dst.txt")
	srcInode := wfs.inodeToPath.Lookup(srcPath, 1, false, false, 0, true)
	dstInode := wfs.inodeToPath.Lookup(dstPath, 1, false, false, 0, true)

	srcHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, srcInode, &filer_pb.Entry{
		Name: "src.txt",
		Attributes: &filer_pb.FuseAttributes{
			FileMode: 0100644,
			FileSize: 5,
			Mime:     "text/plain; charset=utf-8",
			Md5:      []byte("abcde"),
			Inode:    srcInode,
		},
		Content: []byte("hello"),
	}, 0, 0)
	dstHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, dstInode, &filer_pb.Entry{
		Name: "dst.txt",
		Attributes: &filer_pb.FuseAttributes{
			FileMode: 0100600,
			Inode:    dstInode,
		},
	}, 0, 0)

	srcHandle.RememberPath(srcPath)
	dstHandle.RememberPath(dstPath)

	originalCopy := performServerSideWholeFileCopy
	defer func() {
		performServerSideWholeFileCopy = originalCopy
	}()

	performServerSideWholeFileCopy = func(cancel <-chan struct{}, gotWFS *WFS, copyRequest wholeFileServerCopyRequest) (*filer_pb.Entry, entryVersion, serverSideWholeFileCopyOutcome, error) {
		if gotWFS != wfs || copyRequest.srcPath != srcPath || copyRequest.dstPath != dstPath {
			t.Fatalf("unexpected server-side copy call: wfs=%p src=%q dst=%q", gotWFS, copyRequest.srcPath, copyRequest.dstPath)
		}
		return nil, entryVersion{}, serverSideWholeFileCopyCommitted, errors.New("reload copied entry: transient filer read failure")
	}

	written, status := wfs.CopyFileRange(make(chan struct{}), &fuse.CopyFileRangeIn{
		FhIn:   uint64(srcHandle.fh),
		FhOut:  uint64(dstHandle.fh),
		OffIn:  0,
		OffOut: 0,
		Len:    8,
	})
	if status != fuse.OK {
		t.Fatalf("CopyFileRange status = %v, want OK", status)
	}
	if written != 5 {
		t.Fatalf("CopyFileRange wrote %d bytes, want 5", written)
	}
	if dstHandle.dirtyMetadata.Load() {
		t.Fatal("committed server-side copy should not fall back to dirty-page copy")
	}

	gotEntry := dstHandle.GetEntry().GetEntry()
	if gotEntry.GetAttributes().GetFileSize() != 5 {
		t.Fatalf("destination size = %d, want 5", gotEntry.GetAttributes().GetFileSize())
	}
	if gotEntry.GetAttributes().GetFileMode() != 0100600 {
		t.Fatalf("destination mode = %#o, want %#o", gotEntry.GetAttributes().GetFileMode(), uint32(0100600))
	}
	if string(gotEntry.GetContent()) != "hello" {
		t.Fatalf("destination content = %q, want %q", string(gotEntry.GetContent()), "hello")
	}

	cachedEntry, _, err := wfs.metaCache.FindEntry(context.Background(), dstPath)
	if err != nil {
		t.Fatalf("metaCache find entry: %v", err)
	}
	if cachedEntry.FileSize != 5 {
		t.Fatalf("metaCache destination size = %d, want 5", cachedEntry.FileSize)
	}
	if cachedEntry.Mime != "text/plain; charset=utf-8" {
		t.Fatalf("metaCache destination mime = %q, want %q", cachedEntry.Mime, "text/plain; charset=utf-8")
	}
}

func TestCopyFileRangeReturnsEIOForAmbiguousServerSideCopy(t *testing.T) {
	wfs := newCopyRangeTestWFS()

	srcPath := util.FullPath("/src.txt")
	dstPath := util.FullPath("/dst.txt")
	srcInode := wfs.inodeToPath.Lookup(srcPath, 1, false, false, 0, true)
	dstInode := wfs.inodeToPath.Lookup(dstPath, 1, false, false, 0, true)

	srcHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, srcInode, &filer_pb.Entry{
		Name: "src.txt",
		Attributes: &filer_pb.FuseAttributes{
			FileMode: 0100644,
			FileSize: 5,
			Inode:    srcInode,
		},
		Content: []byte("hello"),
	}, 0, 0)
	dstHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, dstInode, &filer_pb.Entry{
		Name: "dst.txt",
		Attributes: &filer_pb.FuseAttributes{
			FileMode: 0100600,
			Inode:    dstInode,
		},
	}, 0, 0)

	srcHandle.RememberPath(srcPath)
	dstHandle.RememberPath(dstPath)

	originalCopy := performServerSideWholeFileCopy
	defer func() {
		performServerSideWholeFileCopy = originalCopy
	}()

	performServerSideWholeFileCopy = func(cancel <-chan struct{}, gotWFS *WFS, copyRequest wholeFileServerCopyRequest) (*filer_pb.Entry, entryVersion, serverSideWholeFileCopyOutcome, error) {
		if gotWFS != wfs || copyRequest.srcPath != srcPath || copyRequest.dstPath != dstPath {
			t.Fatalf("unexpected server-side copy call: wfs=%p src=%q dst=%q", gotWFS, copyRequest.srcPath, copyRequest.dstPath)
		}
		return nil, entryVersion{}, serverSideWholeFileCopyAmbiguous, errors.New("transport timeout after request dispatch")
	}

	written, status := wfs.CopyFileRange(make(chan struct{}), &fuse.CopyFileRangeIn{
		FhIn:   uint64(srcHandle.fh),
		FhOut:  uint64(dstHandle.fh),
		OffIn:  0,
		OffOut: 0,
		Len:    8,
	})
	if status != fuse.EIO {
		t.Fatalf("CopyFileRange status = %v, want EIO", status)
	}
	if written != 0 {
		t.Fatalf("CopyFileRange wrote %d bytes, want 0", written)
	}
	if dstHandle.dirtyMetadata.Load() {
		t.Fatal("ambiguous server-side copy should not fall back to dirty-page copy")
	}
	if dstHandle.GetEntry().GetEntry().GetAttributes().GetFileSize() != 0 {
		t.Fatalf("destination size = %d, want 0", dstHandle.GetEntry().GetEntry().GetAttributes().GetFileSize())
	}
}

func newCopyRangeTestWFS() *WFS {
	wfs := &WFS{
		option: &Option{
			ChunkSizeLimit:     1024,
			ConcurrentReaders:  1,
			VolumeServerAccess: "filerProxy",
			FilerAddresses:     []pb.ServerAddress{"127.0.0.1:8888"},
		},
		inodeToPath:       NewInodeToPath(util.FullPath("/"), 0),
		fhMap:             NewFileHandleToInode(),
		fhLockTable:       util.NewLockTable[FileHandleId](),
		hardLinkLockTable: util.NewLockTable[string](),
	}
	wfs.copyBufferPool.New = func() any {
		return make([]byte, 1024)
	}
	return wfs
}

func newCopyRangeTestWFSWithMetaCache(t *testing.T) *WFS {
	t.Helper()

	wfs := newCopyRangeTestWFS()
	root := util.FullPath("/")
	wfs.inodeToPath.MarkChildrenCached(root)
	uidGidMapper, err := meta_cache.NewUidGidMapper("", "")
	if err != nil {
		t.Fatalf("create uid/gid mapper: %v", err)
	}
	wfs.metaCache = meta_cache.NewMetaCache(
		filepath.Join(t.TempDir(), "meta"),
		uidGidMapper,
		root,
		false,
		func(path util.FullPath) {
			wfs.inodeToPath.MarkChildrenCached(path)
		},
		func(path util.FullPath) bool {
			return wfs.inodeToPath.IsChildrenCached(path)
		},
		func(meta_cache.EntryInvalidation) {},
		nil,
	)
	t.Cleanup(func() {
		wfs.metaCache.Shutdown()
	})

	return wfs
}

func TestStreamingCopyMarksOnlyAcceptedContentDirty(t *testing.T) {
	for _, c := range []struct {
		name      string
		addFails  bool
		wantOK    bool
		wantDirty bool
	}{
		{"accepted", false, true, true},
		{"rejected first page", true, false, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			wfs := newCopyRangeTestWFS()
			srcInode := wfs.inodeToPath.Lookup(util.FullPath("/src.txt"), 1, false, false, 0, true)
			dstInode := wfs.inodeToPath.Lookup(util.FullPath("/dst.txt"), 1, false, false, 0, true)
			srcHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, srcInode, &filer_pb.Entry{
				Name:       "src.txt",
				Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, FileSize: 5, Inode: srcInode},
				Content:    []byte("hello"),
			}, 0, 0)
			dstHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, dstInode, &filer_pb.Entry{
				Name:       "dst.txt",
				Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, Inode: dstInode},
			}, 0, 0)
			if c.addFails {
				dstHandle.dirtyPages.randomWriter.(*ChunkedDirtyPages).setLastError(errors.New("swap file unavailable"))
			}

			_, status := wfs.CopyFileRange(make(chan struct{}), &fuse.CopyFileRangeIn{
				FhIn:   uint64(srcHandle.fh),
				FhOut:  uint64(dstHandle.fh),
				OffIn:  1,
				OffOut: 0,
				Len:    4,
			})
			if (status == fuse.OK) != c.wantOK {
				t.Fatalf("CopyFileRange status = %v, want OK = %v", status, c.wantOK)
			}
			if dstHandle.dirtyContent != c.wantDirty {
				t.Fatalf("dirtyContent = %v, want %v", dstHandle.dirtyContent, c.wantDirty)
			}
		})
	}
}

// A copy into an existing file moves its times, or a backup that goes by them
// passes the changed file over.
func TestStreamingCopyMovesTheTimesOfTheTarget(t *testing.T) {
	wfs := newCopyRangeTestWFS()
	srcInode := wfs.inodeToPath.Lookup(util.FullPath("/src.txt"), 1, false, false, 0, true)
	dstInode := wfs.inodeToPath.Lookup(util.FullPath("/dst.txt"), 1, false, false, 0, true)
	srcHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, srcInode, &filer_pb.Entry{
		Name:       "src.txt",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, FileSize: 5, Inode: srcInode},
		Content:    []byte("hello"),
	}, 0, 0)
	dstHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, dstInode, &filer_pb.Entry{
		Name:       "dst.txt",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, FileSize: 5, Mtime: 1000, Ctime: 1000, Inode: dstInode},
		Content:    []byte("world"),
	}, 0, 0)
	t.Cleanup(dstHandle.dirtyPages.Destroy)

	before := time.Now()
	if written, status := wfs.CopyFileRange(make(chan struct{}), &fuse.CopyFileRangeIn{
		FhIn:  uint64(srcHandle.fh),
		FhOut: uint64(dstHandle.fh),
		Len:   5,
	}); status != fuse.OK || written != 5 {
		t.Fatalf("CopyFileRange = %d, %v; want 5", written, status)
	}
	attributes := dstHandle.GetEntry().GetEntry().GetAttributes()
	if mtime := time.Unix(attributes.Mtime, int64(attributes.MtimeNs)); mtime.Before(before) {
		t.Errorf("mtime = %v after a copy at %v", mtime, before)
	}
	if ctime := time.Unix(attributes.Ctime, int64(attributes.CtimeNs)); ctime.Before(before) {
		t.Errorf("ctime = %v after a copy at %v", ctime, before)
	}
}

// Bytes the copy buffered before a page failed stay in the handle, so the
// copy reports them and grows the destination over them.
func TestStreamingCopyReportsPartlyBufferedCopy(t *testing.T) {
	wfs := newCopyRangeTestWFS()
	wfs.option.ConcurrentWriters = 1
	srcInode := wfs.inodeToPath.Lookup(util.FullPath("/src.txt"), 1, false, false, 0, true)
	dstInode := wfs.inodeToPath.Lookup(util.FullPath("/dst.txt"), 1, false, false, 0, true)
	srcHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, srcInode, &filer_pb.Entry{
		Name:       "src.txt",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, FileSize: 1024, Inode: srcInode},
		Content:    bytes.Repeat([]byte{'s'}, 1024),
	}, 0, 0)
	dstHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, dstInode, &filer_pb.Entry{
		Name:       "dst.txt",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, Inode: dstInode},
	}, 0, 0)
	t.Cleanup(dstHandle.dirtyPages.Destroy)
	// Chunks are 1024 bytes: the dirty pages keep the first chunk only.
	dstHandle.dirtyPages.randomWriter = &refusingDirtyPages{DirtyPages: dstHandle.dirtyPages.randomWriter, limit: 1024}

	// The destination range crosses into the second chunk, which is refused.
	written, status := wfs.CopyFileRange(make(chan struct{}), &fuse.CopyFileRangeIn{
		FhIn:   uint64(srcHandle.fh),
		FhOut:  uint64(dstHandle.fh),
		OffOut: 512,
		Len:    1024,
	})
	if status != fuse.OK || written != 512 {
		t.Fatalf("CopyFileRange = %d, %v; want a short copy of 512", written, status)
	}
	if size := dstHandle.GetEntry().GetEntry().GetAttributes().GetFileSize(); size != 1024 {
		t.Fatalf("destination size = %d, want 1024", size)
	}
	if !dstHandle.dirtyContent || !dstHandle.dirtyMetadata.Load() {
		t.Fatal("the buffered prefix must leave the destination dirty")
	}
}

// interruptingDirtyPages has a signal reach the caller while a page is buffered.
type interruptingDirtyPages struct {
	page_writer.DirtyPages
	interrupt func()
}

func (p *interruptingDirtyPages) AddPage(offset int64, data []byte, isSequential bool, tsNs int64) (int, error) {
	p.interrupt()
	return p.DirtyPages.AddPage(offset, data, isSequential, tsNs)
}

// A signal ends a copy with what is copied by then, so that a program which gets
// one after another still comes to the end. Before anything is copied, it fails
// the call.
func TestInterruptedStreamingCopyReturnsWhatIsCopied(t *testing.T) {
	wfs := newCopyRangeTestWFS()
	wfs.option.ConcurrentWriters = 1
	wfs.option.ChunkSizeLimit = 4096 // more than the copy, so that nothing is uploaded
	srcInode := wfs.inodeToPath.Lookup(util.FullPath("/src.txt"), 1, false, false, 0, true)
	dstInode := wfs.inodeToPath.Lookup(util.FullPath("/dst.txt"), 1, false, false, 0, true)
	srcHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, srcInode, &filer_pb.Entry{
		Name:       "src.txt",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, FileSize: 2500, Inode: srcInode},
		Content:    bytes.Repeat([]byte{'s'}, 2500),
	}, 0, 0)
	dstHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, dstInode, &filer_pb.Entry{
		Name:       "dst.txt",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, Inode: dstInode},
	}, 0, 0)
	t.Cleanup(dstHandle.dirtyPages.Destroy)
	var interrupt func()
	dstHandle.dirtyPages.randomWriter = &interruptingDirtyPages{DirtyPages: dstHandle.dirtyPages.randomWriter, interrupt: func() { interrupt() }}

	// The copy leaves out the first bytes, or the filer would do it. It goes by
	// 1024 bytes, and each of these steps is interrupted.
	const skip = 100
	var offset uint64
	for _, want := range []uint32{1024, 1024, 2500 - skip - 2048} {
		cancel := make(chan struct{})
		interrupt = func() { close(cancel) }
		written, status := wfs.CopyFileRange(cancel, &fuse.CopyFileRangeIn{
			FhIn:   uint64(srcHandle.fh),
			FhOut:  uint64(dstHandle.fh),
			OffIn:  skip + offset,
			OffOut: offset,
			Len:    2500 - skip - offset,
		})
		if status != fuse.OK || written != want {
			t.Fatalf("CopyFileRange at %d = %d, %v; want %d", offset, written, status, want)
		}
		offset += uint64(written)
		if size := dstHandle.GetEntry().GetEntry().GetAttributes().GetFileSize(); size != offset || !dstHandle.dirtyMetadata.Load() {
			t.Fatalf("destination size = %d, dirty = %v, want %d to be stored", size, dstHandle.dirtyMetadata.Load(), offset)
		}
	}

	cancel := make(chan struct{})
	close(cancel)
	if written, status := wfs.CopyFileRange(cancel, &fuse.CopyFileRangeIn{FhIn: uint64(srcHandle.fh), FhOut: uint64(dstHandle.fh), OffIn: skip, Len: 2500 - skip}); status != fuse.EINTR || written != 0 {
		t.Fatalf("CopyFileRange interrupted before it began = %d, %v; want EINTR", written, status)
	}
}

// A signal that ends the filer's copy fails the call with EINTR, and the mount
// makes the copy when the program calls again.
func TestCopyFileRangeInterruptedAtTheFiler(t *testing.T) {
	wfs := newCopyRangeTestWFS()
	srcInode := wfs.inodeToPath.Lookup(util.FullPath("/src.txt"), 1, false, false, 0, true)
	dstInode := wfs.inodeToPath.Lookup(util.FullPath("/dst.txt"), 1, false, false, 0, true)
	srcHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, srcInode, &filer_pb.Entry{
		Name:       "src.txt",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, FileSize: 5, Inode: srcInode},
		Content:    []byte("hello"),
	}, 0, 0)
	dstHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, dstInode, &filer_pb.Entry{
		Name:       "dst.txt",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, Inode: dstInode},
	}, 0, 0)
	t.Cleanup(dstHandle.dirtyPages.Destroy)

	originalCopy := performServerSideWholeFileCopy
	t.Cleanup(func() { performServerSideWholeFileCopy = originalCopy })
	interrupted := make(chan struct{})
	copies := 0
	performServerSideWholeFileCopy = func(<-chan struct{}, *WFS, wholeFileServerCopyRequest) (*filer_pb.Entry, entryVersion, serverSideWholeFileCopyOutcome, error) {
		copies++
		close(interrupted)
		return nil, entryVersion{}, serverSideWholeFileCopyAmbiguous, context.Canceled
	}
	in := &fuse.CopyFileRangeIn{FhIn: uint64(srcHandle.fh), FhOut: uint64(dstHandle.fh), Len: 8}
	if written, status := wfs.CopyFileRange(interrupted, in); status != fuse.EINTR || written != 0 {
		t.Fatalf("interrupted CopyFileRange = %d, %v; want EINTR", written, status)
	}
	if written, status := wfs.CopyFileRange(make(chan struct{}), in); status != fuse.OK || written != 5 {
		t.Fatalf("CopyFileRange called again = %d, %v; want 5", written, status)
	}
	if copies != 1 || !dstHandle.dirtyContent {
		t.Fatalf("the filer was asked %d times, buffered here = %v; want the mount to copy the second time", copies, dstHandle.dirtyContent)
	}
}

// A copy of manifests that a signal ended cannot be told apart from a peer's
// at the flush, so it fails as before, and the mount does not copy it again.
func TestCopyFileRangeOfManifestsInterruptedAtTheFiler(t *testing.T) {
	wfs := newCopyRangeTestWFS()
	srcInode := wfs.inodeToPath.Lookup(util.FullPath("/src.txt"), 1, false, false, 0, true)
	dstInode := wfs.inodeToPath.Lookup(util.FullPath("/dst.txt"), 1, false, false, 0, true)
	srcHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, srcInode, &filer_pb.Entry{
		Name:       "src.txt",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, FileSize: 5, Inode: srcInode},
		Chunks:     []*filer_pb.FileChunk{{Fid: &filer_pb.FileId{VolumeId: 1, FileKey: 1, Cookie: 1}, Size: 5, IsChunkManifest: true}},
	}, 0, 0)
	dstHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, dstInode, &filer_pb.Entry{
		Name:       "dst.txt",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, Inode: dstInode},
	}, 0, 0)
	t.Cleanup(dstHandle.dirtyPages.Destroy)

	originalCopy := performServerSideWholeFileCopy
	t.Cleanup(func() { performServerSideWholeFileCopy = originalCopy })
	interrupted := make(chan struct{})
	performServerSideWholeFileCopy = func(<-chan struct{}, *WFS, wholeFileServerCopyRequest) (*filer_pb.Entry, entryVersion, serverSideWholeFileCopyOutcome, error) {
		close(interrupted)
		return nil, entryVersion{}, serverSideWholeFileCopyAmbiguous, context.Canceled
	}
	in := &fuse.CopyFileRangeIn{FhIn: uint64(srcHandle.fh), FhOut: uint64(dstHandle.fh), Len: 8}
	if written, status := wfs.CopyFileRange(interrupted, in); status != fuse.EIO || written != 0 {
		t.Fatalf("interrupted CopyFileRange = %d, %v; want EIO", written, status)
	}
	if dstHandle.interruptedCopy != nil {
		t.Fatal("a copy of manifests was kept to go over at the flush")
	}
}

// The filer may be storing the copy when a signal ends it. The program copies
// again, and its flush goes over that copy, but over no other change.
func TestFlushAfterAnInterruptedCopy(t *testing.T) {
	source, copied, written := flushConditionEntry(5, 6, 7), flushConditionEntry(8, 9, 10), flushConditionEntry(8, 9, 10)
	for i, c := range source.Chunks {
		copied.Chunks[i].ModifiedTsNs = c.ModifiedTsNs
	}
	inline := func(content string) *filer_pb.Entry {
		e := flushConditionEntry()
		e.Content = []byte(content)
		return e
	}
	chmodded, xattred := proto.Clone(copied).(*filer_pb.Entry), proto.Clone(copied).(*filer_pb.Entry)
	chmodded.Attributes.FileMode = 0600
	xattred.Extended = map[string][]byte{"xattr-user.note": []byte("x")}
	for _, tc := range []struct {
		name      string
		source    *filer_pb.Entry
		interrupt bool
		base      *filer_pb.Entry // what the handle's file was at the filer
		stored    *filer_pb.Entry // what it is at the flush
		want      fuse.Status
	}{
		{"the copy was stored", source, true, nil, copied, fuse.OK},
		{"the copy was stored inside the entry", inline("abc"), true, nil, inline("abc"), fuse.OK},
		{"a peer wrote as much", source, true, nil, written, fuse.EIO},
		{"a peer wrote as much inside the entry", inline("abc"), true, nil, inline("xyz"), fuse.EIO},
		{"the file had content since", source, true, flushConditionEntry(1), copied, fuse.EIO},
		{"a peer changed the mode since", source, true, nil, chmodded, fuse.EIO},
		{"a peer set an xattr since", source, true, nil, xattred, fuse.EIO},
		{"nothing was interrupted", source, false, nil, copied, fuse.EIO},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			fake := &contentFlushConditionFiler{entry: proto.Clone(tc.stored).(*filer_pb.Entry)}
			startFakeFiler(t, wfs, fake)
			srcInode := wfs.inodeToPath.Lookup(util.FullPath("/src"), 1, false, false, 0, true)
			src := proto.Clone(tc.source).(*filer_pb.Entry)
			src.Name, src.Attributes.Inode = "src", srcInode
			srcHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, srcInode, src, 0, 0)
			empty := flushConditionEntry()
			empty.Attributes.FileSize = 0
			wfs.mapPbIdFromFilerToLocal(empty)
			fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, 42, empty, 0, 0)
			t.Cleanup(fh.dirtyPages.Destroy)
			fh.RememberPath(util.FullPath("/dir/file"))

			if tc.interrupt {
				originalCopy := performServerSideWholeFileCopy
				t.Cleanup(func() { performServerSideWholeFileCopy = originalCopy })
				interrupted := make(chan struct{})
				performServerSideWholeFileCopy = func(<-chan struct{}, *WFS, wholeFileServerCopyRequest) (*filer_pb.Entry, entryVersion, serverSideWholeFileCopyOutcome, error) {
					close(interrupted)
					return nil, entryVersion{}, serverSideWholeFileCopyAmbiguous, context.Canceled
				}
				if _, status := wfs.CopyFileRange(interrupted, &fuse.CopyFileRangeIn{FhIn: uint64(srcHandle.fh), FhOut: uint64(fh.fh), Len: 3}); status != fuse.EINTR {
					t.Fatalf("interrupted CopyFileRange = %v, want EINTR", status)
				}
			}
			if tc.base != nil {
				wfs.mapPbIdFromFilerToLocal(tc.base)
				fh.baseEntry.Store(tc.base)
			}
			fh.UpdateEntry(func(e *filer_pb.Entry) {
				e.Chunks = flushConditionEntry(1).Chunks
				e.Attributes.FileSize = 3
			})
			fh.dirtyMetadata.Store(true)

			if status := wfs.doFlush(context.Background(), fh, 1000, 20, false, 0); status != tc.want {
				t.Fatalf("flush = %v, want %v", status, tc.want)
			}
			want := []uint64{1}
			if tc.want != fuse.OK {
				want = chunkFileKeys(tc.stored)
			}
			fake.mu.Lock()
			defer fake.mu.Unlock()
			if got := chunkFileKeys(fake.entry); !slices.Equal(got, want) || tc.want != fuse.OK && !bytes.Equal(fake.entry.Content, tc.stored.Content) {
				t.Fatalf("the filer holds chunks %v and %q, want %v", got, fake.entry.Content, want)
			}
			if tc.want == fuse.OK && fh.interruptedCopy != nil {
				t.Fatal("the handle still expects the copy, though its file has content now")
			}
		})
	}
}

func TestServerSideCopySkipsFencedDestination(t *testing.T) {
	wfs := newCopyRangeTestWFS()
	wfs.option.WritebackCache = true
	srcInode := wfs.inodeToPath.Lookup(util.FullPath("/src.txt"), 1, false, false, 0, true)
	dstInode := wfs.inodeToPath.Lookup(util.FullPath("/dst.txt"), 1, false, false, 0, true)
	srcHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, srcInode, &filer_pb.Entry{
		Name:       "src.txt",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, FileSize: 5, Inode: srcInode},
		Content:    []byte("hello"),
	}, 0, 0)
	dstHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, dstInode, &filer_pb.Entry{
		Name:       "dst.txt",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, Inode: dstInode},
	}, 0, 0)
	srcHandle.RememberPath("/src.txt")
	dstHandle.RememberPath("/dst.txt")
	dstHandle.writebackContentError.Store(true)

	originalCopy := performServerSideWholeFileCopy
	t.Cleanup(func() { performServerSideWholeFileCopy = originalCopy })
	performServerSideWholeFileCopy = func(<-chan struct{}, *WFS, wholeFileServerCopyRequest) (*filer_pb.Entry, entryVersion, serverSideWholeFileCopyOutcome, error) {
		t.Fatal("fenced destination must not publish through the filer copy")
		return nil, entryVersion{}, serverSideWholeFileCopyCommitted, nil
	}

	if _, handled, _ := wfs.tryServerSideWholeFileCopy(make(chan struct{}), &fuse.CopyFileRangeIn{
		FhIn:  uint64(srcHandle.fh),
		FhOut: uint64(dstHandle.fh),
		Len:   8,
	}, srcHandle, dstHandle); handled {
		t.Fatal("fenced destination should fall back to the streaming copy")
	}
}

func TestServerSideCopyNeedsASigningKeyWithAFilerTokenFile(t *testing.T) {
	tokenSource := security.FilerTokenSource(func(context.Context) (security.EncodedJwt, error) { return "t", nil })
	cases := []struct {
		name        string
		tokenSource security.FilerTokenSource
		signingKey  security.SigningKey
		wantTried   bool
	}{
		{name: "token file without signing key", tokenSource: tokenSource, wantTried: false},
		{name: "token file with signing key", tokenSource: tokenSource, signingKey: security.SigningKey("k"), wantTried: true},
		{name: "no token file, no signing key", wantTried: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wfs := newCopyRangeTestWFS()
			wfs.option.FilerTokenSource = tc.tokenSource
			savedJwt := filerHTTPJwt
			t.Cleanup(func() { filerHTTPJwt = savedJwt })
			filerHTTPJwt = func(isWrite bool) string {
				return string(security.GenJwtForFilerServer(tc.signingKey, 10))
			}
			srcInode := wfs.inodeToPath.Lookup(util.FullPath("/src.txt"), 1, false, false, 0, true)
			dstInode := wfs.inodeToPath.Lookup(util.FullPath("/dst.txt"), 1, false, false, 0, true)
			srcHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, srcInode, &filer_pb.Entry{
				Name:       "src.txt",
				Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, FileSize: 5, Inode: srcInode},
				Content:    []byte("hello"),
			}, 0, 0)
			dstHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, dstInode, &filer_pb.Entry{
				Name:       "dst.txt",
				Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, Inode: dstInode},
			}, 0, 0)
			srcHandle.RememberPath("/src.txt")
			dstHandle.RememberPath("/dst.txt")

			tried := false
			originalCopy := performServerSideWholeFileCopy
			t.Cleanup(func() { performServerSideWholeFileCopy = originalCopy })
			performServerSideWholeFileCopy = func(<-chan struct{}, *WFS, wholeFileServerCopyRequest) (*filer_pb.Entry, entryVersion, serverSideWholeFileCopyOutcome, error) {
				tried = true
				return nil, entryVersion{}, serverSideWholeFileCopyNotCommitted, errors.New("stub")
			}

			_, handled, status := wfs.tryServerSideWholeFileCopy(make(chan struct{}), &fuse.CopyFileRangeIn{
				FhIn:  uint64(srcHandle.fh),
				FhOut: uint64(dstHandle.fh),
				Len:   8,
			}, srcHandle, dstHandle)
			if tried != tc.wantTried {
				t.Fatalf("server-side copy tried=%v, want %v", tried, tc.wantTried)
			}
			if handled || status != fuse.OK {
				t.Fatalf("handled=%v status=%v, want a fallback to the streaming copy", handled, status)
			}
		})
	}
}

// The filer request of a server-side copy is signed with the filer key the
// process-wide configuration holds now, so a key rotation needs no remount.
func TestServerSideCopySignsWithTheCurrentFilerKey(t *testing.T) {
	wfs := newCopyRangeTestWFS()
	keys := []string{"first-filer-write-key", "second-filer-write-key"}
	for i, key := range keys {
		t.Setenv("WEED_JWT_FILER_SIGNING_KEY", key)
		token := wfs.filerCopyJWT()
		if _, err := security.DecodeJwt(security.SigningKey(key), token, &security.SeaweedFilerClaims{}); err != nil {
			t.Fatalf("copy token does not validate against the current key: %v", err)
		}
		other := keys[1-i]
		if _, err := security.DecodeJwt(security.SigningKey(other), token, &security.SeaweedFilerClaims{}); err == nil {
			t.Fatal("copy token still validates against the other key")
		}
	}
}

// Two copies in opposite directions between the same pair of files must not
// wait on each other's handle locks. The test holds the lower handle's lock so
// that the first copy queues for it and the second copy has to take its
// handle locks while the first one is still waiting for its own: with the
// destination locked before the source, each copy then holds its destination
// and waits for its source.
func TestCopyFileRangeInOppositeDirectionsDoesNotDeadlock(t *testing.T) {
	wfs := newCopyRangeTestWFS()
	var handles [2]*FileHandle
	for i, name := range []string{"a.txt", "b.txt"} {
		path := util.FullPath("/" + name)
		inode := wfs.inodeToPath.Lookup(path, 1, false, false, 0, true)
		handle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, &filer_pb.Entry{
			Name:       name,
			Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, FileSize: 5, Inode: inode},
			Content:    []byte("hello"),
		}, 0, 0)
		handle.RememberPath(path)
		t.Cleanup(handle.dirtyPages.Destroy)
		handles[i] = handle
	}
	low, high := handles[0], handles[1]
	if high.fh < low.fh {
		low, high = high, low
	}

	copyFromTo := func(src, dst *FileHandle) <-chan fuse.Status {
		done := make(chan fuse.Status, 1)
		go func() {
			_, status := wfs.CopyFileRange(make(chan struct{}), &fuse.CopyFileRangeIn{
				FhIn:  uint64(src.fh),
				FhOut: uint64(dst.fh),
				Len:   5,
			})
			done <- status
		}()
		return done
	}

	held := wfs.fhLockTable.AcquireLock("test", low.fh, util.ExclusiveLock)
	intoLow := copyFromTo(high, low)
	waitForBlockedCopyFileRange(t, 1)
	intoHigh := copyFromTo(low, high)
	waitForBlockedCopyFileRange(t, 2)
	wfs.fhLockTable.ReleaseLock(low.fh, held)

	for name, done := range map[string]<-chan fuse.Status{"into low": intoLow, "into high": intoHigh} {
		select {
		case status := <-done:
			if status != fuse.OK {
				t.Errorf("CopyFileRange (%s) status = %v, want OK", name, status)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("CopyFileRange (%s) did not finish: the two copies hold each other's handle locks", name)
		}
	}
}

// waitForBlockedCopyFileRange waits until n CopyFileRange calls are parked in
// a handle lock queue, which the lock table does not otherwise expose.
func waitForBlockedCopyFileRange(t *testing.T, n int) {
	t.Helper()
	buf := make([]byte, 1<<20)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		size := runtime.Stack(buf, true)
		if size == len(buf) { // the dump was cut short: look at all of it
			buf = make([]byte, 2*len(buf))
			continue
		}
		blocked := 0
		for _, stack := range strings.Split(string(buf[:size]), "\n\n") {
			if strings.Contains(stack, "mount.(*WFS).CopyFileRange(") && strings.Contains(stack, "sync.(*Cond).Wait") {
				blocked++
			}
		}
		if blocked >= n {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("%d CopyFileRange calls never blocked on a handle lock", n)
}

// countingDirtyPages counts the bytes it is given and keeps none.
type countingDirtyPages struct {
	page_writer.DirtyPages
	bytes int64
}

func (p *countingDirtyPages) AddPage(offset int64, data []byte, isSequential bool, tsNs int64) (int, error) {
	p.bytes += int64(len(data))
	return len(data), nil
}

// Asked for 4 GiB or more at once, a copy reports what it has copied.
func TestStreamingCopyOfMoreThan4GiBReportsWhatIsCopied(t *testing.T) {
	const size = 5 << 30
	wfs := newCopyRangeTestWFS()
	wfs.option.ChunkSizeLimit = 1 << 20
	wfs.copyBufferPool.New = func() any { return make([]byte, 1<<20) }
	srcInode := wfs.inodeToPath.Lookup(util.FullPath("/src.txt"), 1, false, false, 0, true)
	dstInode := wfs.inodeToPath.Lookup(util.FullPath("/dst.txt"), 1, false, false, 0, true)
	srcHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, srcInode, &filer_pb.Entry{
		Name:       "src.txt", // a hole from end to end
		Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, FileSize: size, Inode: srcInode},
	}, 0, 0)
	dstHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, dstInode, &filer_pb.Entry{
		Name:       "dst.txt",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, Inode: dstInode},
	}, 0, 0)
	t.Cleanup(dstHandle.dirtyPages.Destroy)
	pages := &countingDirtyPages{DirtyPages: dstHandle.dirtyPages.randomWriter}
	dstHandle.dirtyPages.randomWriter = pages

	written, status := wfs.CopyFileRange(make(chan struct{}), &fuse.CopyFileRangeIn{
		FhIn:  uint64(srcHandle.fh),
		FhOut: uint64(dstHandle.fh),
		Len:   size,
	})
	if status != fuse.OK || written == 0 || int64(written) != pages.bytes {
		t.Fatalf("CopyFileRange = %d, %v after copying %d bytes", written, status, pages.bytes)
	}
}
