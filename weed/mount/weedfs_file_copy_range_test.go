package mount

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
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
			wfs.option.FilerSigningKey = tc.signingKey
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
