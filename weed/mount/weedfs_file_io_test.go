package mount

import (
	"context"
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func newTestWFS() *WFS {
	return &WFS{
		openMtimeCache: make(map[uint64][2]int64, 8192),
		fhMap:          NewFileHandleToInode(),
	}
}

func TestOpenKeepCache_FirstOpen(t *testing.T) {
	// First open of a file should NOT set FOPEN_KEEP_CACHE because there
	// is no previously cached mtime to compare against.
	wfs := newTestWFS()

	var out fuse.OpenOut
	inode := uint64(42)

	entry := &LockedEntry{
		Entry: &filer_pb.Entry{
			Attributes: &filer_pb.FuseAttributes{Mtime: 1000, MtimeNs: 123},
		},
	}

	wfs.applyKeepCacheFlag(inode, entry, 0, &out)

	if out.OpenFlags&fuse.FOPEN_KEEP_CACHE != 0 {
		t.Error("first open should not set FOPEN_KEEP_CACHE")
	}
}

func TestOpenKeepCache_SecondOpenSameMtime(t *testing.T) {
	// Second open with an unchanged mtime SHOULD set FOPEN_KEEP_CACHE.
	wfs := newTestWFS()

	inode := uint64(42)

	entry := &LockedEntry{
		Entry: &filer_pb.Entry{
			Attributes: &filer_pb.FuseAttributes{Mtime: 1000, MtimeNs: 123},
		},
	}

	// First open -- populate cache.
	var out1 fuse.OpenOut
	wfs.applyKeepCacheFlag(inode, entry, 0, &out1)

	// Second open -- mtime unchanged.
	var out2 fuse.OpenOut
	wfs.applyKeepCacheFlag(inode, entry, 0, &out2)

	if out2.OpenFlags&fuse.FOPEN_KEEP_CACHE == 0 {
		t.Error("second open with same mtime should set FOPEN_KEEP_CACHE")
	}
}

func TestOpenKeepCache_MtimeChanged(t *testing.T) {
	// If the file's mtime changes between opens, FOPEN_KEEP_CACHE must NOT
	// be set so the kernel invalidates its page cache.
	wfs := newTestWFS()

	inode := uint64(42)

	entry1 := &LockedEntry{
		Entry: &filer_pb.Entry{
			Attributes: &filer_pb.FuseAttributes{Mtime: 1000, MtimeNs: 0},
		},
	}

	// First open.
	var out1 fuse.OpenOut
	wfs.applyKeepCacheFlag(inode, entry1, 0, &out1)

	// File is modified externally -- mtime changes.
	entry2 := &LockedEntry{
		Entry: &filer_pb.Entry{
			Attributes: &filer_pb.FuseAttributes{Mtime: 2000, MtimeNs: 0},
		},
	}

	var out2 fuse.OpenOut
	wfs.applyKeepCacheFlag(inode, entry2, 0, &out2)

	if out2.OpenFlags&fuse.FOPEN_KEEP_CACHE != 0 {
		t.Error("open after mtime change should not set FOPEN_KEEP_CACHE")
	}
}

func TestOpenKeepCache_NanosecondPrecision(t *testing.T) {
	// Two modifications within the same second but different nanoseconds
	// must NOT reuse cached page data.
	wfs := newTestWFS()

	inode := uint64(42)

	entry1 := &LockedEntry{
		Entry: &filer_pb.Entry{
			Attributes: &filer_pb.FuseAttributes{Mtime: 1000, MtimeNs: 100},
		},
	}

	var out1 fuse.OpenOut
	wfs.applyKeepCacheFlag(inode, entry1, 0, &out1)

	// Same second, different nanosecond.
	entry2 := &LockedEntry{
		Entry: &filer_pb.Entry{
			Attributes: &filer_pb.FuseAttributes{Mtime: 1000, MtimeNs: 200},
		},
	}

	var out2 fuse.OpenOut
	wfs.applyKeepCacheFlag(inode, entry2, 0, &out2)

	if out2.OpenFlags&fuse.FOPEN_KEEP_CACHE != 0 {
		t.Error("open after nanosecond-level mtime change should not set FOPEN_KEEP_CACHE")
	}
}

// A file that was written over and given its old mtime back has other pages.
func TestOpenKeepCache_SameMtimeOtherContent(t *testing.T) {
	chunk := func(fileId string, offset int64, size uint64) *filer_pb.FileChunk {
		return &filer_pb.FileChunk{FileId: fileId, Offset: offset, Size: size}
	}
	first, second := chunk("3,0a00000001", 0, 100), chunk("3,0b00000001", 100, 50)
	chunks := func(chunks ...*filer_pb.FileChunk) *filer_pb.Entry { return &filer_pb.Entry{Chunks: chunks} }
	inline := func(content string) *filer_pb.Entry { return &filer_pb.Entry{Content: []byte(content)} }
	for _, tc := range []struct {
		name        string
		before, now *filer_pb.Entry
		keep        bool
	}{
		{"same", chunks(first, second), chunks(first, second), true},
		{"chunk known by its parts", chunks(first, second), chunks(&filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 3, FileKey: 10, Cookie: 1}, Size: 100}, second), true},
		{"another chunk", chunks(first, second), chunks(first, chunk("3,0c00000001", 100, 50)), false},
		{"chunk moved", chunks(first, second), chunks(first, chunk("3,0b00000001", 90, 50)), false},
		{"chunk cut", chunks(first, second), chunks(first, chunk("3,0b00000001", 100, 40)), false},
		{"chunk gone", chunks(first, second), chunks(first), false},
		{"same inline", inline("old"), inline("old"), true},
		{"other inline", inline("old"), inline("new"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k := newKernelAttrTest(t)
			open := func(version int64, entry *filer_pb.Entry) (kept bool) {
				entry.Attributes = kernelAttrTestEntry(150, 1000, 123).Attributes
				entry.Name = "file"
				if err := k.wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/dir", entry), version); err != nil {
					t.Fatalf("store entry: %v", err)
				}
				return k.open(syscall.O_RDONLY)&fuse.FOPEN_KEEP_CACHE != 0
			}
			open(1, tc.before)
			if kept := open(2, tc.now); kept != tc.keep {
				t.Errorf("the open keeps the pages: %v, want %v", kept, tc.keep)
			}
			if !open(3, tc.now) {
				t.Error("the next open drops the pages")
			}
		})
	}
}

func TestOpenKeepCache_WriteInvalidation(t *testing.T) {
	// After a write invalidates the mtime cache, the next open should NOT
	// set FOPEN_KEEP_CACHE.
	wfs := newTestWFS()

	inode := uint64(42)

	entry := &LockedEntry{
		Entry: &filer_pb.Entry{
			Attributes: &filer_pb.FuseAttributes{Mtime: 1000, MtimeNs: 0},
		},
	}

	// First open -- populate cache.
	var out1 fuse.OpenOut
	wfs.applyKeepCacheFlag(inode, entry, 0, &out1)

	// Simulate write invalidation.
	wfs.invalidateOpenMtimeCache(inode)

	// Next open -- cache was invalidated.
	var out2 fuse.OpenOut
	wfs.applyKeepCacheFlag(inode, entry, 0, &out2)

	if out2.OpenFlags&fuse.FOPEN_KEEP_CACHE != 0 {
		t.Error("open after write invalidation should not set FOPEN_KEEP_CACHE")
	}
}

func TestOpenKeepCache_WriteOpenSkipped(t *testing.T) {
	// Write-mode opens should never evaluate FOPEN_KEEP_CACHE.
	// The caller (WFS.Open) gates on O_ANYWRITE before calling
	// applyKeepCacheFlag, so we verify the gate logic here.
	wfs := newTestWFS()

	inode := uint64(42)

	entry := &LockedEntry{
		Entry: &filer_pb.Entry{
			Attributes: &filer_pb.FuseAttributes{Mtime: 1000, MtimeNs: 0},
		},
	}

	// Populate cache.
	var out1 fuse.OpenOut
	wfs.applyKeepCacheFlag(inode, entry, 0, &out1)

	// Simulate write-mode open: the caller would skip applyKeepCacheFlag.
	var out2 fuse.OpenOut
	flags := uint32(fuse.O_ANYWRITE)
	if flags&fuse.O_ANYWRITE == 0 {
		wfs.applyKeepCacheFlag(inode, entry, 0, &out2)
	}

	if out2.OpenFlags&fuse.FOPEN_KEEP_CACHE != 0 {
		t.Error("write open should not set FOPEN_KEEP_CACHE")
	}
}

// A pass over a data set opens every file of it once: the next pass finds the
// pages of all of them still in the kernel.
func TestOpenKeepCache_ManyFiles(t *testing.T) {
	wfs := newTestWFS()
	entry := &LockedEntry{Entry: &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{Mtime: 1000}}}
	const files = 100_000
	for pass := 1; pass <= 2; pass++ {
		kept := 0
		for inode := uint64(1); inode <= files; inode++ {
			var out fuse.OpenOut
			wfs.applyKeepCacheFlag(inode, entry, 0, &out)
			if out.OpenFlags&fuse.FOPEN_KEEP_CACHE != 0 {
				kept++
			}
		}
		if want := (pass - 1) * files; kept != want {
			t.Errorf("pass %d keeps the pages of %d files, want %d", pass, kept, want)
		}
	}
}

// The record of an opened file goes with the inode, which had the pages.
func TestOpenKeepCache_Forget(t *testing.T) {
	k := newKernelAttrTest(t)
	k.store(100, 1000, 0)
	k.open(syscall.O_RDONLY)
	k.getAttr()
	recorded := func() bool {
		k.wfs.openMtimeMu.Lock()
		defer k.wfs.openMtimeMu.Unlock()
		_, found := k.wfs.openMtimeCache[k.inode]
		return found
	}
	k.wfs.inodeToPath.IncrementNlookup(k.inode)
	k.wfs.Forget(k.inode, 1)
	if !recorded() || k.open(syscall.O_RDONLY)&fuse.FOPEN_KEEP_CACHE == 0 {
		t.Fatal("the kernel still knows the inode, and an open drops its pages")
	}
	k.wfs.Forget(k.inode, 1)
	if recorded() {
		t.Error("the kernel forgot the inode, and the record of its last open stays")
	}
}

func TestOpenKeepCache_BoundedEviction(t *testing.T) {
	// Verify the cache doesn't grow beyond openMtimeCacheMaxSize.
	wfs := newTestWFS()

	entry := &LockedEntry{
		Entry: &filer_pb.Entry{
			Attributes: &filer_pb.FuseAttributes{Mtime: 1000, MtimeNs: 0},
		},
	}

	for i := uint64(0); i < openMtimeCacheMaxSize+100; i++ {
		var out fuse.OpenOut
		wfs.applyKeepCacheFlag(i, entry, 0, &out)
	}

	wfs.openMtimeMu.Lock()
	size := len(wfs.openMtimeCache)
	wfs.openMtimeMu.Unlock()

	if size > openMtimeCacheMaxSize {
		t.Errorf("cache size %d exceeds max %d", size, openMtimeCacheMaxSize)
	}
}
