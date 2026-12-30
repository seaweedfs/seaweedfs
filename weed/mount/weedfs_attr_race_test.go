package mount

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// TestAttrChunkRace guards the locking around an open handle's chunk slice.
//
// With writebackCache, async upload workers append chunks to an open file
// handle's shared entry under the LockedEntry lock (FileHandle.AddChunks),
// while metadata ops compute the file size by iterating entry.Chunks. SetAttr
// and GetAttr used to read that slice without the LockedEntry lock, so a
// concurrent append that reallocated the backing array produced a torn slice
// read and a nil pointer dereference in filer.TotalSize. Run under -race.
func TestAttrChunkRace(t *testing.T) {
	wfs := &WFS{
		option:         &Option{WritebackCache: true},
		inodeToPath:    NewInodeToPath(util.FullPath("/"), 0),
		fhMap:          NewFileHandleToInode(),
		fhLockTable:    util.NewLockTable[FileHandleId](),
		openMtimeCache: make(map[uint64][2]int64, 8),
	}

	const inode = uint64(42)
	fullPath := util.FullPath("/dir/sample.txt")
	wfs.inodeToPath.Lookup(fullPath, 1, false, false, inode, true)

	entry := &filer_pb.Entry{
		Name:       "sample.txt",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644},
	}
	chunkGroup, err := filer.NewChunkGroup(nil, nil, nil, 1, nil, nil)
	if err != nil {
		t.Fatalf("NewChunkGroup: %v", err)
	}
	fh := &FileHandle{
		fh:              FileHandleId(1),
		inode:           inode,
		wfs:             wfs,
		entry:           &LockedEntry{Entry: entry},
		entryChunkGroup: chunkGroup,
	}
	// The upload worker below represents pending local content writes,
	// so metadata remains on the handle until their normal flush.
	fh.dirtyMetadata.Store(true)
	fh.dirtyPages = newPageWriter(fh, 1<<20)
	wfs.fhMap.inode2fh[inode] = fh
	wfs.fhMap.fh2inode[fh.fh] = inode

	const iterations = 2000
	var wg sync.WaitGroup
	wg.Add(3)

	// Async uploader: append chunks, reallocating the backing array.
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			fh.AddChunks([]*filer_pb.FileChunk{{FileId: "x", Offset: int64(i), Size: 1}})
		}
	}()

	// SetAttr: mtime-only recomputes FileSize by iterating chunks; a shrinking
	// size takes the truncate path that rewrites entry.Chunks under the lock.
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			in := &fuse.SetAttrIn{}
			in.NodeId = inode
			if i%2 == 0 {
				in.Valid = fuse.FATTR_MTIME
				in.Mtime = uint64(i)
			} else {
				in.Valid = fuse.FATTR_SIZE
				in.Size = uint64(i % 8)
			}
			var out fuse.AttrOut
			wfs.SetAttr(nil, in, &out)
		}
	}()

	// GetAttr also computes FileSize by iterating chunks.
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			in := &fuse.GetAttrIn{}
			in.NodeId = inode
			var out fuse.AttrOut
			wfs.GetAttr(nil, in, &out)
		}
	}()

	wg.Wait()
}

// TestReadFromChunksRace guards the read path's chunk-slice access. The read
// path holds fh.entryLock (which excludes SetAttr) but not the LockedEntry lock
// the async uploader appends under, so readFromChunks used to compute FileSize
// and walk entry.Chunks while AddChunks reallocated the slice. Run under -race.
func TestReadFromChunksRace(t *testing.T) {
	wfs := &WFS{
		option:      &Option{},
		inodeToPath: NewInodeToPath(util.FullPath("/"), 0),
		fhMap:       NewFileHandleToInode(),
	}

	const inode = uint64(42)
	fullPath := util.FullPath("/dir/sample.txt")
	wfs.inodeToPath.Lookup(fullPath, 1, false, false, inode, true)

	// FileSize 0 forces readFromChunks down the filer.FileSize(chunks) branch.
	entry := &filer_pb.Entry{
		Name:       "sample.txt",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644},
	}
	chunkGroup, err := filer.NewChunkGroup(nil, nil, nil, 1, nil, nil)
	if err != nil {
		t.Fatalf("NewChunkGroup: %v", err)
	}
	fh := &FileHandle{
		fh:              FileHandleId(1),
		inode:           inode,
		wfs:             wfs,
		entry:           &LockedEntry{Entry: entry},
		entryChunkGroup: chunkGroup,
	}
	fh.dirtyPages = newPageWriter(fh, 1<<20)
	wfs.fhMap.inode2fh[inode] = fh
	wfs.fhMap.fh2inode[fh.fh] = inode

	const iterations = 2000
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			fh.AddChunks([]*filer_pb.FileChunk{{FileId: "x", Offset: int64(i), Size: 1}})
		}
	}()

	// A read past EOF returns before touching the volume tier, but only after
	// the racy size/chunk snapshot has run.
	go func() {
		defer wg.Done()
		buff := make([]byte, 16)
		for i := 0; i < iterations; i++ {
			fh.readFromChunks(buff, 1<<62)
		}
	}()

	wg.Wait()
}

// TestOpenFileChunkRace is TestAttrChunkRace for the other operations that take the size
// or the entry of an open file. A lookup and a listing held fh.entryLock at most, which
// the uploads do not take. Run under -race.
func TestOpenFileChunkRace(t *testing.T) {
	caller := fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}
	const name, size = "sample.txt", 1 << 20
	for op, run := range map[string]func(wfs *WFS, path util.FullPath, dirInode uint64, out *fuse.CreateOut, i int) fuse.Status{
		"Lookup": func(wfs *WFS, _ util.FullPath, dirInode uint64, _ *fuse.CreateOut, _ int) fuse.Status {
			return wfs.Lookup(nil, &fuse.InHeader{NodeId: dirInode, Caller: caller}, name, &fuse.EntryOut{})
		},
		// Only the handle still has a file that was stored, changed here, and then removed.
		"lookupEntry": func(wfs *WFS, path util.FullPath, _ uint64, out *fuse.CreateOut, _ int) fuse.Status {
			wfs.GetHandle(FileHandleId(out.Fh)).baseEntry.Store(&filer_pb.Entry{Name: name})
			if err := wfs.metaCache.DeleteEntry(context.Background(), path); err != nil {
				t.Error(err)
			}
			entry, _, status := wfs.lookupEntry(context.Background(), path)
			if status == fuse.OK && len(entry.Extended["xattr-user.a"]) != 0 { // its callers read them without a lock
				t.Error("an attribute nobody set")
			}
			return status
		},
		"ReadDirPlus": func(wfs *WFS, path util.FullPath, dirInode uint64, out *fuse.CreateOut, _ int) fuse.Status {
			dir, _ := path.DirAndName()
			wfs.inodeToPath.MarkChildrenCached(util.FullPath(dir))
			dhid, _ := wfs.AcquireDirectoryHandle()
			defer wfs.ReleaseDirectoryHandle(dhid)
			sink := &plusSink{}
			status := wfs.doReadDirectory(context.Background(), &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: dirInode, Caller: caller}, Fh: uint64(dhid)}, sink, true)
			if status == fuse.OK && !slices.Contains(sink.inodes, out.NodeId) {
				return fuse.ENOENT
			}
			return status
		},
		"SetAttr": func(wfs *WFS, _ util.FullPath, _ uint64, out *fuse.CreateOut, i int) fuse.Status {
			if i == 0 { // pages that a cut would have to flush first
				if _, status := wfs.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: out.NodeId, Caller: caller}, Fh: out.Fh, Size: 1, Flags: syscall.O_RDWR}, []byte("x")); status != fuse.OK {
					return status
				}
			}
			in := &fuse.SetAttrIn{}
			in.NodeId, in.Valid, in.Size = out.NodeId, fuse.FATTR_SIZE, size
			return wfs.SetAttr(nil, in, &fuse.AttrOut{})
		},
		"Fallocate": func(wfs *WFS, _ util.FullPath, _ uint64, out *fuse.CreateOut, i int) fuse.Status {
			return wfs.Fallocate(nil, &fuse.FallocateIn{InHeader: fuse.InHeader{NodeId: out.NodeId}, Fh: out.Fh, Length: size + uint64(i)})
		},
	} {
		t.Run(op, func(t *testing.T) {
			wfs, _, dir, dirInode := newPublishRaceWFS(t)
			wfs.option.WritebackCache = true
			wfs.dhMap = NewDirectoryHandleToInode()
			wfs.openMtimeCache = make(map[uint64][2]int64, 8)
			out := createDeferredFile(t, wfs, dirInode, name)
			fh := wfs.GetHandle(FileHandleId(out.Fh))
			fh.entry.Extended = make(map[string][]byte)

			var done atomic.Bool
			var lists atomic.Int32
			var uploads sync.WaitGroup
			uploads.Go(func() {
				for !done.Load() {
					fh.AddChunks([]*filer_pb.FileChunk{{FileId: "x", Size: 1}})
					fh.entry.UpdateEntry(func(entry *filer_pb.Entry) {
						entry.Extended["xattr-user.a"] = nil // as setxattr does
						if len(entry.Chunks) == 300 {        // a short list moves more often, and is walked faster
							entry.Chunks = nil
							lists.Add(1)
						}
					})
				}
			})
			for i := 0; i < 100 || lists.Load() < 20; i++ {
				if status := run(wfs, dir.Child(name), dirInode, out, i); status != fuse.OK {
					t.Errorf("%s = %v", op, status)
					break
				}
			}
			done.Store(true)
			uploads.Wait()
		})
	}
}
