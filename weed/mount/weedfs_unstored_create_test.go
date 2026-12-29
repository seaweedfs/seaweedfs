package mount

import (
	"context"
	"errors"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// fullBucketFiler stores nothing while refuse is set, as over a bucket's quota,
// and stores without its answer getting through while mute is.
type fullBucketFiler struct {
	*exclusiveCreateFiler
	refuse, mute atomic.Bool
}

func (s *fullBucketFiler) CreateEntry(ctx context.Context, r *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	if s.refuse.Load() {
		return &filer_pb.CreateEntryResponse{Error: "read only", ErrorCode: filer_pb.FilerError_READ_ONLY}, nil
	}
	resp, err := s.exclusiveCreateFiler.CreateEntry(ctx, r)
	if s.mute.Load() {
		return nil, status.Error(codes.Internal, "answer lost")
	}
	return resp, err
}

func (s *fullBucketFiler) ListEntries(r *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	if stored := s.stored("/f"); stored != nil && r.StartFromFileName == "" {
		return stream.Send(&filer_pb.ListEntriesResponse{Entry: stored, SnapshotTsNs: 1})
	}
	return nil
}

func closeFile(wfs *WFS, node, fh uint64) fuse.Status {
	cancel := make(chan struct{})
	status := wfs.Flush(cancel, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: node}, Fh: fh})
	wfs.Release(cancel, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: node}, Fh: fh})
	return status
}

// A file whose create the filer refused to the last is not there. Listed in a
// cached directory all the same, it was opened as one the filer has, and every
// flush of it was refused, also once the filer took writes again.
func TestCreateNeverStoredIsNotListed(t *testing.T) {
	fake := &fullBucketFiler{exclusiveCreateFiler: newExclusiveCreateFiler()}
	wfs, _ := newCreateTestWFS(t)
	startFakeFiler(t, wfs, fake)
	flags := uint32(syscall.O_RDWR | syscall.O_CREAT)

	fake.refuse.Store(true)
	first, second := &fuse.CreateOut{}, &fuse.OpenOut{}
	if st := wfs.Create(make(chan struct{}), createIn(flags), "f", first); st != fuse.OK {
		t.Fatalf("Create = %v, want OK until the close", st)
	}
	in := &fuse.OpenIn{InHeader: createIn(flags).InHeader, Flags: syscall.O_RDWR}
	in.NodeId = first.NodeId
	if st := wfs.Open(make(chan struct{}), in, second); st != fuse.OK {
		t.Fatalf("second open = %v", st)
	}
	lookup := func() fuse.Status {
		return wfs.Lookup(make(chan struct{}), &createIn(flags).InHeader, "f", &fuse.EntryOut{})
	}
	if st := closeFile(wfs, first.NodeId, first.Fh); st == fuse.OK {
		t.Fatal("the first close reported a file the filer refused as stored")
	}
	if st := lookup(); st != fuse.OK {
		t.Fatalf("lookup of a file still open = %v", st)
	}
	// The last to let go need not have tried to store it.
	wfs.ReleaseHandle(FileHandleId(second.Fh))
	if st := lookup(); st != fuse.ENOENT {
		t.Fatalf("lookup of a file that was never stored = %v, want ENOENT", st)
	}
	if !wfs.inodeToPath.IsChildrenCached("/") {
		t.Fatal("a create the filer refused dropped the listing of its directory")
	}

	fake.refuse.Store(false)
	again := &fuse.CreateOut{}
	if st := wfs.Create(make(chan struct{}), createIn(flags), "f", again); st != fuse.OK {
		t.Fatalf("Create once the filer takes writes = %v", st)
	}
	if st := closeFile(wfs, again.NodeId, again.Fh); st != fuse.OK {
		t.Fatalf("close once the filer takes writes = %v", st)
	}
	if fake.stored("/f") == nil {
		t.Fatal("the file is not on the filer")
	}
	if st := lookup(); st != fuse.OK {
		t.Fatalf("lookup of the stored file = %v", st)
	}
}

// With -writebackCache the filer's refusal comes after the last close.
func TestDeferredCreateNeverStoredIsNotListed(t *testing.T) {
	oldSleep := metadataFlushSleep
	metadataFlushSleep = func(context.Context, time.Duration) {}
	defer func() { metadataFlushSleep = oldSleep }()
	fake := &fullBucketFiler{exclusiveCreateFiler: newExclusiveCreateFiler()}
	wfs, _ := newCreateTestWFS(t)
	startFakeFiler(t, wfs, fake)
	wfs.option.WritebackCache, wfs.option.CacheDirForWrite = true, t.TempDir()
	wfs.startAsyncFlushWorkers(1)
	defer close(wfs.asyncFlushCh)

	fake.refuse.Store(true)
	created, in := &fuse.CreateOut{}, createIn(syscall.O_RDWR|syscall.O_CREAT)
	if st := wfs.Create(make(chan struct{}), in, "f", created); st != fuse.OK {
		t.Fatalf("Create = %v", st)
	}
	if st := closeFile(wfs, created.NodeId, created.Fh); st != fuse.OK {
		t.Fatalf("close = %v, want OK before the flush", st)
	}
	wfs.asyncFlushWg.Wait()
	if st := wfs.Lookup(make(chan struct{}), &in.InHeader, "f", &fuse.EntryOut{}); st != fuse.ENOENT {
		t.Fatalf("lookup of a file that was never stored = %v, want ENOENT", st)
	}
}

// A close that failed because no answer of the filer came through may have
// stored the file all the same: the name is not free before the filer says so.
func TestCreateStoredWithItsAnswerLostIsFound(t *testing.T) {
	oldSleep := metadataFlushSleep
	metadataFlushSleep = func(context.Context, time.Duration) {}
	defer func() { metadataFlushSleep = oldSleep }()
	fake := &fullBucketFiler{exclusiveCreateFiler: newExclusiveCreateFiler()}
	wfs, _ := newCreateTestWFS(t)
	startFakeFiler(t, wfs, fake)

	fake.mute.Store(true)
	created, in := &fuse.CreateOut{}, createIn(syscall.O_RDWR|syscall.O_CREAT)
	if st := wfs.Create(make(chan struct{}), in, "f", created); st != fuse.OK {
		t.Fatalf("Create = %v", st)
	}
	if st := closeFile(wfs, created.NodeId, created.Fh); st == fuse.OK {
		t.Fatal("the close reported success without an answer")
	}
	if fake.stored("/f") == nil {
		t.Fatal("the filer did not store the file")
	}
	wfs.Forget(created.NodeId, 1)
	if st := wfs.Lookup(make(chan struct{}), &in.InHeader, "f", &fuse.EntryOut{}); st != fuse.OK {
		t.Fatalf("lookup of a file the filer stored = %v", st)
	}
}

// An open can have read the entry off the handle when the last close gives the
// file up. It must not go on with that one.
func TestOpenDuringTheCloseOfACreateNeverStored(t *testing.T) {
	fake := &fullBucketFiler{exclusiveCreateFiler: newExclusiveCreateFiler()}
	wfs, _ := newCreateTestWFS(t)
	startFakeFiler(t, wfs, fake)
	fake.refuse.Store(true)
	created, in := &fuse.CreateOut{}, createIn(syscall.O_RDWR|syscall.O_CREAT)
	if st := wfs.Create(make(chan struct{}), in, "f", created); st != fuse.OK {
		t.Fatalf("Create = %v", st)
	}

	// The groups of a caller that does not own the file are looked up between
	// the two steps of its open.
	clearSupplementaryGroupCache()
	defer clearSupplementaryGroupCache()
	oldLookup, closed := lookupSupplementaryGroupIDs, false
	lookupSupplementaryGroupIDs = func(uint32) ([]string, error) {
		if !closed {
			closed = true
			closeFile(wfs, created.NodeId, created.Fh)
		}
		return nil, nil
	}
	defer func() { lookupSupplementaryGroupIDs = oldLookup }()
	open := &fuse.OpenIn{InHeader: in.InHeader, Flags: syscall.O_RDONLY}
	open.NodeId, open.Uid, open.Gid = created.NodeId, 321, 654
	st := wfs.Open(make(chan struct{}), open, &fuse.OpenOut{})
	if !closed {
		t.Fatal("the file was not closed during the open")
	}
	if st == fuse.OK {
		t.Fatal("opened a file that was never stored and that nothing has open")
	}
}

// The kernel keeps the listing it read while the file was open, and answers
// from it without asking the mount.
func TestCreateNeverStoredDropsTheKernelListing(t *testing.T) {
	fake := &fullBucketFiler{exclusiveCreateFiler: newExclusiveCreateFiler()}
	wfs, _ := newCreateTestWFS(t)
	startFakeFiler(t, wfs, fake)
	wfs.fuseServer = &fuse.Server{}
	dropped := make(chan uint64, 10)
	oldNotify := kernelInodeNotify
	kernelInodeNotify = func(_ *fuse.Server, inode uint64, off, _ int64) fuse.Status {
		if off == 0 {
			dropped <- inode
		}
		return fuse.OK
	}
	t.Cleanup(func() { kernelInodeNotify = oldNotify })

	fake.refuse.Store(true)
	created, in := &fuse.CreateOut{}, createIn(syscall.O_RDWR|syscall.O_CREAT)
	if st := wfs.Create(make(chan struct{}), in, "f", created); st != fuse.OK {
		t.Fatalf("Create = %v", st)
	}
	if st := closeFile(wfs, created.NodeId, created.Fh); st == fuse.OK {
		t.Fatal("the close reported a file the filer refused as stored")
	}
	select {
	case inode := <-dropped:
		if inode != in.NodeId {
			t.Fatalf("dropped the listing of inode %d, want the directory %d", inode, in.NodeId)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the kernel's listing still names the file")
	}
}

// Nor may a listing leave out such a file: the filer sends the mount no event
// of its own create.
func TestCreateStoredWithItsAnswerLostIsListed(t *testing.T) {
	oldSleep := metadataFlushSleep
	metadataFlushSleep = func(context.Context, time.Duration) {}
	defer func() { metadataFlushSleep = oldSleep }()
	fake := &fullBucketFiler{exclusiveCreateFiler: newExclusiveCreateFiler()}
	wfs, _ := newCreateTestWFS(t)
	startFakeFiler(t, wfs, fake)
	wfs.dhMap = NewDirectoryHandleToInode()
	wfs.metaCache.SetDropListingFn(wfs.inodeToPath.InvalidateChildrenCache)

	fake.mute.Store(true)
	created, in := &fuse.CreateOut{}, createIn(syscall.O_RDWR|syscall.O_CREAT)
	if st := wfs.Create(make(chan struct{}), in, "f", created); st != fuse.OK {
		t.Fatalf("Create = %v", st)
	}
	if st := closeFile(wfs, created.NodeId, created.Fh); st == fuse.OK {
		t.Fatal("the close reported success without an answer")
	}
	requireListing(t, listWholeDirectory(t, wfs, "/", 5000, nil), []string{"f"})
}

// A listing that was read before the filer stored the file, and is not cached
// yet, does not leave it out either.
func TestCreateStoredWithItsAnswerLostDuringAListing(t *testing.T) {
	oldSleep := metadataFlushSleep
	metadataFlushSleep = func(context.Context, time.Duration) {}
	defer func() { metadataFlushSleep = oldSleep }()
	fake := &fullBucketFiler{exclusiveCreateFiler: newExclusiveCreateFiler()}
	wfs, _ := newCreateTestWFS(t)
	startFakeFiler(t, wfs, fake)
	wfs.dhMap = NewDirectoryHandleToInode()
	wfs.metaCache.SetDropListingFn(wfs.inodeToPath.InvalidateChildrenCache)

	fake.mute.Store(true)
	created, in := &fuse.CreateOut{}, createIn(syscall.O_RDWR|syscall.O_CREAT)
	if st := wfs.Create(make(chan struct{}), in, "f", created); st != fuse.OK {
		t.Fatalf("Create = %v", st)
	}
	wfs.inodeToPath.InvalidateChildrenCache("/")
	if err := wfs.metaCache.BeginDirectoryBuild(t.Context(), "/"); err != nil {
		t.Fatal(err)
	}
	if st := closeFile(wfs, created.NodeId, created.Fh); st == fuse.OK {
		t.Fatal("the close reported success without an answer")
	}
	if err := wfs.metaCache.CompleteDirectoryBuild(t.Context(), "/", 1, nil); !errors.Is(err, meta_cache.ErrDirectoryBuildDiscarded) {
		t.Fatalf("the listing read before was cached: %v", err)
	}
	if err := wfs.metaCache.AbortDirectoryBuild(t.Context(), "/"); err != nil {
		t.Fatal(err)
	}
	requireListing(t, listWholeDirectory(t, wfs, "/", 5000, nil), []string{"f"})
}
