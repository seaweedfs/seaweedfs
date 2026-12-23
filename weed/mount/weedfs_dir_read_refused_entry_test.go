package mount

import (
	"context"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type refusingSink struct {
	benchSink
	refuse  string
	refused chan struct{}
}

func (s *refusingSink) AddEntryPlus(entry fuse.DirEntry) *fuse.EntryOut {
	if entry.Name == s.refuse {
		close(s.refused)
		return nil
	}
	return s.benchSink.AddEntryPlus(entry)
}

// A directory the reply has no room for gives its reference back. The last one
// queues a purge with the metadata cache, and waits while that queue is full.
// The listing must not hold the cache's lock then: what is ahead in the queue
// may need it.
func TestListedDirectoryThatDoesNotFitLetsGoOfTheCache(t *testing.T) {
	ctx, dir := context.Background(), util.FullPath("/dir")
	wfs := newBenchWFS(t, dir, 1)
	child := func(name string) *filer.Entry {
		return &filer.Entry{FullPath: dir.Child(name), Attr: filer.Attr{Mode: os.ModeDir | 0o755, Mtime: time.Now(), Crtime: time.Now()}}
	}
	if err := wfs.metaCache.InsertEntry(ctx, child("sub"), 0); err != nil {
		t.Fatalf("insert: %v", err)
	}
	inode, _ := wfs.inodeToPath.GetInode(dir)
	dh, _ := wfs.AcquireDirectoryHandle()
	defer wfs.ReleaseDirectoryHandle(dh)

	release, filled := make(chan struct{}), make(chan struct{})
	var queued atomic.Int32
	wfs.metaCache.DiscardDirectoryBuilds(func() { <-release })
	go func() {
		defer close(filled)
		for range 300 {
			wfs.metaCache.DiscardDirectoryBuilds(nil)
			queued.Add(1)
		}
	}()
	for last := int32(0); last == 0 || last != queued.Load(); time.Sleep(20 * time.Millisecond) {
		last = queued.Load()
	}

	sink := &refusingSink{benchSink: benchSink{plus: true, takesRef: true, sinkLimit: 16}, refuse: "sub", refused: make(chan struct{})}
	listed, inserted := make(chan fuse.Status, 1), make(chan error, 1)
	go func() {
		listed <- wfs.doReadDirectory(ctx, &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: inode}, Fh: uint64(dh), Size: 1 << 20}, sink, true)
	}()
	<-sink.refused
	go func() { inserted <- wfs.metaCache.InsertEntry(ctx, child("later"), 0) }()
	select {
	case err := <-inserted:
		if err != nil {
			t.Errorf("insert during the listing: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Error("the listing waits for the cache's queue and holds the cache's lock")
	}
	close(release)
	if code := <-listed; code != fuse.OK {
		t.Errorf("readdirplus: %v", code)
	}
	<-filled
	if wfs.inodeToPath.HasPath(dir.Child("sub")) {
		t.Error("the table has the entry the kernel never got")
	}
}
