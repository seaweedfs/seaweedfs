//go:build !freebsd

package mount

import (
	"context"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// lookupAnswerFiler signs its answers to lookups, as a filer does.
type lookupAnswerFiler struct {
	*hardLinkFiler
	// answering runs once, after the next lookup read the entry.
	answering func()
	unsigned  bool
	// updating, when set, runs before an update is stored, and updated after.
	updating, updated func()
}

func (s *lookupAnswerFiler) LookupDirectoryEntry(ctx context.Context, r *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	resp, err := s.hardLinkFiler.LookupDirectoryEntry(ctx, r)
	if resp != nil && !s.unsigned {
		resp.LogSignature = 7
	}
	if answering := s.answering; answering != nil {
		s.answering = nil
		answering()
	}
	return resp, err
}

func (s *lookupAnswerFiler) UpdateEntry(ctx context.Context, r *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	if s.updating != nil {
		s.updating()
	}
	resp, err := s.hardLinkFiler.UpdateEntry(ctx, r)
	if s.updated != nil {
		s.updated()
	}
	return resp, err
}

type lookupAnswerTest struct {
	*testing.T
	wfs   *WFS
	fake  *lookupAnswerFiler
	inode uint64
	mode  uint32
}

// newLookupAnswerTest has the file f of 100 bytes on a filer, in a directory
// that the mount does not cache and where nothing changed for an hour.
func newLookupAnswerTest(t *testing.T) *lookupAnswerTest {
	k := &lookupAnswerTest{T: t, wfs: newInvalidateTestWFS(t), inode: 42, mode: 0o644}
	k.fake = &lookupAnswerFiler{hardLinkFiler: &hardLinkFiler{records: map[string]*filer_pb.Entry{}, blobs: map[string]*filer_pb.Entry{}}}
	k.wfs.option.FilerMountRootPath = "/"
	k.wfs.openMtimeCache = make(map[uint64][2]int64)
	startFakeFiler(t, k.wfs, k.fake)
	k.peerWrites(1)
	k.lastChange(-time.Hour)
	return k
}

// lastChange has the last change in the directory that much later than now.
func (k *lookupAnswerTest) lastChange(d time.Duration) {
	k.wfs.lookupAnswers.changedIn("/f").Store(lookupAnswerNow() + int64(d))
}

// peerWrites has another client store f with that many chunks of 100 bytes,
// and returns the event.
func (k *lookupAnswerTest) peerWrites(chunks int) *filer_pb.SubscribeMetadataResponse {
	entry := &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{Inode: k.inode, FileMode: k.mode, Uid: 2000, Gid: 20, Crtime: 1, Mtime: int64(chunks)}}
	for i := 0; i < chunks; i++ {
		entry.Chunks = append(entry.Chunks, linkHandleChunk(uint64(i+1), int64(i)*100))
	}
	entry.Attributes.FileSize = filer.TotalSize(entry.Chunks)
	k.fake.mu.Lock()
	defer k.fake.mu.Unlock()
	old := k.fake.resolve("f")
	stored := k.fake.store(entry)
	return &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: stored.CommitTsNs, EventNotification: &filer_pb.EventNotification{OldEntry: old, NewEntry: stored, NewParentPath: "/"}}
}

// store has the filer store entry as it is.
func (k *lookupAnswerTest) store(entry *filer_pb.Entry) {
	k.fake.mu.Lock()
	defer k.fake.mu.Unlock()
	k.fake.store(entry)
}

func (k *lookupAnswerTest) hear(event *filer_pb.SubscribeMetadataResponse) {
	if err := k.wfs.metaCache.ApplyMetadataResponse(context.Background(), event, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
		k.Errorf("apply event: %v", err)
	}
	k.wfs.metaCache.WaitForEntryInvalidations()
}

func (k *lookupAnswerTest) truncate(size uint64) {
	in := &fuse.SetAttrIn{}
	in.NodeId, in.Valid, in.Size = k.inode, fuse.FATTR_SIZE, size
	if status := k.wfs.SetAttr(nil, in, &fuse.AttrOut{}); status != fuse.OK {
		k.Errorf("truncate: %v", status)
	}
}

func (k *lookupAnswerTest) lookup() {
	k.Helper()
	var out fuse.EntryOut
	if status := k.wfs.Lookup(nil, &fuse.InHeader{NodeId: 1}, "f", &out); status != fuse.OK || out.NodeId != k.inode {
		k.Fatalf("lookup: %v, inode %d", status, out.NodeId)
	}
}

// open opens f, however long after the lookup, and expects size bytes and that
// many requests to the filer. The caller is not one the mode bits name.
func (k *lookupAnswerTest) open(flags uint32, size uint64, asks int) {
	k.Helper()
	if answer := k.wfs.lookupAnswers.slot(k.inode).Load(); answer != nil && answer.at > 0 {
		// It lives a second longer: a slow machine is not what is tested.
		answer.at = lookupAnswerNow() + int64(time.Second)
	}
	k.openLate(flags, size, asks)
}

func (k *lookupAnswerTest) openLate(flags uint32, size uint64, asks int) {
	k.Helper()
	before := k.lookups()
	in, out := &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: k.inode}, Flags: flags}, &fuse.OpenOut{}
	if flags == syscall.O_RDONLY {
		in.Uid, in.Gid = 3000, 30
	}
	if status := k.wfs.Open(nil, in, out); status != fuse.OK {
		k.Fatalf("open: %v", status)
	}
	if got := filer.FileSize(k.wfs.GetHandle(FileHandleId(out.Fh)).GetEntry().GetEntry()); got != size {
		k.Errorf("opened a file of %d bytes, want %d", got, size)
	}
	if got := k.lookups() - before; got != asks {
		k.Errorf("the open asked the filer %d times, want %d", got, asks)
	}
	k.wfs.ReleaseHandle(FileHandleId(out.Fh))
}

func (k *lookupAnswerTest) lookups() int {
	k.fake.mu.Lock()
	defer k.fake.mu.Unlock()
	return k.fake.lookups
}

// The filer is asked once for a file that is looked up and opened to read.
func TestOpenTakesTheAnswerToItsLookup(t *testing.T) {
	k := newLookupAnswerTest(t)
	k.lookup()
	k.open(syscall.O_RDONLY, 100, 0)
	if asked := k.lookups(); asked != 1 {
		t.Errorf("the lookup asked the filer %d times, want 1", asked)
	}
	// The answer serves one open, also with the attributes still trusted.
	k.peerWrites(2)
	k.open(syscall.O_RDONLY, 200, 1)
	k.lookup()
	k.open(syscall.O_RDONLY, 200, 0)
}

// An open asks the filer when the answer could be out of date.
func TestOpenDoesNotTakeAnOldAnswer(t *testing.T) {
	t.Run("to write", func(t *testing.T) {
		k := newLookupAnswerTest(t)
		k.lookup()
		k.peerWrites(2)
		k.open(syscall.O_RDWR, 200, 1)
	})
	t.Run("late", func(t *testing.T) {
		k := newLookupAnswerTest(t)
		k.lookup()
		k.peerWrites(2)
		time.Sleep(lookupAnswerLife + time.Millisecond)
		k.openLate(syscall.O_RDONLY, 200, 1)
	})
	t.Run("after a peer's change", func(t *testing.T) {
		k := newLookupAnswerTest(t)
		k.lookup()
		k.hear(k.peerWrites(2))
		k.open(syscall.O_RDONLY, 200, 1)
	})
	t.Run("after a peer gave access", func(t *testing.T) {
		k := newLookupAnswerTest(t)
		k.mode = 0o600
		k.peerWrites(1)
		k.lookup()
		k.mode = 0o644
		k.hear(k.peerWrites(2))
		k.open(syscall.O_RDONLY, 200, 1)
	})
	t.Run("a peer gave access during the open", func(t *testing.T) {
		k := newLookupAnswerTest(t)
		k.mode = 0o600
		k.peerWrites(1)
		k.lookup()
		clearSupplementaryGroupCache()
		groups := lookupSupplementaryGroupIDs
		t.Cleanup(func() { lookupSupplementaryGroupIDs = groups })
		lookupSupplementaryGroupIDs = func(uint32) ([]string, error) {
			k.mode = 0o644
			k.hear(k.peerWrites(2))
			return nil, nil
		}
		k.open(syscall.O_RDONLY, 200, 1)
	})
	t.Run("a handle another open made meanwhile", func(t *testing.T) {
		k := newLookupAnswerTest(t)
		k.lookup()
		event := k.peerWrites(2)
		clearSupplementaryGroupCache()
		groups := lookupSupplementaryGroupIDs
		t.Cleanup(func() { lookupSupplementaryGroupIDs = groups })
		var other FileHandleId
		lookupSupplementaryGroupIDs = func(uint32) ([]string, error) {
			// from a filer with another signature, whose versions do not compare
			_, other, _, _ = k.wfs.fhMap.AcquireFileHandle(k.wfs, k.inode, k.fake.stored("f"), event.TsNs, 9)
			return nil, nil
		}
		k.open(syscall.O_RDONLY, 200, 0)
		k.wfs.ReleaseHandle(other)
	})
	t.Run("a handle another open made meanwhile, of a file the caller may not read", func(t *testing.T) {
		k := newLookupAnswerTest(t)
		k.lookup()
		k.mode = 0o600
		event := k.peerWrites(2)
		clearSupplementaryGroupCache()
		groups := lookupSupplementaryGroupIDs
		t.Cleanup(func() { lookupSupplementaryGroupIDs = groups })
		var other FileHandleId
		lookupSupplementaryGroupIDs = func(uint32) ([]string, error) {
			if other == 0 {
				_, other, _, _ = k.wfs.fhMap.AcquireFileHandle(k.wfs, k.inode, k.fake.stored("f"), event.TsNs, 7)
			}
			return nil, nil
		}
		k.wfs.lookupAnswers.slot(k.inode).Load().at = lookupAnswerNow() + int64(time.Second)
		in := &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: k.inode}, Flags: syscall.O_RDONLY}
		in.Uid, in.Gid = 3000, 30
		before := k.lookups()
		if status := k.wfs.Open(nil, in, &fuse.OpenOut{}); status != fuse.EACCES {
			t.Errorf("open: %v, want %v", status, fuse.EACCES)
		}
		if got := k.lookups() - before; got != 0 {
			t.Errorf("the open asked the filer %d times, want 0", got)
		}
		k.wfs.ReleaseHandle(other)
	})
	t.Run("a check that outlived the answer", func(t *testing.T) {
		k := newLookupAnswerTest(t)
		k.lookup()
		answer := k.wfs.lookupAnswers.slot(k.inode).Load()
		k.peerWrites(2)
		asked := k.lookups()
		clearSupplementaryGroupCache()
		groups := lookupSupplementaryGroupIDs
		t.Cleanup(func() { lookupSupplementaryGroupIDs = groups })
		lookupSupplementaryGroupIDs = func(uint32) ([]string, error) {
			if k.lookups() != asked {
				t.Error("the open asked the filer before the check: it did not take the answer")
			}
			answer.at = lookupAnswerNow() - int64(lookupAnswerLife) - 1
			return nil, nil
		}
		k.open(syscall.O_RDONLY, 200, 1)
	})
	t.Run("a peer's change during the open", func(t *testing.T) {
		k := newLookupAnswerTest(t)
		k.lookup()
		clearSupplementaryGroupCache()
		groups := lookupSupplementaryGroupIDs
		t.Cleanup(func() { lookupSupplementaryGroupIDs = groups })
		lookupSupplementaryGroupIDs = func(uint32) ([]string, error) {
			k.hear(k.peerWrites(2))
			return nil, nil
		}
		k.open(syscall.O_RDONLY, 200, 1)
	})
	t.Run("after a truncate here", func(t *testing.T) {
		k := newLookupAnswerTest(t)
		k.lookup()
		k.truncate(10)
		k.open(syscall.O_RDONLY, 10, 1)
	})
	t.Run("a truncate here during the lookup", func(t *testing.T) {
		k := newLookupAnswerTest(t)
		k.lookup()
		k.fake.answering = func() { k.truncate(10) }
		k.lookup()
		k.open(syscall.O_RDONLY, 10, 1)
	})
	t.Run("a truncate here not answered yet", func(t *testing.T) {
		k := newLookupAnswerTest(t)
		k.lookup()
		stored, answer, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
		k.fake.updated = func() { close(stored); <-answer }
		k.fake.answering = func() {
			go func() { defer close(done); k.truncate(10) }()
			<-stored
		}
		k.lookup()
		k.open(syscall.O_RDONLY, 10, 1)
		close(answer)
		<-done
	})
	t.Run("a truncate here that took long", func(t *testing.T) {
		k := newLookupAnswerTest(t)
		k.lookup()
		k.fake.updating = func() {
			k.lastChange(-time.Hour)
			k.lookup()
		}
		k.truncate(10)
		k.open(syscall.O_RDONLY, 10, 1)
	})
	for _, tc := range []struct {
		name  string
		since time.Duration
		asks  int
	}{{"a change in the directory", lookupAnswerQuiet - time.Second, 1}, {"no change in the directory", lookupAnswerQuiet + time.Second, 0}} {
		t.Run(tc.name, func(t *testing.T) {
			k := newLookupAnswerTest(t)
			k.lastChange(-tc.since)
			k.lookup()
			if kept := k.wfs.lookupAnswers.slot(k.inode).Load() != nil; kept != (tc.asks == 0) {
				t.Errorf("the lookup kept the answer: %v", kept)
			}
			k.open(syscall.O_RDONLY, 100, tc.asks)
		})
	}
	t.Run("a mount that has just started", func(t *testing.T) {
		var answers lookupAnswers
		if answers.quiet(&lookupAnswer{path: "/f", at: int64(lookupAnswerQuiet - time.Second)}) {
			t.Error("an answer serves an open before the mount listened for long enough")
		}
		if !answers.quiet(&lookupAnswer{path: "/f", at: int64(lookupAnswerQuiet + time.Second)}) {
			t.Error("a directory without any change is not quiet")
		}
	})
}

// A lookup leaves only answers behind that are small and that a change of the
// file is sure to end.
func TestLookupAnswersKept(t *testing.T) {
	inline := func(size int) func(k *lookupAnswerTest, entry *filer_pb.Entry) {
		return func(k *lookupAnswerTest, entry *filer_pb.Entry) {
			entry.Content, entry.Attributes.FileSize = make([]byte, size), uint64(size)
			k.store(entry)
		}
	}
	for _, tc := range []struct {
		name    string
		chunks  int
		prepare func(k *lookupAnswerTest, entry *filer_pb.Entry)
		asks    int
	}{
		{"most chunks", lookupAnswerMaxChunks, nil, 0},
		{"too many chunks", lookupAnswerMaxChunks + 1, nil, 1},
		{"most content", 0, inline(lookupAnswerMaxContent), 0},
		{"too much content", 0, inline(lookupAnswerMaxContent + 1), 1},
		{"large extended attributes", 1, func(k *lookupAnswerTest, entry *filer_pb.Entry) {
			entry.Extended = map[string][]byte{"user.a": make([]byte, lookupAnswerMaxContent)}
			k.store(entry)
		}, 1},
		{"hard link", 1, func(k *lookupAnswerTest, entry *filer_pb.Entry) {
			entry.HardLinkId, entry.HardLinkCounter = []byte("0123456789abcdef\x01"), 2
			k.store(entry)
		}, 1},
		{"no filer's signature", 1, func(k *lookupAnswerTest, entry *filer_pb.Entry) { k.fake.unsigned = true }, 1},
		{"writes through the gateway", 1, func(k *lookupAnswerTest, entry *filer_pb.Entry) { k.wfs.option.SSES3CSIWrite = true }, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k := newLookupAnswerTest(t)
			event := k.peerWrites(tc.chunks)
			if tc.prepare != nil {
				tc.prepare(k, event.EventNotification.NewEntry)
			}
			k.lookup()
			k.open(syscall.O_RDONLY, filer.FileSize(k.fake.stored("f")), tc.asks)
		})
	}
	t.Run("open file", func(t *testing.T) {
		k := newLookupAnswerTest(t)
		k.lookup()
		var out fuse.OpenOut
		if status := k.wfs.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: k.inode}, Flags: syscall.O_RDONLY}, &out); status != fuse.OK {
			t.Fatalf("open: %v", status)
		}
		k.lookup()
		k.wfs.ReleaseHandle(FileHandleId(out.Fh))
		k.open(syscall.O_RDONLY, 100, 1)
	})
	t.Run("another file", func(t *testing.T) {
		k := newLookupAnswerTest(t)
		k.lookup()
		if k.wfs.lookupAnswers.take("/f", k.inode+uint64(len(k.wfs.lookupAnswers.answers))) != nil {
			t.Error("the answer serves an open of another inode")
		}
		if k.wfs.lookupAnswers.take("/g", k.inode) != nil {
			t.Error("the answer serves an open of another path")
		}
	})
}

// A handle whose entry is out of date is never there for another open to find.
func TestHandleNotPreparedIsNotInTheMap(t *testing.T) {
	k := newLookupAnswerTest(t)
	fh, _, existed, again := k.wfs.fhMap.acquireFileHandle(k.wfs, k.inode, k.fake.stored("f"), 1, 7, false, nil, func(*FileHandle) bool { return false })
	if fh != nil || existed || !again {
		t.Errorf("got the handle %v, existed %v, again %v", fh, existed, again)
	}
	if _, found := k.wfs.fhMap.FindFileHandle(k.inode); found {
		t.Error("the handle is in the map")
	}
}

// Every request that changes an entry ends the answer for it, whether or not
// the filer carries it out.
func TestChangesEndLookupAnswers(t *testing.T) {
	k := newLookupAnswerTest(t)
	k.lookup()
	ctx := context.Background()
	f := func() *filer_pb.Entry { return k.fake.stored("f") }
	rename := func(from, to util.FullPath) {
		var answerLost atomic.Bool
		k.wfs.sendRename(ctx, &filer_pb.StreamRenameEntryRequest{OldDirectory: "/", OldName: from.Name(), NewDirectory: "/", NewName: to.Name()},
			from, to, nil, &answerLost, func(*filer_pb.StreamRenameEntryResponse) error { return nil })
	}
	for _, tc := range []struct {
		name   string
		change func()
	}{
		{"update", func() { k.wfs.streamUpdateEntry(ctx, &filer_pb.UpdateEntryRequest{Directory: "/", Entry: f()}) }},
		{"create", func() { k.wfs.streamCreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: "/", Entry: f()}, nil) }},
		{"attributes", func() { k.truncate(10) }},
		{"link", func() { k.wfs.updateLinkSource("/", f(), f()) }},
		{"append", func() { k.wfs.appendToEntryOnce(ctx, &filer_pb.AppendToEntryRequest{Directory: "/", EntryName: "f"}) }},
		{"content", func() {
			var out fuse.OpenOut
			k.wfs.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: k.inode}, Flags: syscall.O_RDWR}, &out)
			fh := k.wfs.GetHandle(FileHandleId(out.Fh))
			k.wfs.createContentEntry(ctx, fh, &filer_pb.CreateEntryRequest{Directory: "/", Entry: f()}, f(), false, &contentPublication{}, &chunkFold{})
			k.wfs.ReleaseHandle(FileHandleId(out.Fh))
		}},
		{"copy", func() { k.wfs.copyEntryViaFiler(nil, wholeFileServerCopyRequest{srcPath: "/other/g", dstPath: "/f"}) }},
		{"rename out of the directory", func() { rename("/f", "/other/g") }},
		{"rename into the directory", func() { rename("/other/g", "/f") }},
		{"delete", func() {
			k.wfs.streamDeleteEntry(ctx, &filer_pb.DeleteEntryRequest{Directory: "/", Name: "f"}, nil, new(atomic.Bool))
		}},
	} {
		k.lastChange(-time.Hour)
		tc.change()
		if since := lookupAnswerNow() - k.wfs.lookupAnswers.changedIn("/f").Load(); since > int64(time.Minute) {
			t.Errorf("%s: an answer from before it still serves an open", tc.name)
		}
	}
}
