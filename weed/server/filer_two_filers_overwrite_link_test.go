package weed_server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// plainWrites replace the chunk of x.
var plainWrites = []struct {
	name  string
	write func(ctx context.Context, fs *FilerServer, dir, x string, old *filer_pb.Entry, chunks []*filer_pb.FileChunk) error
}{
	{"create", func(ctx context.Context, fs *FilerServer, dir, x string, _ *filer_pb.Entry, chunks []*filer_pb.FileChunk) error {
		return createThrough(ctx, fs, dir, &filer_pb.Entry{Name: x, Attributes: raceFileAttributes(), Chunks: chunks})
	}},
	{"create that covers the chunk", func(ctx context.Context, fs *FilerServer, dir, x string, old *filer_pb.Entry, chunks []*filer_pb.FileChunk) error {
		return createThrough(ctx, fs, dir, &filer_pb.Entry{Name: x, Attributes: raceFileAttributes(), Chunks: append(slices.Clone(old.Chunks), chunks...)})
	}},
	{"update", func(ctx context.Context, fs *FilerServer, dir, x string, old *filer_pb.Entry, chunks []*filer_pb.FileChunk) error {
		updated := proto.Clone(old).(*filer_pb.Entry)
		updated.Chunks = chunks
		_, err := fs.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{Directory: dir, Entry: updated})
		return err
	}},
	{"update that covers the chunk", func(ctx context.Context, fs *FilerServer, dir, x string, old *filer_pb.Entry, chunks []*filer_pb.FileChunk) error {
		updated := proto.Clone(old).(*filer_pb.Entry)
		updated.Chunks = append(updated.Chunks, chunks...)
		_, err := fs.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{Directory: dir, Entry: updated})
		return err
	}},
	{"HTTP upload", func(ctx context.Context, fs *FilerServer, dir, x string, _ *filer_pb.Entry, chunks []*filer_pb.FileChunk) error {
		r := httptest.NewRequest(http.MethodPut, dir+"/"+x, nil)
		_, err, _ := fs.saveMetaData(ctx, r, x, "", &operation.StorageOption{}, 4, nil, chunks, 4, nil)
		return err
	}},
	{"extracted file", func(ctx context.Context, fs *FilerServer, dir, x string, _ *filer_pb.Entry, chunks []*filer_pb.FileChunk) error {
		return fs.createExtractedEntry(ctx, overwriting(dir, x, chunks), &operation.StorageOption{})
	}},
	{"copy", func(ctx context.Context, fs *FilerServer, dir, x string, _ *filer_pb.Entry, chunks []*filer_pb.FileChunk) error {
		_, _, err := fs.commitCopiedEntry(ctx, overwriting(dir, x, chunks), nil, true, false, copyRequestPreconditions{}, 0)
		return err
	}},
	{"resumable upload", func(ctx context.Context, fs *FilerServer, dir, x string, _ *filer_pb.Entry, chunks []*filer_pb.FileChunk) error {
		return fs.createEntryAtOwner(ctx, overwriting(dir, x, chunks), 255)
	}},
}

func createThrough(ctx context.Context, fs *FilerServer, dir string, entry *filer_pb.Entry) error {
	resp, err := fs.CreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: dir, Entry: entry})
	if err == nil && resp.GetError() != "" {
		err = errors.New(resp.GetError())
	}
	return err
}

func overwriting(dir, x string, chunks []*filer_pb.FileChunk) *filer.Entry {
	now := time.Now()
	return &filer.Entry{FullPath: util.NewFullPath(dir, x), Attr: filer.Attr{Mtime: now, Crtime: now, Mode: 0644, FileSize: 4}, Chunks: chunks}
}

// checkChunks fails unless each name has one of the chunks, and x the last one.
func (r *linkedRound) checkChunks(x, link string, chunks ...string) {
	r.h.t.Helper()
	for name, want := range map[string][]string{x: chunks[len(chunks)-1:], link: chunks} {
		entry, err := r.lookup(r.h.addrA, name)
		if err != nil {
			r.h.t.Fatal(err)
		}
		if !slices.ContainsFunc(entry.GetChunks(), func(c *filer_pb.FileChunk) bool { return slices.Contains(want, c.GetFileIdString()) }) {
			r.h.t.Fatalf("%s has %v, want one of %v", name, entry.GetChunks(), want)
		}
	}
}

// checkDataLeft deletes the names one by one, and fails when a chunk goes while
// a name that is left still has it.
func (r *linkedRound) checkDataLeft(names ...string) {
	r.h.t.Helper()
	var deleted []string
	for i := 0; ; i++ {
		deleted = append(append(deleted, queuedDeletions(r.h.fsA.filer)...), queuedDeletions(r.h.fsB.filer)...)
		if i == len(names) {
			return
		}
		for _, left := range names[i:] {
			entry, err := r.lookup(r.h.addrA, left)
			if err != nil {
				r.h.t.Fatalf("%s is gone after %v were deleted: %v", left, names[:i], err)
			}
			for _, chunk := range entry.GetChunks() {
				if slices.Contains(deleted, chunk.GetFileIdString()) {
					r.h.t.Fatalf("chunk %s of %s was deleted, after %v were", chunk.GetFileIdString(), left, names[:i])
				}
			}
		}
		if err := r.unlink(r.h.addrA, names[i]); err != nil {
			r.h.t.Fatal(err)
		}
	}
}

// A write through B has read a file, and A gives the file its first hard link
// before the write is stored.
func TestFirstLinkOfAFileThatAnotherFilerWrites(t *testing.T) {
	for _, tc := range plainWrites {
		t.Run(tc.name, func(t *testing.T) {
			h := newLinkingFilers(t, newMapStore(t))
			r := h.newRound()
			x := r.nameOwnedBy("f", h.addrA)
			if err := r.create(h.addrA, &filer_pb.Entry{Name: x, Attributes: raceFileAttributes(), Chunks: raceChunk("5,1100000001")}, false); err != nil {
				t.Fatal(err)
			}
			old, err := r.lookup(h.addrA, x)
			if err != nil {
				t.Fatal(err)
			}
			pause := newPausePoint(util.NewFullPath(r.dir, x), nil)
			written := make(chan error, 1)
			go func() {
				written <- tc.write(context.WithValue(context.Background(), pauseKey{}, pause), h.fsB, r.dir, x, old, raceChunk("5,1200000001"))
			}()
			select {
			case <-pause.reached:
			case err := <-written: // A made the write
				written <- err
			}
			if _, err := r.linkEntry(h.addrA, 0, x, "w"); err != nil {
				t.Fatal(err)
			}
			close(pause.resume)
			if err := <-written; err != nil {
				t.Fatal(err)
			}
			r.checkChunks(x, "w", "5,1100000001", "5,1200000001")
			r.checkDataLeft(x, "w")
		})
	}
}

// With nothing held: whichever comes first, no name loses its data.
func TestFirstLinksAndWritesAtOnceThroughTwoFilers(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	for round := range 5 * len(plainWrites) {
		tc := plainWrites[round%len(plainWrites)]
		r := h.newFile(0)
		old, err := r.lookup(h.addrA, "x")
		if err != nil {
			t.Fatal(err)
		}
		oldChunk := old.Chunks[0].GetFileIdString()
		newChunk := "6," + oldChunk[2:]
		var wg sync.WaitGroup
		var writeErr, linkErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			writeErr = tc.write(context.Background(), h.fsB, r.dir, "x", old, raceChunk(newChunk))
		}()
		go func() { defer wg.Done(); _, linkErr = r.linkEntry(h.addrA, 0, "x", "w") }()
		wg.Wait()
		if writeErr != nil || linkErr != nil {
			t.Fatalf("%s: %v, link: %v", tc.name, writeErr, linkErr)
		}
		r.checkChunks("x", "w", oldChunk, newChunk)
		r.checkDataLeft("x", "w")
	}
}

// Only a write that deletes chunks another name may get goes to the write owner.
func TestWritesThatStayOnTheFiler(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	r := h.newRound()
	for _, tc := range []struct {
		name   string
		stored *filer_pb.Entry
		chunks []*filer_pb.FileChunk
		stays  bool
	}{
		{name: "new file", chunks: raceChunk("5,2100000001"), stays: true},
		{name: "over inline content", stored: &filer_pb.Entry{Content: []byte("text")}, chunks: raceChunk("5,2200000001"), stays: true},
		{name: "same chunks", stored: &filer_pb.Entry{Chunks: raceChunk("5,2300000001")}, chunks: raceChunk("5,2300000001"), stays: true},
		{name: "other chunks", stored: &filer_pb.Entry{Chunks: raceChunk("5,2400000001")}, chunks: raceChunk("5,2500000001")},
		{name: "no chunks", stored: &filer_pb.Entry{Chunks: raceChunk("5,2600000001")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := r.nameOwnedBy("f", h.addrA)
			if tc.stored != nil {
				tc.stored.Name, tc.stored.Attributes = x, raceFileAttributes()
				if err := r.create(h.addrA, tc.stored, false); err != nil {
					t.Fatal(err)
				}
			}
			throughB := newPausePoint(util.NewFullPath(r.dir, x), nil)
			close(throughB.resume)
			ctx := context.WithValue(context.Background(), pauseKey{}, throughB)
			if err := createThrough(ctx, h.fsB, r.dir, &filer_pb.Entry{Name: x, Attributes: raceFileAttributes(), Chunks: tc.chunks}); err != nil {
				t.Fatal(err)
			}
			stayed := false
			select {
			case <-throughB.reached:
				stayed = true
			default:
			}
			if stayed != tc.stays {
				t.Errorf("stored by the filer that got it: %v, want %v", stayed, tc.stays)
			}
			if entry, err := r.lookup(h.addrA, x); err != nil || len(entry.Chunks) != len(tc.chunks) {
				t.Errorf("stored %v, %v", entry, err)
			}
			if err := r.unlink(h.addrA, x); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// While the rings disagree, a filer refuses an overwrite that was passed on to
// it as the owner, and the file stays.
func TestForwardedOverwriteRefusedByNonOwner(t *testing.T) {
	slack := notWriteOwnerRetrySlack
	notWriteOwnerRetrySlack = 200 * time.Millisecond
	t.Cleanup(func() { notWriteOwnerRetrySlack = slack })

	h := newLinkingFilers(t, newMapStore(t))
	r := h.newRound()
	x := r.nameOwnedBy("f", h.addrB)
	if err := r.create(h.addrB, &filer_pb.Entry{Name: x, Attributes: raceFileAttributes(), Chunks: raceChunk("5,3100000001")}, false); err != nil {
		t.Fatal(err)
	}
	old, err := r.lookup(h.addrB, x)
	if err != nil {
		t.Fatal(err)
	}
	setRing(h.fsB, time.Minute, []pb.ServerAddress{h.addrA}, []pb.ServerAddress{h.addrA, h.addrB})
	for _, tc := range plainWrites {
		if err := tc.write(context.Background(), h.fsA, r.dir, x, old, raceChunk("5,3200000001")); !filer_pb.IsNotWriteOwner(err) {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
	if entry, err := r.lookup(h.addrA, x); err != nil || !proto.Equal(entry.Chunks[0], old.Chunks[0]) {
		t.Errorf("a refused write changed the file: %v, %v", entry, err)
	}
	if deleted := append(queuedDeletions(h.fsA.filer), queuedDeletions(h.fsB.filer)...); len(deleted) > 0 {
		t.Errorf("refused writes deleted %v", deleted)
	}
}

// A filer also refuses an overwrite that was passed on to it when it does not
// know yet that the owner in its own ring runs on its store.
func TestForwardedOverwriteRefusedBeforeTheOwnersStoreIsKnown(t *testing.T) {
	slack := notWriteOwnerRetrySlack
	notWriteOwnerRetrySlack = 200 * time.Millisecond
	t.Cleanup(func() { notWriteOwnerRetrySlack = slack })

	h := newLinkingFilers(t, newMapStore(t))
	r := h.newRound()
	x := r.nameOwnedBy("f", h.addrB)
	if err := r.create(h.addrB, &filer_pb.Entry{Name: x, Attributes: raceFileAttributes(), Chunks: raceChunk("5,3300000001")}, false); err != nil {
		t.Fatal(err)
	}
	old, err := r.lookup(h.addrB, x)
	if err != nil {
		t.Fatal(err)
	}
	setRing(h.fsB, time.Minute, []pb.ServerAddress{h.addrA}, []pb.ServerAddress{h.addrA, h.addrB})
	h.fsB.filer.MetaAggregator = filer.NewMetaAggregator(h.fsB.filer, h.addrB, h.dial)
	t.Cleanup(h.fsB.filer.MetaAggregator.Shutdown)
	for _, tc := range plainWrites {
		if err := tc.write(context.Background(), h.fsA, r.dir, x, old, raceChunk("5,3400000001")); !filer_pb.IsNotWriteOwner(err) {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
	if entry, err := r.lookup(h.addrA, x); err != nil || !proto.Equal(entry.Chunks[0], old.Chunks[0]) {
		t.Errorf("a refused write changed the file: %v, %v", entry, err)
	}
}

// A copy checks the file it replaces, and the write owner stores the copy only
// over that file.
func TestForwardedCopyChecksTheDestination(t *testing.T) {
	size := int64(4)
	for _, tc := range []struct {
		name          string
		preconditions copyRequestPreconditions
		refused       bool
		want          string
	}{
		{name: "any size", want: "5,4200000001"},
		{name: "size given", preconditions: copyRequestPreconditions{dstSize: &size}, refused: true, want: "5,4300000001"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newLinkingFilers(t, newMapStore(t))
			r := h.newRound()
			x := r.nameOwnedBy("f", h.addrA)
			if err := r.create(h.addrA, &filer_pb.Entry{Name: x, Attributes: raceFileAttributes(), Chunks: raceChunk("5,4100000001")}, false); err != nil {
				t.Fatal(err)
			}
			// The copy has checked the file by the time A gets it.
			changed := overwriting(r.dir, x, raceChunk("5,4300000001"))
			changed.FileSize = 9
			var forwarded atomic.Int32
			h.callsA.onForwardedWrite(func() {
				if forwarded.Add(1) > 1 {
					return
				}
				if err := h.fsA.filer.CreateEntry(context.Background(), changed, nil, false, false, nil, false, 255); err != nil {
					t.Error(err)
				}
			})
			code, stored, err := h.fsB.commitCopiedEntry(context.Background(), overwriting(r.dir, x, raceChunk("5,4200000001")), nil, true, false, tc.preconditions, 0)
			if forwarded.Load() == 0 {
				t.Fatal("the copy was not sent to the write owner")
			}
			if (err != nil) != tc.refused || (code == http.StatusPreconditionFailed) != tc.refused || stored == tc.refused {
				t.Errorf("answer %d, stored %v, %v", code, stored, err)
			}
			if entry, err := r.lookup(h.addrA, x); err != nil || entry.Chunks[0].GetFileIdString() != tc.want {
				t.Errorf("the file has %v, %v, want %s", entry, err, tc.want)
			}
		})
	}
}

// A data-only copy finds a file at its destination that is gone when the write
// owner gets the copy. The file it then creates has nothing of the one before.
func TestForwardedDataCopyOverAFileThatIsGone(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	r := h.newRound()
	x := r.nameOwnedBy("f", h.addrA)
	path := util.NewFullPath(r.dir, x)
	gone := overwriting(r.dir, x, raceChunk("5,4400000001"))
	gone.Uid, gone.Inode, gone.Extended = 1234, 77, map[string][]byte{"of": []byte("gone")}
	gone.Remote = &filer_pb.RemoteEntry{StorageName: "gone", RemoteSize: 4}
	if err := h.fsA.filer.CreateEntry(context.Background(), gone, nil, false, false, nil, false, 255); err != nil {
		t.Fatal(err)
	}
	var forwarded atomic.Int32
	h.callsA.onForwardedWrite(func() {
		if forwarded.Add(1) == 1 {
			if err := h.fsA.filer.Store.DeleteEntry(context.Background(), path); err != nil {
				t.Error(err)
			}
		}
	})
	if _, _, err := h.fsB.commitCopiedEntry(context.Background(), overwriting(r.dir, x, raceChunk("5,4500000001")), nil, true, true, copyRequestPreconditions{}, 0); err != nil {
		t.Fatal(err)
	}
	if forwarded.Load() == 0 {
		t.Fatal("the copy was not sent to the write owner")
	}
	entry, err := h.fsA.filer.FindEntry(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	if len(entry.Chunks) != 1 || entry.Chunks[0].GetFileIdString() != "5,4500000001" {
		t.Errorf("the file has %v", entry.Chunks)
	}
	if entry.Uid == gone.Uid || entry.Inode == gone.Inode || len(entry.Extended) > 0 || entry.Remote != nil {
		t.Errorf("metadata of the file that is gone: uid %d, inode %d, extended %v, remote %v", entry.Uid, entry.Inode, entry.Extended, entry.Remote)
	}
}

// The filer becomes the write owner itself after it released the path. A file
// that the caller has read may have a link by then.
func TestOverwriteWhenTheOwnerChanges(t *testing.T) {
	for _, checked := range []bool{false, true} {
		t.Run(fmt.Sprintf("checked=%v", checked), func(t *testing.T) {
			h := newLinkingFilers(t, newMapStore(t))
			r := h.newRound()
			x := r.nameOwnedBy("f", h.addrA)
			if err := r.create(h.addrA, &filer_pb.Entry{Name: x, Attributes: raceFileAttributes(), Chunks: raceChunk("5,5100000001")}, false); err != nil {
				t.Fatal(err)
			}
			var existing *filer.Entry
			if checked {
				var err error
				if existing, err = h.fsB.filer.FindEntry(context.Background(), util.NewFullPath(r.dir, x)); err != nil {
					t.Fatal(err)
				}
			}
			unlock := func() {
				if _, err := r.linkEntry(h.addrA, 0, x, "w"); err != nil {
					t.Error(err)
				}
				setRing(h.fsB, 0, []pb.ServerAddress{h.addrB})
			}
			unlocked, err := h.fsB.createEntryOverLinkable(context.Background(), unlock, overwriting(r.dir, x, raceChunk("5,5200000001")), existing, false, false, 255)
			if !unlocked || errors.Is(err, filer_pb.ErrPreconditionFailed) != checked || (err != nil) != checked {
				t.Fatalf("unlocked %v, %v", unlocked, err)
			}
			if deleted := append(queuedDeletions(h.fsA.filer), queuedDeletions(h.fsB.filer)...); slices.Contains(deleted, "5,5100000001") {
				t.Errorf("deleted %v, which w has", deleted)
			}
			if entry, err := r.lookup(h.addrA, "w"); err != nil || len(entry.Chunks) != 1 {
				t.Errorf("w has %v, %v", entry, err)
			}
		})
	}
}

// The bucket is deleted while a write through B is on its way to the write
// owner of the file: A, or B itself when the ring changes meanwhile. The write
// fails with the same error either way. B has sent and stored nothing in the
// second case, so the chunks of the write can go.
func TestOverwriteWhenTheBucketIsDeleted(t *testing.T) {
	const bucket, chunk = "/test-buckets/b", "5,6200000001"
	upload := func(fs *FilerServer, x string, _ *filer.Entry) (bool, error) {
		r := httptest.NewRequest(http.MethodPut, bucket+"/"+x, nil)
		_, err, uncommitted := fs.saveMetaData(r.Context(), r, "", "", &operation.StorageOption{}, 4, nil, raceChunk(chunk), 4, nil)
		return len(uncommitted) == 1, err
	}
	extract := func(fs *FilerServer, x string, _ *filer.Entry) (bool, error) {
		err := fs.createExtractedEntry(context.Background(), overwriting(bucket, x, raceChunk(chunk)), &operation.StorageOption{})
		return slices.Contains(queuedDeletions(fs.filer), chunk), err
	}
	serverSideCopy := func(fs *FilerServer, x string, read *filer.Entry) (bool, error) {
		code, stored, err := fs.commitCopiedEntry(context.Background(), overwriting(bucket, x, raceChunk(chunk)), read, true, false, copyRequestPreconditions{}, 0)
		if code != http.StatusNotFound {
			t.Errorf("the copy was answered with %d, want 404", code)
		}
		return !stored, err
	}
	for _, tt := range []struct {
		name         string
		ownerChanges bool
		write        func(fs *FilerServer, x string, read *filer.Entry) (freed bool, err error)
	}{
		{"HTTP upload", false, upload},
		{"HTTP upload", true, upload},
		{"extracted file", false, extract},
		{"extracted file", true, extract},
		{"copy", false, serverSideCopy},
	} {
		t.Run(fmt.Sprintf("%s, owner changes=%v", tt.name, tt.ownerChanges), func(t *testing.T) {
			store := newMapStore(t).(*renameTestStore)
			h := newLinkingFilers(t, store)
			r := h.newRound()
			r.dir = bucket
			x := r.nameOwnedBy("f", h.addrA)
			if err := r.create(h.addrA, &filer_pb.Entry{Name: x, Attributes: raceFileAttributes(), Chunks: raceChunk("5,6100000001")}, false); err != nil {
				t.Fatal(err)
			}
			read, err := h.fsB.filer.FindEntry(context.Background(), util.NewFullPath(bucket, x))
			if err != nil {
				t.Fatal(err)
			}
			deleteBucket := func() error {
				return errors.Join(store.DeleteFolderChildren(context.Background(), bucket), store.DeleteEntry(context.Background(), bucket))
			}
			var freed bool
			if tt.ownerChanges {
				var deleting racingCall
				var once sync.Once
				store.afterFind = func(p util.FullPath) {
					if p != read.FullPath {
						return
					}
					once.Do(func() { // the delete waits until the write releases the path
						deleting.start(t, func() error {
							unlock, _ := filer.LockEntryPaths(h.fsB.entryLockTable, "test", bucket)
							defer unlock()
							return deleteBucket()
						})
						setRing(h.fsB, 0, []pb.ServerAddress{h.addrB})
					})
				}
				freed, err = tt.write(h.fsB, x, read)
				deleting.finish(t)
			} else {
				unlock, _ := filer.LockEntryPaths(h.fsA.entryLockTable, "test", bucket)
				var writing racingCall
				writing.start(t, func() (err error) {
					freed, err = tt.write(h.fsB, x, read)
					return err
				})
				if err := deleteBucket(); err != nil {
					t.Error(err)
				}
				unlock()
				writing.wait(t)
				err = writing.err
			}
			if !errors.Is(err, filer_pb.ErrBucketDeleted) {
				t.Errorf("the write was answered with %v", err)
			}
			if freed != tt.ownerChanges {
				t.Errorf("the chunk of the write was freed: %v, want %v", freed, tt.ownerChanges)
			}
			if raceTestHas(store, bucket) {
				t.Error("the bucket is back")
			}
		})
	}
}

// A copy can take the lock of its destination anew after the bucket was
// deleted, without a wait that shows it: the file that it read is gone.
func TestCopyOverAFileWhoseBucketIsDeleted(t *testing.T) {
	store := newRenameTestStore()
	read := newFileEntry("/test-buckets/b/f", 100)
	code, stored, err := newRaceTestServer(t, store).commitCopiedEntry(context.Background(), newFileEntry("/test-buckets/b/f", 101), read, true, false, copyRequestPreconditions{}, 0)
	if code != http.StatusNotFound || stored || !errors.Is(err, filer_pb.ErrBucketDeleted) {
		t.Errorf("got %d, stored %v, %v", code, stored, err)
	}
	if raceTestHas(store, "/test-buckets/b") {
		t.Error("the bucket is back")
	}
}
