package weed_server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// linkFrom is link(2) as a mount sends it. The write owner of src makes the link.
func (r *linkedRound) linkFrom(addr pb.ServerAddress, dir, src, dst string) error {
	return r.call(addr, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		resp, err := client.LinkEntry(ctx, &filer_pb.LinkEntryRequest{OldDirectory: dir, OldName: src, NewDirectory: r.dir, NewName: dst})
		if err == nil && resp.GetCreated().GetError() != "" {
			err = errors.New(resp.GetCreated().GetError())
		}
		return err
	})
}

// checkNamesKeepData deletes the names that are left of paths one by one, and
// fails when the chunk of a file goes while a name still has it. The file at
// the first path has its chunk.
func (r *linkedRound) checkNamesKeepData(paths ...util.FullPath) {
	r.h.t.Helper()
	ctx := context.Background()
	if entry, err := r.h.shared.FindEntry(ctx, paths[0]); err != nil || len(entry.GetChunks()) != 1 {
		r.h.t.Fatalf("%s has no chunk: %v, %v", paths[0], entry, err)
	}
	var deleted []string
	queued := func() {
		for _, fs := range []*FilerServer{r.h.fsA, r.h.fsB} {
			deleted = append(deleted, queuedDeletions(fs.filer)...)
		}
	}
	queued()
	for i, p := range paths {
		for _, left := range paths[i:] {
			entry, err := r.h.shared.FindEntry(ctx, left)
			if err != nil {
				continue
			}
			for _, chunk := range entry.GetChunks() {
				if slices.Contains(deleted, chunk.GetFileIdString()) {
					r.h.t.Fatalf("%s is left and its chunk %s was deleted, before %s was", left, chunk.GetFileIdString(), p)
				}
			}
		}
		dir, name := p.DirAndName()
		if err := r.call(r.h.addrA, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
			_, err := client.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{Directory: dir, Name: name, IsDeleteData: true})
			return err
		}); err != nil && status.Code(err) != codes.NotFound {
			r.h.t.Fatalf("delete %s: %v", p, err)
		}
		queued()
	}
}

// newFile stores a file with a chunk of its own, and no hard link.
func (r *linkedRound) newFile(dir, name string, key uint64) {
	r.h.t.Helper()
	fileId := fmt.Sprintf("5,%x00000001", key)
	if err := r.call(r.h.addrA, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		return filer_pb.CreateEntry(ctx, client, &filer_pb.CreateEntryRequest{
			Directory: dir, Entry: &filer_pb.Entry{Name: name, Attributes: raceFileAttributes(), Chunks: raceChunk(fileId)},
		})
	}); err != nil {
		r.h.t.Fatalf("create %s/%s: %v", dir, name, err)
	}
}

// A rename through one filer has read a file, and another filer gives the file
// its first hard link before the rename has stored it at its new name.
func TestFirstLinkOfAFileThatAnotherFilerRenames(t *testing.T) {
	for _, tc := range []struct {
		name      string
		inFolder  bool // the folder of the file is renamed
		more      int  // files in that folder besides it
		overIt    bool // the file is the target of the rename
		noReplace bool
	}{
		{name: "file"},
		{name: "file, no replace", noReplace: true},
		{name: "folder", inFolder: true},
		{name: "folder with more files than locks", inFolder: true, more: filer.FirstLinkLocks + 10},
		{name: "over the file", overIt: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newLinkingFilers(t, newMapStore(t))
			r := h.newRound()
			dir, z := r.dir, r.nameOwnedBy("z", h.addrB)
			f := r.nameOwnedBy("f", h.addrA)
			from, to := util.NewFullPath(dir, f), util.NewFullPath(dir, z)
			linkDir, written := dir, to
			if tc.inFolder {
				linkDir = dir + "/d"
				f = (&linkedRound{h: h, dir: linkDir}).nameOwnedBy("f", h.addrA)
				from, to = util.FullPath(linkDir), util.NewFullPath(dir, "e")
				written = to.Child(f)
			}
			r.newFile(linkDir, f, 0x11)
			for i := range tc.more {
				r.newFile(linkDir, fmt.Sprintf("more%d", i), uint64(0x100+i))
			}
			paths := []util.FullPath{written, util.NewFullPath(dir, "w"), util.NewFullPath(linkDir, f)}
			if tc.overIt {
				r.newFile(dir, "source", 0x12)
				from, to = util.NewFullPath(dir, "source"), from
				written = to
				paths = []util.FullPath{to, util.NewFullPath(dir, "w"), from}
			}

			pause := newPausePoint(written, nil)
			renamed, linked := make(chan error, 1), make(chan error, 1)
			go func() {
				oldDir, oldName := from.DirAndName()
				newDir, newName := to.DirAndName()
				_, err := h.fsB.AtomicRenameEntry(context.WithValue(context.Background(), pauseKey{}, pause), &filer_pb.AtomicRenameEntryRequest{
					OldDirectory: oldDir, OldName: oldName, NewDirectory: newDir, NewName: newName, FailIfTargetExists: tc.noReplace,
				})
				renamed <- err
			}()
			select {
			case <-pause.reached:
			case err := <-renamed:
				t.Fatalf("the rename ended without a write of %s: %v", written, err)
			}
			go func() { linked <- r.linkFrom(h.addrA, linkDir, f, "w") }()
			select {
			case err := <-linked:
				linked <- err
			case <-time.After(300 * time.Millisecond): // waits for the rename
			}
			close(pause.resume)
			if err := <-renamed; err != nil {
				t.Fatal(err)
			}
			err := <-linked
			if tc.overIt && err != nil {
				t.Fatal(err) // the file that has the name now is linked
			}
			if !tc.overIt && status.Code(err) != codes.NotFound {
				t.Errorf("link of a file that was renamed: %v", err)
			}
			r.checkNamesKeepData(paths...)
		})
	}
}

// With nothing held: whichever comes first, no name loses its data and the file
// counts the names it has.
func TestFirstLinksAndRenamesAtOnceThroughTwoFilers(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	for round := range 60 {
		r := h.newRound()
		linkDir, from, to := r.dir, "f", "z"
		if round%2 == 1 {
			linkDir, from, to = r.dir+"/d", "d", "e"
		}
		r.newFile(linkDir, "f", uint64(0x100+round))
		var wg sync.WaitGroup
		var renameErr, linkErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			renameErr = h.fsB.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
				OldDirectory: r.dir, OldName: from, NewDirectory: r.dir, NewName: to,
			}, discardRenameStream{})
		}()
		go func() { defer wg.Done(); linkErr = r.linkFrom(h.addrA, linkDir, "f", "w") }()
		wg.Wait()
		if renameErr != nil || linkErr != nil && status.Code(linkErr) != codes.NotFound {
			t.Fatalf("rename: %v, link: %v", renameErr, linkErr)
		}
		moved := util.NewFullPath(r.dir, to)
		if linkDir != r.dir {
			moved = moved.Child("f")
		}
		paths := []util.FullPath{moved, util.NewFullPath(r.dir, "w"), util.NewFullPath(linkDir, "f")}
		var names int32
		var linkId filer.HardLinkId
		for _, p := range paths {
			if entry, err := h.shared.FindEntry(context.Background(), p); err == nil {
				names++
				if len(entry.HardLinkId) > 0 {
					linkId = entry.HardLinkId
				}
			}
		}
		if linkErr == nil && (names != 2 || len(linkId) == 0) || linkErr != nil && names != 1 {
			t.Errorf("round %d: %d names, link error %v", round, names, linkErr)
		}
		if r.linkId = linkId; len(linkId) > 0 {
			if count := r.recordedCount(); count != names {
				t.Errorf("round %d: the file has %d names, its record counts %d", round, names, count)
			}
		}
		r.checkNamesKeepData(paths...)
	}
}

// losableLocks has fs lose the locks of files by path when lose is called, as
// when it cannot renew them: another filer can take them from then on.
func losableLocks(fs *FilerServer) (lose func()) {
	var mu sync.Mutex
	var locks []func()
	fs.filer.SetLinkLock(func(ctx context.Context, id filer.HardLinkId) (func(), func() bool, error) {
		release, held, err := fs.lockLinkOnRing(ctx, id)
		if err != nil {
			return nil, nil, err
		}
		var lost atomic.Bool
		release = sync.OnceFunc(release)
		if filer.IsHardLinkId(id) {
			return release, held, nil
		}
		mu.Lock()
		defer mu.Unlock()
		locks = append(locks, func() { lost.Store(true); release() })
		return release, func() bool { return !lost.Load() && held() }, nil
	})
	return func() {
		mu.Lock()
		defer mu.Unlock()
		for _, loseLock := range locks {
			loseLock()
		}
	}
}

// A rename loses its locks after it has read a file, and the file gets its
// first hard link: the rename must not store the file as it read it.
func TestRenameThatLostItsLocksStoresNoFile(t *testing.T) {
	for _, tc := range []struct {
		name     string
		inFolder bool // the folder of the file is renamed, and another file in it is moved first
	}{
		{name: "over a file"},
		{name: "folder", inFolder: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newLinkingFilers(t, newMapStore(t))
			r := h.newRound()
			lose := losableLocks(h.fsB)
			f := r.nameOwnedBy("f", h.addrA)
			linkDir, from, to := r.dir, f, r.nameOwnedBy("z", h.addrB)
			pausedAt := util.NewFullPath(r.dir, to) // as the target is deleted
			moved := pausedAt
			if tc.inFolder {
				linkDir, from, to = r.dir+"/d", "d", "e"
				f = (&linkedRound{h: h, dir: linkDir}).nameOwnedBy("f", h.addrA)
				r.newFile(linkDir, "a", 0x13)
				pausedAt = util.NewFullPath(r.dir+"/e", "a")
				moved = util.NewFullPath(r.dir+"/e", f)
			} else {
				r.newFile(r.dir, to, 0x12)
			}
			r.newFile(linkDir, f, 0x11)

			pause := newPausePoint(pausedAt, nil)
			renamed := make(chan error, 1)
			go func() {
				_, err := h.fsB.AtomicRenameEntry(context.WithValue(context.Background(), pauseKey{}, pause), &filer_pb.AtomicRenameEntryRequest{
					OldDirectory: r.dir, OldName: from, NewDirectory: r.dir, NewName: to,
				})
				renamed <- err
			}()
			select {
			case <-pause.reached:
			case err := <-renamed:
				t.Fatalf("the rename ended before %s: %v", pausedAt, err)
			}
			lose()
			linkErr := r.linkFrom(h.addrA, linkDir, f, "w")
			close(pause.resume)
			if err := <-renamed; err == nil {
				t.Error("the rename went on without its locks")
			}
			if linkErr != nil {
				t.Fatal(linkErr)
			}
			if entry, err := h.shared.FindEntry(context.Background(), moved); err == nil {
				t.Errorf("%s was stored: %v", moved, entry)
			}
			r.checkNamesKeepData(util.NewFullPath(linkDir, f), util.NewFullPath(r.dir, "w"), moved)
		})
	}
}

// Without its locks, a rename leaves the file that has the new name.
func TestRenameThatLostItsLocksKeepsTheTarget(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	r := h.newRound()
	h.fsB.filer.SetLinkLock(func(context.Context, filer.HardLinkId) (func(), func() bool, error) {
		return func() {}, func() bool { return false }, nil
	})
	r.newFile(r.dir, "f", 0x11)
	r.newFile(r.dir, "z", 0x12)
	if _, err := h.fsB.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: r.dir, OldName: "f", NewDirectory: r.dir, NewName: "z",
	}); err == nil {
		t.Error("the rename went on without its locks")
	}
	for name, fileId := range map[string]string{"f": "5,1100000001", "z": "5,1200000001"} {
		if entry, err := h.shared.FindEntry(context.Background(), util.NewFullPath(r.dir, name)); err != nil || !readsChunk(entry, fileId) {
			t.Errorf("%s: %v, %v", name, entry, err)
		}
	}
}

// The first link of a file loses its locks, and a rename moves the file: the
// link must not bring the old name back.
func TestFirstLinkThatLostItsLocks(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	r := h.newRound()
	lose := losableLocks(h.fsA)
	f := r.nameOwnedBy("f", h.addrA)
	r.newFile(r.dir, f, 0x11)
	linked, err := r.lookup(h.addrA, f)
	if err != nil {
		t.Fatal(err)
	}
	linked.HardLinkId, linked.HardLinkCounter = filer.NewHardLinkId(), 1

	pause := newPausePoint("", linked.HardLinkId)
	updated := make(chan error, 1)
	go func() {
		_, err := h.fsA.UpdateEntry(context.WithValue(context.Background(), pauseKey{}, pause), &filer_pb.UpdateEntryRequest{Directory: r.dir, Entry: linked})
		updated <- err
	}()
	select {
	case <-pause.reached:
	case err := <-updated:
		t.Fatalf("the update stored no record: %v", err)
	}
	lose()
	_, renameErr := h.fsB.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: r.dir, OldName: f, NewDirectory: r.dir, NewName: "z",
	})
	close(pause.resume)
	if err := <-updated; err == nil {
		t.Error("the first link was stored without its locks")
	}
	if renameErr != nil {
		t.Fatal(renameErr)
	}
	r.checkNamesKeepData(util.NewFullPath(r.dir, "z"), util.NewFullPath(r.dir, f))
}

// failingRead has the store fail the read of path after the first `after` ones.
type failingRead struct {
	path  util.FullPath
	after int
}

type failingReadKey struct{}

var errReadFailed = errors.New("the store did not answer")

func (s *gatedStore) FindEntry(ctx context.Context, p util.FullPath) (*filer.Entry, error) {
	if failing, ok := ctx.Value(failingReadKey{}).(*failingRead); ok && failing.path == p {
		if failing.after--; failing.after < 0 {
			return nil, errReadFailed
		}
	}
	return s.racingStore.FindEntry(ctx, p)
}

// A file that cannot be read is not taken for none, which needs no lock.
func TestLockLinksAtAFileThatCannotBeRead(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	r := h.newRound()
	r.newFile(r.dir, "f", 0x11)
	f, z := util.NewFullPath(r.dir, "f"), util.NewFullPath(r.dir, "z")
	for reads := range 2 {
		ctx := context.WithValue(context.Background(), failingReadKey{}, &failingRead{path: f, after: reads})
		if _, _, err := h.fsB.lockLinksAt(ctx, "test", nil, f, z); !errors.Is(err, errReadFailed) {
			t.Errorf("read %d failed: %v", reads+1, err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, unlock, err := h.fsB.lockLinksAt(ctx, "test", nil, f, z)
	if err != nil {
		t.Fatalf("the locks were kept: %v", err)
	}
	unlock()
}

// While one file gets its first link, so can another in the same folder.
func TestFirstLinksInOneFolderDoNotWaitForEachOther(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	r := h.newRound()
	f, g := r.nameOwnedBy("f", h.addrA), r.nameOwnedBy("g", h.addrB)
	if bytes.Equal(filer.FirstLinkLock(util.NewFullPath(r.dir, f)), filer.FirstLinkLock(util.NewFullPath(r.dir, g))) {
		t.Fatalf("%s and %s have one lock", f, g)
	}
	r.newFile(r.dir, f, 0x11)
	r.newFile(r.dir, g, 0x12)
	linked, err := r.lookup(h.addrA, f)
	if err != nil {
		t.Fatal(err)
	}
	linked.HardLinkId, linked.HardLinkCounter = filer.NewHardLinkId(), 1

	pause := newPausePoint("", linked.HardLinkId)
	updated, other := make(chan error, 1), make(chan error, 1)
	go func() {
		_, err := h.fsA.UpdateEntry(context.WithValue(context.Background(), pauseKey{}, pause), &filer_pb.UpdateEntryRequest{Directory: r.dir, Entry: linked})
		updated <- err
	}()
	select {
	case <-pause.reached:
	case err := <-updated:
		t.Fatalf("the update stored no record: %v", err)
	}
	// On the filer that pauses, the records of both files may share a lock.
	w := r.nameOwnedBy("w", h.addrB)
	go func() { other <- r.linkFrom(h.addrB, r.dir, g, w) }()
	select {
	case err := <-other:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(10 * time.Second):
		t.Error("the link of another file waits")
	}
	close(pause.resume)
	if err := <-updated; err != nil {
		t.Error(err)
	}
}

// isolatingStore says that its transactions are real, as the SQL stores do.
type isolatingStore struct{ filer.FilerStore }

func (isolatingStore) IsolatesTransactions() bool { return true }

// Inside such a transaction no lock is waited for: a rename of a folder has
// those of its files before.
func TestFilesInAFolderAreLockedBeforeTheTransaction(t *testing.T) {
	h := newLinkingFilers(t, isolatingStore{newMapStore(t)})
	r := h.newRound()
	dir := util.FullPath(r.dir + "/d")
	r.newFile(string(dir), "f", 0x11)
	held, unlock, err := h.fsB.lockLinksAt(context.Background(), "test", nil, dir, util.FullPath(r.dir+"/e"))
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	if !filer.HoldsLink(held, filer.FirstLinkLock(dir.Child("f"))) {
		t.Error("the file is not locked")
	}
}

// A rename of one file holds its lock and waits for that of the target. The
// rename of the folder onto the same target must not hold the target meanwhile.
func TestAFolderAndAFileInItLockOneTargetInOneOrder(t *testing.T) {
	h := newLinkingFilers(t, isolatingStore{newMapStore(t)})
	r := h.newRound()
	dir, target := util.FullPath(r.dir+"/d"), util.FullPath(r.dir+"/z/target")
	r.newFile(string(dir), "f", 0x11)
	r.newFile(r.dir+"/z", "target", 0x12)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	held, unlockFile, err := h.fsA.filer.HoldLink(ctx, filer.FirstLinkLock(dir.Child("f")))
	if err != nil {
		t.Fatal(err)
	}
	folder := make(chan error, 1)
	go func() {
		_, unlock, err := h.fsB.lockLinksAt(ctx, "test", nil, dir, target)
		unlock()
		folder <- err
	}()
	time.Sleep(300 * time.Millisecond) // the folder has its first locks
	_, unlockTarget, err := h.fsA.filer.HoldLink(held, filer.FirstLinkLock(target))
	if err != nil {
		t.Errorf("the file's rename waits for the folder's: %v", err)
	}
	unlockTarget()
	unlockFile()
	if err := <-folder; err != nil {
		t.Errorf("the folder's rename: %v", err)
	}
}

// A rename that moves a file with a remote object does not run again, so it has
// the locks of the files that are made in the folder later, too.
func TestAFolderWithARemoteFileIsLockedForAnyFile(t *testing.T) {
	h := newLinkingFilers(t, isolatingStore{newMapStore(t)})
	r := h.newRound()
	dir := util.FullPath(r.dir + "/d")
	r.newFile(string(dir), "f", 0x11)
	remote := &filer_pb.Entry{Name: "remote", Attributes: &filer_pb.FuseAttributes{FileMode: 0644}, RemoteEntry: &filer_pb.RemoteEntry{StorageName: "s", RemoteSize: 1}}
	if err := (&linkedRound{h: h, dir: string(dir)}).create(h.addrA, remote, false); err != nil {
		t.Fatal(err)
	}
	held, unlock, err := h.fsB.lockLinksAt(context.Background(), "test", nil, dir, util.FullPath(r.dir+"/e"))
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	for _, id := range filer.AllFirstLinkLocks(dir) {
		if !filer.HoldsLink(held, id) {
			t.Fatalf("%q is not locked", id)
		}
	}
}

// A file that is made in a folder while the folder is renamed gets its first
// link as the rename stores it. The rename has not listed the file, or it moves
// it with its lock.
func TestFirstLinkOfAFileMadeInAFolderThatIsRenamed(t *testing.T) {
	for _, tc := range []struct {
		name      string
		isolating bool // the store takes no locks inside a transaction
		more      int  // files in the folder before
	}{
		{name: "empty folder"},
		{name: "folder with a file", more: 1},
		{name: "empty folder, isolating store", isolating: true},
		{name: "folder with a file, isolating store", isolating: true, more: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolating := newTxnRenameStore()
			store := isolating.renameTestStore
			store.kv = map[string][]byte{}
			var shared filer.FilerStore = store
			if tc.isolating {
				shared = isolating
			}
			h := newLinkingFilers(t, shared)
			r := h.newRound()
			dir := r.dir + "/d"
			if err := r.create(h.addrA, &filer_pb.Entry{Name: "d", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)}}, false); err != nil {
				t.Fatal(err)
			}
			for i := range tc.more {
				r.newFile(dir, fmt.Sprintf("more%d", i), uint64(0x100+i))
			}
			f := (&linkedRound{h: h, dir: dir}).nameOwnedBy("f", h.addrA)
			var lists atomic.Int32
			store.afterList = func(p util.FullPath) {
				if p == util.FullPath(dir) {
					if lists.Add(1) == int32(tc.more)+1 { // the last one before the files are moved
						r.newFile(dir, f, 0x11)
					}
				}
			}

			moved := util.NewFullPath(r.dir+"/e", f)
			pause := newPausePoint(moved, nil)
			renamed, linked := make(chan error, 1), make(chan error, 1)
			go func() {
				_, err := h.fsB.AtomicRenameEntry(context.WithValue(context.Background(), pauseKey{}, pause), &filer_pb.AtomicRenameEntryRequest{
					OldDirectory: r.dir, OldName: "d", NewDirectory: r.dir, NewName: "e",
				})
				renamed <- err
			}()
			select {
			case <-pause.reached:
			case err := <-renamed: // the file is not moved
				renamed <- err
			}
			go func() { linked <- r.linkFrom(h.addrA, dir, f, "w") }()
			select {
			case err := <-linked:
				linked <- err
			case <-time.After(300 * time.Millisecond): // waits for the rename
			}
			close(pause.resume)
			// without a transaction, the folder that got a file is not deleted
			if err := <-renamed; err != nil && tc.isolating {
				t.Fatal(err)
			}
			linkErr := <-linked
			if linkErr != nil && status.Code(linkErr) != codes.NotFound {
				t.Fatal(linkErr)
			}
			stored := func(p util.FullPath) bool {
				_, err := h.shared.FindEntry(context.Background(), p)
				if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
					t.Fatal(err)
				}
				return err == nil
			}
			w, old := util.NewFullPath(r.dir, "w"), util.NewFullPath(dir, f)
			if tc.isolating && (stored(util.FullPath(dir)) || stored(old) || !stored(util.FullPath(r.dir+"/e"))) {
				t.Error("the rename said it was done, and the folder is not at its new name only")
			}
			if linkErr == nil && !stored(w) {
				t.Error("the link said it was done, and is not there")
			}
			paths := []util.FullPath{moved, w, old}
			paths = slices.DeleteFunc(paths, func(p util.FullPath) bool { return !stored(p) })
			if len(paths) == 0 {
				t.Fatal("the file is gone")
			}
			r.checkNamesKeepData(paths...)
		})
	}
}
