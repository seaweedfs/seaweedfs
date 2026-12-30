package mount

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// newRenameCommitWFS returns a mount with the file model.bin, open, in the
// directory /checkpoints/run, both on the filer.
func newRenameCommitWFS(t *testing.T) (wfs *WFS, fake *renameRaceFiler, dirInode, runInode uint64, fh *FileHandle) {
	t.Helper()
	wfs, fake, dirInode, _ = newRenameRaceWFS(t)
	wfs.dhMap = NewDirectoryHandleToInode()
	wfs.metaCache.Shutdown()
	wfs.metaCache = meta_cache.NewMetaCache(filepath.Join(t.TempDir(), "meta"), wfs.option.UidGidMapper, "/", false,
		wfs.inodeToPath.MarkChildrenCached, wfs.inodeToPath.IsChildrenCached, wfs.onEntryInvalidation, nil)
	t.Cleanup(wfs.metaCache.Shutdown)
	runInode = addRenameRaceDir(wfs, fake, "/checkpoints/run")
	out := createDeferredFile(t, wfs, runInode, "model.bin")
	if st := flushHandle(wfs, out); st != fuse.OK {
		t.Fatalf("Flush = %v, want OK", st)
	}
	return wfs, fake, dirInode, runInode, wfs.GetHandle(FileHandleId(out.Fh))
}

func checkDirectoryAt(t *testing.T, wfs *WFS, inode uint64, want util.FullPath) {
	t.Helper()
	if path, _ := wfs.inodeToPath.GetPath(inode); path != want {
		t.Errorf("the mount has the directory at %q, want %q", path, want)
	}
}

func refusedCommit() error {
	return fmt.Errorf("/checkpoints/run move commit error: %v", fmt.Errorf("%w: write conflict", filer.ErrTransactionConflict))
}

// An older filer sends the responses of a directory's rename before it commits
// the move. Until the rename has ended, the mount finds the directory, and what
// a program working in it asks for, where the filer has them: a listing below
// the new name would be of what is not there yet, and count as complete.
func TestRenamedDirectoryKeepsItsNameUntilTheFilerIsDone(t *testing.T) {
	wfs, fake, dirInode, runInode, fh := newRenameCommitWFS(t)
	fake.beforeCommit = func() error {
		for end := time.Now().Add(200 * time.Millisecond); time.Now().Before(end) && !t.Failed(); time.Sleep(5 * time.Millisecond) {
			checkDirectoryAt(t, wfs, runInode, "/checkpoints/run")
		}
		if st := wfs.Lookup(nil, &fuse.InHeader{NodeId: runInode}, "model.bin", &fuse.EntryOut{}); st != fuse.OK {
			t.Errorf("a lookup in the directory before the commit: %v", st)
		}
		return nil
	}

	if st := renameFile(wfs, dirInode, dirInode, "run", "run.done"); st != fuse.OK {
		t.Fatalf("Rename = %v, want OK", st)
	}
	checkDirectoryAt(t, wfs, runInode, "/checkpoints/run.done")
	if path := fh.FullPath(); path != "/checkpoints/run.done/model.bin" {
		t.Errorf("the open file publishes at %q", path)
	}
	checkMovedWithDirectory(t, fake, 0)
}

// Another client can change the directory as soon as the filer has moved it, and
// the events of that can be here before the rename has ended. Applied before the
// mount has the directory at its new name, they would find neither the kernel's
// listing of it nor its open files.
func TestChangesInARenamedDirectoryReachItHere(t *testing.T) {
	const to = "/checkpoints/run.done"
	wfs, fake, dirInode, runInode, fh := newRenameCommitWFS(t)
	var mu sync.Mutex
	var dropped []uint64
	oldEntry, oldInode := kernelEntryNotify, kernelInodeNotify
	kernelEntryNotify = func(*fuse.Server, uint64, string) fuse.Status { return fuse.OK }
	kernelInodeNotify = func(_ *fuse.Server, inode uint64, _, _ int64) fuse.Status {
		mu.Lock()
		defer mu.Unlock()
		dropped = append(dropped, inode)
		return fuse.OK
	}
	t.Cleanup(func() {
		fh.formerEnd.awaitDrops(t)
		kernelEntryNotify, kernelInodeNotify = oldEntry, oldInode
	})
	wfs.fuseServer = &fuse.Server{}
	model := proto.Clone(fake.stored("/checkpoints/run/model.bin")).(*filer_pb.Entry)
	peerWrites := func(size int) {
		written := proto.Clone(model).(*filer_pb.Entry)
		written.Attributes.FileSize, written.Content = uint64(size), make([]byte, size)
		applyPeerEvent(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: to, TsNs: time.Now().UnixNano(), EventNotification: &filer_pb.EventNotification{
			OldEntry: &filer_pb.Entry{Name: "model.bin"}, NewEntry: written, NewParentPath: to}})
	}
	checkSize := func(want uint64) {
		t.Helper()
		if size := fh.GetEntry().GetEntry().GetAttributes().GetFileSize(); size != want {
			t.Errorf("the open file has %d bytes, want the %d another client wrote", size, want)
		}
	}
	fake.beforeCommit = func() error {
		peerWrites(5)
		return nil
	}

	if st := renameFile(wfs, dirInode, dirInode, "run", "run.done"); st != fuse.OK {
		t.Fatalf("Rename = %v, want OK", st)
	}
	wfs.metaCache.WaitForEntryInvalidations()
	mu.Lock()
	if !slices.Contains(dropped, runInode) {
		t.Errorf("kernel listings dropped %v, want the directory %d among them", dropped, runInode)
	}
	mu.Unlock()
	checkSize(5)
	peerWrites(7) // no longer held
	checkSize(7)
}

// A store with transactions refuses the commit of a rename when another mount
// wrote one of its entries meanwhile, the times of the directory for one. Older
// filers fail a directory's rename then: the mount sends it again.
func TestRenameIsSentAgainAfterARefusedCommit(t *testing.T) {
	wfs, fake, dirInode, runInode, _ := newRenameCommitWFS(t)
	refuse := renameAttempts - 1
	fake.beforeCommit = func() error {
		if checkDirectoryAt(t, wfs, runInode, "/checkpoints/run"); refuse == 0 {
			return nil
		}
		refuse--
		return refusedCommit()
	}

	if st := renameFile(wfs, dirInode, dirInode, "run", "run.done"); st != fuse.OK {
		t.Fatalf("Rename = %v, want OK", st)
	}
	if n := fake.renames.Load(); n != renameAttempts {
		t.Errorf("the rename was sent %d times, want %d", n, renameAttempts)
	}
	checkDirectoryAt(t, wfs, runInode, "/checkpoints/run.done")
	checkMovedWithDirectory(t, fake, 0)
}

// Only the filer's own words are such a refusal, not a path that holds them.
func TestRenameConflictIsNotReadFromAPath(t *testing.T) {
	const words = " move commit error: transaction conflict"
	request := func(from, to string) *filer_pb.StreamRenameEntryRequest {
		return &filer_pb.StreamRenameEntryRequest{OldDirectory: "/dir", OldName: from, NewDirectory: "/dir", NewName: to}
	}
	broken := func(r *filer_pb.StreamRenameEntryRequest) error {
		return fmt.Errorf("dir Rename /dir/%s => /dir/%s receive: connection reset", r.OldName, r.NewName)
	}
	for _, c := range []struct {
		name     string
		from, to string
		err      func(*filer_pb.StreamRenameEntryRequest) error
		want     bool
	}{
		{"refused", "a", "b", func(*filer_pb.StreamRenameEntryRequest) error {
			return errors.New("dir Rename /dir/a => /dir/b receive: rpc error: code = Unknown desc = /dir/a" + words + ": write conflict")
		}, true},
		{"another failure", "a", "b", broken, false},
		{"another failure of a source with the words", "a" + words, "b", broken, false},
		{"another failure of a target with the words", "a", "a" + words, broken, false},
		{"no failure", "a", "b", func(*filer_pb.StreamRenameEntryRequest) error { return nil }, false},
	} {
		r := request(c.from, c.to)
		if got := renameConflicted(c.err(r), r); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

// Whether the filer checked that the target of a RENAME_NOREPLACE is free is up
// to the attempt that moved the directory: an earlier one that was refused can
// have been answered by a filer that does not say so.
func TestRenameSentAgainIsCheckedByItsLastAnswer(t *testing.T) {
	wfs, fake, dirInode, runInode, _ := newRenameCommitWFS(t)
	fake.capabilities = []string{filer_pb.CapabilityRenameNoReplace}
	fake.uncheckedReply = true
	fake.beforeCommit = func() error {
		if fake.renames.Load() > 1 {
			return nil
		}
		fake.uncheckedReply = false
		return refusedCommit()
	}

	if st := renameWithFlags(wfs, dirInode, "run", "run.done", RenameNoReplace); st != fuse.OK {
		t.Fatalf("Rename = %v, want OK", st)
	}
	checkDirectoryAt(t, wfs, runInode, "/checkpoints/run.done")
}

// One that is refused every time fails, and moved nothing here either: the
// next one finds the directory.
func TestRenameRefusedEveryTimeMovesNothing(t *testing.T) {
	wfs, fake, dirInode, runInode, fh := newRenameCommitWFS(t)
	fake.beforeCommit = refusedCommit

	if st := renameFile(wfs, dirInode, dirInode, "run", "run.done"); st != fuse.EIO {
		t.Fatalf("Rename = %v, want EIO", st)
	}
	if n := fake.renames.Load(); n != renameAttempts {
		t.Errorf("the rename was sent %d times, want %d", n, renameAttempts)
	}
	checkDirectoryAt(t, wfs, runInode, "/checkpoints/run")
	if path := fh.FullPath(); path != "/checkpoints/run/model.bin" {
		t.Errorf("the open file publishes at %q", path)
	}

	fake.beforeCommit = nil
	if st := renameFile(wfs, dirInode, dirInode, "run", "run.done"); st != fuse.OK {
		t.Fatalf("the next Rename = %v, want OK", st)
	}
	checkMovedWithDirectory(t, fake, 0)
}

// A store without transactions keeps what a rename moved before it failed, and
// so does one of another kind that holds a part of the directory when the
// filer's own store refuses the commit. No event tells this mount, so it takes
// that from the responses.
func TestRenameThatFailsOnTheWayShowsWhatItMoved(t *testing.T) {
	for _, failure := range []string{
		"move error: OOM command not allowed",
		"move commit error, attempt 1: " + filer.ErrTransactionConflict.Error(),
	} {
		t.Run(failure, func(t *testing.T) {
			wfs, fake, dirInode, runInode, fh := newRenameCommitWFS(t)
			fake.keepMoved = true
			fake.beforeCommit = func() error { return errors.New("/checkpoints/run " + failure) }

			if st := renameFile(wfs, dirInode, dirInode, "run", "run.done"); st != fuse.EIO {
				t.Fatalf("Rename = %v, want EIO", st)
			}
			if n := fake.renames.Load(); n != 1 {
				t.Errorf("the rename was sent %d times, want once", n)
			}
			checkDirectoryAt(t, wfs, runInode, "/checkpoints/run.done")
			if path := fh.FullPath(); path != "/checkpoints/run.done/model.bin" {
				t.Errorf("the open file publishes at %q", path)
			}
		})
	}
}

// The responses of a very large directory are not all kept until the end.
func TestLargeRenameIsAppliedAsItsResponsesCome(t *testing.T) {
	defer func(limit int) { maxHeldRenameBytes = limit }(maxHeldRenameBytes)
	maxHeldRenameBytes = 1
	wfs, fake, dirInode, runInode, _ := newRenameCommitWFS(t)
	looked := make(chan fuse.Status, 1)
	fake.beforeCommit = func() error {
		for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(time.Millisecond) {
			if path, _ := wfs.inodeToPath.GetPath(runInode); path == "/checkpoints/run.done" {
				// the filer does not have at its new name what is in it yet
				go func() { looked <- wfs.Lookup(nil, &fuse.InHeader{NodeId: runInode}, "model.bin", &fuse.EntryOut{}) }()
				if !stillWaiting(looked) {
					t.Error("a lookup did not wait for the end")
					looked <- fuse.ENOENT
				}
				return nil
			}
		}
		t.Error("the responses waited for the end")
		looked <- fuse.ENOENT
		return nil
	}

	if st := renameFile(wfs, dirInode, dirInode, "run", "run.done"); st != fuse.OK {
		t.Fatalf("Rename = %v, want OK", st)
	}
	checkMovedWithDirectory(t, fake, 0)
	if st := waitStatus(t, "Lookup", looked); st != fuse.OK {
		t.Errorf("Lookup = %v, want OK", st)
	}
}

// The filer has moved what is in a directory before the mount follows. A name
// that is not at its old path any more is looked up again after the rename,
// and after the next one that began meanwhile.
func TestLookupInADirectoryTheFilerHasMoved(t *testing.T) {
	endInterrupted(t, 0)
	const name = "model.bin"
	wfs, fake, dirInode, runInode, fh := newRenameCommitWFS(t)
	looked := make(chan fuse.Status, 1)
	var out fuse.EntryOut
	checkWaits := func() {
		if !stillWaiting(looked) {
			t.Error("the lookup did not wait for the rename")
			looked <- fuse.ENOENT
		}
	}
	next := make(chan func(), 1)
	fake.beforeCommit = func() error {
		fake.swapEntries(nil)
		cancel, interrupted := make(chan struct{}), make(chan fuse.Status, 1)
		go func() { interrupted <- wfs.Lookup(cancel, &fuse.InHeader{NodeId: runInode}, name, &fuse.EntryOut{}) }()
		if !stillWaiting(interrupted) {
			t.Error("the lookup to interrupt did not wait for the rename")
			interrupted <- fuse.EINTR
		}
		close(cancel)
		if st := waitStatus(t, "the interrupted lookup", interrupted); st != fuse.EINTR {
			t.Errorf("the interrupted lookup = %v, want EINTR", st)
		}
		go func() { looked <- wfs.Lookup(nil, &fuse.InHeader{NodeId: runInode}, name, &out) }()
		checkWaits()
		go func() { next <- wfs.lockDirRename("/checkpoints/run.done") }()
		time.Sleep(20 * time.Millisecond) // for the next rename to wait for this one
		return nil
	}

	if st := renameFile(wfs, dirInode, dirInode, "run", "run.done"); st != fuse.OK {
		t.Fatalf("Rename = %v, want OK", st)
	}
	unlockNext := <-next
	entry := fake.stored("/checkpoints/run.done/" + name)
	fake.swapEntries(map[util.FullPath]*filer_pb.Entry{"/checkpoints/run.last/" + name: entry})
	checkWaits()
	for _, below := range []util.FullPath{"", "/" + name} {
		wfs.inodeToPath.MovePath("/checkpoints/run.done"+below, "/checkpoints/run.last"+below, 0)
	}
	unlockNext()
	if st := waitStatus(t, "Lookup", looked); st != fuse.OK || out.NodeId != fh.inode {
		t.Errorf("Lookup = %v, inode %d, want OK, the open file's %d", st, out.NodeId, fh.inode)
	}
	if st := wfs.Lookup(nil, &fuse.InHeader{NodeId: runInode}, "other.bin", &fuse.EntryOut{}); st != fuse.ENOENT {
		t.Errorf("Lookup of a name that does not exist = %v, want ENOENT", st)
	}
	// a rename that ended before the lookup came to wait for it
	dir := util.FullPath("/checkpoints/run")
	if again, _ := wfs.renamedMeanwhile(context.Background(), runInode, &dir, name); !again || dir != "/checkpoints/run.last" {
		t.Errorf("look again: %v, at %s, want true, /checkpoints/run.last", again, dir)
	}
}

// Without a rename on the mount, a lookup of a missing name takes no lock.
func TestRenamedMeanwhileWithoutARenameAllocatesNothing(t *testing.T) {
	wfs, _, _, runInode, _ := newRenameCommitWFS(t)
	ctx := context.Background()
	allocs := testing.AllocsPerRun(100, func() {
		dir := util.FullPath("/checkpoints/run")
		if again, _ := wfs.renamedMeanwhile(ctx, runInode, &dir, "missing"); again {
			t.Fatal("look again without a rename")
		}
	})
	if allocs != 0 {
		t.Errorf("renamedMeanwhile allocates %v times without a rename, want 0", allocs)
	}
}

// The times of a directory are saved in the background. That of one below a
// directory the filer is moving waits: on a store with transactions one of the
// two writes would fail. A rename waits for a save it finds in progress.
func TestSaveOfDirectoryTimesAndRenameWaitForEachOther(t *testing.T) {
	const sub = util.FullPath("/checkpoints/run/sub")
	start := func(t *testing.T) (*WFS, *renameRaceFiler, uint64) {
		wfs, fake, dirInode, _, _ := newRenameCommitWFS(t)
		addRenameRaceDir(wfs, fake, sub)
		wfs.dirTimes = newDirTimes(wfs.saveDirTimesHeld, time.Hour)
		wfs.filerCapsNow.Store(&filerCapabilities{names: []string{filer_pb.OfEveryFiler(filer_pb.CapabilityRenameRunsAgain)}, readAt: time.Now()})
		wfs.touchDirMtimeCtimeBest(sub)
		return wfs, fake, dirInode
	}
	save := func(wfs *WFS) chan fuse.Status {
		saved := make(chan fuse.Status, 1)
		go func() { saved <- fuse.ToStatus(wfs.dirTimes.saveNow(context.Background())) }()
		return saved
	}
	rename := func(wfs *WFS, dirInode uint64) chan fuse.Status {
		renamed := make(chan fuse.Status, 1)
		go func() { renamed <- renameFile(wfs, dirInode, dirInode, "run", "run.done") }()
		return renamed
	}
	check := func(t *testing.T, fake *renameRaceFiler) {
		t.Helper()
		checkNoWriteDuringRename(t, fake)
		if stored := fake.stored("/checkpoints/run.done/sub"); stored.GetAttributes().GetMtime() <= 1 {
			t.Errorf("the filer has %v at /checkpoints/run.done/sub, want the times of the change", stored)
		}
	}

	t.Run("a save during a rename", func(t *testing.T) {
		wfs, fake, dirInode := start(t)
		arrived, release := fake.holdRename(t)
		renamed := rename(wfs, dirInode)
		waitFor(t, "the rename reaching the filer", arrived)
		saved := save(wfs)
		if !stillWaiting(saved) {
			t.Error("the save did not wait for the rename")
		}
		release()
		if st := waitStatus(t, "Rename", renamed); st != fuse.OK {
			t.Fatalf("Rename = %v, want OK", st)
		}
		if st := waitStatus(t, "the save", saved); st != fuse.OK {
			t.Fatalf("the save = %v, want OK", st)
		}
		check(t, fake)
	})
	t.Run("a rename during a save", func(t *testing.T) {
		wfs, fake, dirInode := start(t)
		arrived, release := fake.holdCreate(t, "sub")
		saved := save(wfs)
		waitFor(t, "the save reaching the filer", arrived)
		renamed := rename(wfs, dirInode)
		if !stillWaiting(renamed) || fake.renames.Load() != 0 {
			t.Error("the rename did not wait for the save")
		}
		release()
		if st := waitStatus(t, "the save", saved); st != fuse.OK {
			t.Fatalf("the save = %v, want OK", st)
		}
		if st := waitStatus(t, "Rename", renamed); st != fuse.OK {
			t.Fatalf("Rename = %v, want OK", st)
		}
		check(t, fake)
	})
	t.Run("a save during several renames", func(t *testing.T) {
		wfs, _, _ := start(t)
		hold := func(name util.FullPath) (unlock func()) {
			unlock, _ = filer.LockEntryPaths(wfs.dirRenameTable(), "dir Rename", name)
			return unlock
		}
		unlock, saved := hold(sub), save(wfs)
		for i, name := 0, sub; i < 6; i++ {
			time.Sleep(20 * time.Millisecond) // for the save to wait for this name
			next := util.FullPath(fmt.Sprintf("%s%d", sub, i))
			unlockNext := hold(next)
			wfs.inodeToPath.MovePath(name, next, 0)
			unlock()
			unlock, name = unlockNext, next
		}
		if !stillWaiting(saved) {
			t.Error("the save did not wait for the last rename")
		}
		unlock()
		if st := waitStatus(t, "the save", saved); st != fuse.OK {
			t.Errorf("the save = %v, want OK", st)
		}
	})
}

// A lookup of a missing name waits for a rename of the directory, not for the
// save of its times, which goes to the filer while it holds the directory.
func TestLookupOfAMissingNameDoesNotWaitForTheSaveOfTimes(t *testing.T) {
	wfs, _, _, runInode, _ := newRenameCommitWFS(t)
	unlock, _ := filer.LockEntryPaths(wfs.dirRenameTable(), "Save times", "", util.FullPath("/checkpoints/run").Child(""))
	defer unlock()
	looked := make(chan fuse.Status, 1)
	go func() { looked <- wfs.Lookup(nil, &fuse.InHeader{NodeId: runInode}, "other.bin", &fuse.EntryOut{}) }()
	if stillWaiting(looked) {
		t.Fatal("the lookup waited for the save of the directory's times")
	}
}
