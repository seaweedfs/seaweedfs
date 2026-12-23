package weed_server

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

// Two filers on one store share no path locks. In these tests one deletes the
// empty folder /ckpt/run while the other puts an entry into it. Whichever of
// the two acts second has to see what the other did: no listing shows an entry
// whose folder is gone.

const (
	refusesCommit         = "store refusing the commit"
	refusesWriteOnRequest = "store refusing the write on request"
)

// folderWrite is a request that puts one entry below /ckpt/run.
type folderWrite struct {
	name   string
	entry  string   // the path it stores
	events []string // the paths its events are sent for
	// the conflictStores on which it looks its folder up inside a transaction
	inTransactionOn []string
	send            func(server *FilerServer) error
}

var folderWrites = []folderWrite{
	{"create", "/ckpt/run/x", []string{"/ckpt/run/x"}, nil, func(server *FilerServer) error {
		return createOf(server, "/ckpt/run/x", false)()
	}},
	{"create skipping the parent check", "/ckpt/run/x", []string{"/ckpt/run/x"}, nil, func(server *FilerServer) error {
		return createOf(server, "/ckpt/run/x", true)()
	}},
	{"exclusive create", "/ckpt/run/head", []string{"/ckpt/run/head"}, []string{refusesCommit}, func(server *FilerServer) error {
		return sendExclusiveCreate(server, exclusiveCreateOfHead("a"))
	}},
	{"exclusive create below a new folder", "/ckpt/run/new/head", []string{"/ckpt/run/new", "/ckpt/run/new/head"}, []string{refusesCommit}, func(server *FilerServer) error {
		req := exclusiveCreateOfHead("a")
		req.Directory = "/ckpt/run/new"
		return sendExclusiveCreate(server, req)
	}},
	{"conditional PUT", "/ckpt/run/f", []string{"/ckpt/run/f"}, []string{refusesCommit, refusesWriteOnRequest}, func(server *FilerServer) error {
		resp, err := server.ObjectTransaction(context.Background(), putOfF("a", &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}, updatedChunk))
		if err == nil && resp.GetError() != "" {
			err = errors.New(resp.GetError())
		}
		return err
	}},
	{"rename", "/ckpt/run/moved", []string{"/ckpt/tmp"}, []string{refusesCommit, refusesWriteOnRequest}, renameOfTmp("/ckpt/run")},
	{"rename below a new folder", "/ckpt/run/new/moved", []string{"/ckpt/run/new", "/ckpt/tmp"}, []string{refusesCommit, refusesWriteOnRequest}, renameOfTmp("/ckpt/run/new")},
	{"streamed rename", "/ckpt/run/moved", []string{"/ckpt/tmp"}, []string{refusesCommit, refusesWriteOnRequest}, func(server *FilerServer) error {
		return server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
			OldDirectory: "/ckpt", OldName: "tmp", NewDirectory: "/ckpt/run", NewName: "moved",
		}, &renameTestStream{})
	}},
}

func sendExclusiveCreate(server *FilerServer, req *filer_pb.CreateEntryRequest) error {
	resp, err := server.CreateEntry(context.Background(), req)
	if err == nil && resp.GetError() != "" {
		err = errors.New(resp.GetError())
	}
	if name := resp.GetMetadataEvent().GetEventNotification().GetNewEntry().GetName(); err == nil && name != "head" {
		err = fmt.Errorf("the response carries the event of %q, want head's", name)
	}
	return err
}

func renameOfTmp(dir string) func(server *FilerServer) error {
	return func(server *FilerServer) error {
		_, err := server.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{
			OldDirectory: "/ckpt", OldName: "tmp", NewDirectory: dir, NewName: "moved",
		})
		return err
	}
}

func deleteEntryOf(server *FilerServer, dir, name string) error {
	resp, err := server.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: dir, Name: name, IsDeleteData: true})
	if err == nil && resp.GetError() != "" {
		err = filer.DeleteEntryError(resp.GetError())
	}
	return err
}

// onceInTransaction runs write once, after the first lookup of p made since a
// transaction began, as the other filer's write committing at that moment.
func onceInTransaction(store *txnRenameStore, p util.FullPath, write func()) (ran *bool) {
	ran = new(bool)
	store.afterFind = func(found util.FullPath) {
		if found == p && store.begun.Load() > 0 && !*ran {
			*ran = true
			write()
		}
	}
	return ran
}

// The folder is deleted after the write's transaction looked it up. The store
// refuses only conflicting writes, and the transaction does not write the
// folder, so it commits. The write then finds the folder missing and puts it
// back.
func TestWriteInTransactionPutsBackAFolderDeletedBeforeItsCommit(t *testing.T) {
	for _, stores := range conflictStores {
		for _, write := range folderWrites {
			if !slices.Contains(write.inTransactionOn, stores.name) {
				continue
			}
			t.Run(stores.name+"/"+write.name, func(t *testing.T) {
				a, b, store, queue := stores.filers(t)
				store.entries["/ckpt/tmp"] = newFileEntry("/ckpt/tmp", 120)
				deleted := onceInTransaction(store.txnRenameStore, "/ckpt/run", func() {
					if err := deleteEntryOf(b, "/ckpt", "run"); err != nil {
						t.Errorf("delete the folder: %v", err)
					}
				})

				if err := write.send(a); err != nil {
					t.Fatalf("%s: %v", write.name, err)
				}

				if !*deleted {
					t.Fatalf("the folder was not looked up in a transaction")
				}
				storedEntry(t, store, write.entry)
				requireNoOrphans(t, store.renameTestStore)
				checkEvents(t, queue, append([]string{"/ckpt/run", "/ckpt/run"}, write.events...)...)
				checkNoStampInFlight(t, a, b)
			})
		}
	}
}

// A store can isolate its transactions and still take a write over a change
// committed meanwhile. There a rename over a file commits although another filer
// has deleted that file, and with it the last entry of its folder.
func TestRenameOverAFilePutsBackAFolderDeletedBeforeItsCommit(t *testing.T) {
	store := newTxnRenameStore()
	store.entries["/ckpt/run"] = newDirectoryEntry("/ckpt/run", 110)
	store.entries["/ckpt/run/moved"] = newFileEntry("/ckpt/run/moved", 111)
	store.entries["/ckpt/tmp"] = newFileEntry("/ckpt/tmp", 120)
	queue := &captureQueue{}
	swapNotificationQueue(t, queue)
	server := func() *FilerServer {
		return &FilerServer{filer: newRenameTestFiler(t, store), option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}
	}
	a, b := server(), server()
	deleted := onceInTransaction(store, "/ckpt/run", func() {
		for _, target := range [][2]string{{"/ckpt/run", "moved"}, {"/ckpt", "run"}} {
			if err := deleteEntryOf(b, target[0], target[1]); err != nil {
				t.Errorf("delete %v: %v", target, err)
			}
		}
	})

	if err := renameOfTmp("/ckpt/run")(a); err != nil {
		t.Fatalf("rename: %v", err)
	}

	if !*deleted {
		t.Fatalf("the folder was not looked up in a transaction")
	}
	if moved, err := store.renameTestStore.FindEntry(context.Background(), "/ckpt/run/moved"); err != nil || moved.Attr.Inode != 120 {
		t.Fatalf("the renamed file is stored as %v, %v", moved, err)
	}
	requireNoOrphans(t, store.renameTestStore)
	checkNoStampInFlight(t, a, b)
}

func TestWriteInTransactionPutsBackAFolderAfterItsCallerHungUp(t *testing.T) {
	a, b, store, _ := twoFilersOnOneStore(t)
	ctx, hangUp := context.WithCancel(context.Background())
	defer hangUp()
	store.refuse = func(int) error { // called at the commit
		hangUp()
		return nil
	}
	deleted := onceInTransaction(store.txnRenameStore, "/ckpt/run", func() {
		if err := deleteEntryOf(b, "/ckpt", "run"); err != nil {
			t.Errorf("delete the folder: %v", err)
		}
	})

	if resp, err := a.CreateEntry(ctx, exclusiveCreateOfHead("a")); err != nil || resp.Error != "" {
		t.Fatalf("CreateEntry: %v %v", err, resp)
	}

	if !*deleted || ctx.Err() == nil {
		t.Fatalf("folder deleted: %v, caller: %v", *deleted, ctx.Err())
	}
	storedEntry(t, store, "/ckpt/run/head")
	requireNoOrphans(t, store.renameTestStore)
}

// A client that keeps the folder itself (SkipCheckParentDirectory) gets what it
// asked for: the filer does not look at the folder, before the commit or after.
func TestCreateInTransactionSkippingItsParentsDoesNotPutThemBack(t *testing.T) {
	a, b, store, queue := twoFilersOnOneStore(t)
	meanwhile(store, "/ckpt/run/head", 2, func() {
		if err := deleteEntryOf(b, "/ckpt", "run"); err != nil {
			t.Errorf("delete the folder: %v", err)
		}
	})
	req := exclusiveCreateOfHead("a")
	req.SkipCheckParentDirectory = true

	resp, err := a.CreateEntry(context.Background(), req)

	if err != nil || resp.Error != "" {
		t.Fatalf("CreateEntry: %v %v", err, resp)
	}
	storedEntry(t, store, "/ckpt/run/head")
	checkNotStored(t, store, "/ckpt/run")
	checkEvents(t, queue, "/ckpt/run", "/ckpt/run/head")
	checkNoStampInFlight(t, a, b)
}

// The entry is stored once its transaction has committed. Parents that cannot
// be looked up after that do not fail the write: its client would send it again,
// and be told that the entry exists or that the file it renamed is gone.
func TestWriteInTransactionStandsWhenItsParentsCannotBeChecked(t *testing.T) {
	for _, write := range folderWrites {
		if len(write.inTransactionOn) == 0 {
			continue
		}
		t.Run(write.name, func(t *testing.T) {
			a, _, store, queue := twoFilersOnOneStore(t)
			store.entries["/ckpt/tmp"] = newFileEntry("/ckpt/tmp", 120)
			failLookups := func(err error) {
				store.mu.Lock()
				defer store.mu.Unlock()
				store.findErr = err
			}
			store.refuse = func(int) error {
				failLookups(errors.New("store unavailable"))
				return nil
			}

			err := write.send(a)

			failLookups(nil)
			if err != nil {
				t.Fatalf("%s: %v", write.name, err)
			}
			storedEntry(t, store, write.entry)
			checkEvents(t, queue, write.events...)
			checkNoStampInFlight(t, a)
		})
	}
}

// The folder above is deleted too, after the create looked it up and before it
// made the missing one below it again. The create looks up once more after each
// folder it makes.
func TestCreatePutsBackEveryFolderDeletedAboveIt(t *testing.T) {
	a, b, store, queue := twoFilersOnOneStore(t)
	deletes := []struct {
		after     util.FullPath // the create looked this path up
		dir, name string
	}{
		{"/ckpt/run/x", "/ckpt", "run"},
		{"/ckpt", "/", "ckpt"},
	}
	deleting := false
	store.afterFind = func(found util.FullPath) {
		if deleting || len(deletes) == 0 || found != deletes[0].after {
			return
		}
		next := deletes[0]
		deletes, deleting = deletes[1:], true
		if err := deleteEntryOf(b, next.dir, next.name); err != nil {
			t.Errorf("delete %s: %v", next.name, err)
		}
		deleting = false
	}

	if err := createOf(a, "/ckpt/run/x", false)(); err != nil {
		t.Fatalf("create: %v", err)
	}

	if len(deletes) != 0 {
		t.Fatalf("not deleted: %v", deletes)
	}
	storedEntry(t, store, "/ckpt/run/x")
	requireNoOrphans(t, store.renameTestStore)
	checkEvents(t, queue, "/ckpt/run", "/ckpt", "/ckpt/run", "/ckpt", "/ckpt/run/x")
	checkNoStampInFlight(t, a, b)
}

// The entry lands after the delete found the folder empty and before it removed
// the folder. The delete finds the entry when it looks again: it puts the folder
// back as it was and is refused, whether or not the write looks at the folder.
// The delete was announced before the removal, so the folder's creation follows.
func TestDeleteOfAFolderWrittenToMeanwhileIsRefused(t *testing.T) {
	for _, write := range folderWrites {
		t.Run(write.name, func(t *testing.T) {
			a, b, store, queue := twoFilersOnOneStore(t)
			store.entries["/ckpt/tmp"] = newFileEntry("/ckpt/tmp", 120)
			run := newDirectoryEntry("/ckpt/run", 110)
			run.Mode = os.ModeDir | 0750
			run.Uid, run.Gid, run.Atime = 1001, 1002, run.Mtime
			run.Extended = map[string][]byte{"xattr-user.owner": []byte("trainer")}
			run.Chunks = []*filer_pb.FileChunk{written(storedChunk, 1)}
			store.entries["/ckpt/run"] = run.ShallowClone()
			sent := false
			store.afterList = func(dir util.FullPath) {
				if dir == "/ckpt/run" && !sent {
					sent = true
					if err := write.send(b); err != nil {
						t.Errorf("%s: %v", write.name, err)
					}
				}
			}

			err := deleteEntryOf(a, "/ckpt", "run")

			if !sent {
				t.Fatalf("the delete did not list the folder")
			}
			if !errors.Is(err, filer.ErrNonEmptyFolder) {
				t.Fatalf("delete of the folder: %v, want it refused as not empty", err)
			}
			storedEntry(t, store, write.entry)
			requireNoOrphans(t, store.renameTestStore)
			got, want := storedEntry(t, store, "/ckpt/run").ToProtoEntry(), run.ToProtoEntry()
			want.CommitTsNs = got.CommitTsNs
			if !proto.Equal(got, want) {
				t.Errorf("the folder came back as %v, want %v", got, want)
			}
			checkDeletions(t, a.filer) // the folder still has its content
			checkEvents(t, queue, append(slices.Clone(write.events), "/ckpt/run", "/ckpt/run")...)
			checkDeletedThenCreated(t, queue, 110)
			checkNoStampInFlight(t, a, b)
		})
	}
}

// checkDeletedThenCreated: the last two events are the delete of a folder and
// its creation with the given inode, so whoever follows them has the folder.
func checkDeletedThenCreated(t *testing.T, queue *captureQueue, inode uint64) {
	t.Helper()
	events := queue.snapshot()
	deleted, created := events[len(events)-2].notification, events[len(events)-1].notification
	if deleted.OldEntry == nil || deleted.NewEntry != nil {
		t.Errorf("the last event but one is %v, want the folder's delete", deleted)
	}
	if created.OldEntry != nil || created.NewEntry.GetAttributes().GetInode() != inode {
		t.Errorf("the last event is %v, want the folder's creation with inode %d", created, inode)
	}
}

// Another client makes the folder again as soon as it is gone. The new folder is
// empty, so the delete stands, and the new folder's event comes after it.
func TestFolderMadeAgainIsAnnouncedAfterItsDelete(t *testing.T) {
	a, b, store, queue := twoFilersOnOneStore(t)
	listings := 0
	store.afterList = func(dir util.FullPath) {
		if dir != "/ckpt/run" {
			return
		}
		if listings++; listings != 2 { // the second one follows the removal
			return
		}
		req := raceTestCreateRequest("/ckpt/run", false)
		req.Entry.IsDirectory = true
		req.Entry.Attributes.FileMode = uint32(os.ModeDir | 0755)
		req.Entry.Attributes.Inode = 210
		if resp, err := b.CreateEntry(context.Background(), req); err != nil || resp.Error != "" {
			t.Errorf("make the folder again: %v %v", err, resp)
		}
	}

	if err := deleteEntryOf(a, "/ckpt", "run"); err != nil {
		t.Fatalf("delete the folder: %v", err)
	}

	if made := storedEntry(t, store, "/ckpt/run"); made.Attr.Inode != 210 {
		t.Fatalf("the folder is stored as %v", made)
	}
	checkEvents(t, queue, "/ckpt/run", "/ckpt/run")
	checkDeletedThenCreated(t, queue, 210)
	checkNoStampInFlight(t, a, b)
}
