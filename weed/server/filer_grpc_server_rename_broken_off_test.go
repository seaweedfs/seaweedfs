package weed_server

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// brokenOffStore can fail its failAt-th write, and with down all later ones too,
// which change nothing then. With takesEffect the failAt-th write is done all
// the same, and only its answer is lost. With rollsBack it has transactions, which not every
// store that has them declares.
type brokenOffStore struct {
	*renameTestStore
	writes, failAt int
	down           bool
	takesEffect    bool
	rollsBack      bool
	declares       bool
	before         map[string]*filer.Entry
	// with unlisted, a failed insert that took effect has not listed the name,
	// as Redis stores an entry before it lists it
	unlisted bool
	hidden   util.FullPath
	// with unordered, a listing is not by name and always starts at its beginning
	unordered bool
}

func (s *brokenOffStore) ListsUnordered() bool { return s.unordered }

func (s *brokenOffStore) ListDirectoryEntries(ctx context.Context, dirPath util.FullPath, startFileName string, includeStartFile bool, limit int64, eachEntryFunc filer.ListEachEntryFunc) (string, error) {
	if s.unordered {
		startFileName = ""
	}
	return s.renameTestStore.ListDirectoryEntries(ctx, dirPath, startFileName, includeStartFile, limit, func(entry *filer.Entry) (bool, error) {
		if entry.FullPath == s.hidden {
			return true, nil
		}
		return eachEntryFunc(entry)
	})
}

func (s *brokenOffStore) write(do func() error) error {
	s.writes++
	if s.writes == s.failAt && s.takesEffect {
		if err := do(); err != nil {
			return err
		}
		return errors.New("the answer of the store was lost")
	}
	if s.writes == s.failAt || s.down && s.writes > s.failAt {
		return errors.New("the store failed")
	}
	return do()
}

func (s *brokenOffStore) InsertEntry(ctx context.Context, entry *filer.Entry) error {
	err := s.write(func() error { return s.renameTestStore.InsertEntry(ctx, entry) })
	if err == nil && s.hidden == entry.FullPath {
		s.hidden = ""
	} else if err != nil && s.unlisted && s.writes == s.failAt {
		s.hidden = entry.FullPath
	}
	return err
}

func (s *brokenOffStore) DeleteEntry(ctx context.Context, p util.FullPath) error {
	return s.write(func() error { return s.renameTestStore.DeleteEntry(ctx, p) })
}

func (s *brokenOffStore) BeginTransaction(ctx context.Context) (context.Context, error) {
	if !s.rollsBack {
		return ctx, nil
	}
	s.before = maps.Clone(s.entries)
	return context.WithValue(ctx, renameTestTxKey{}, &renameTestTx{}), nil
}

func (s *brokenOffStore) RollbackTransaction(context.Context) error {
	if s.rollsBack {
		s.entries = s.before
	}
	return nil
}

func (s *brokenOffStore) IsolatesTransactions() bool { return s.rollsBack && s.declares }

// breakingStream loses its client before the breakAt-th response.
type breakingStream struct {
	renameTestStream
	sends, breakAt int
}

func (s *breakingStream) Send(resp *filer_pb.StreamRenameEntryResponse) error {
	if s.sends++; s.sends >= s.breakAt && s.breakAt > 0 {
		return status.Error(codes.Unavailable, "transport is closing")
	}
	return s.renameTestStream.Send(resp)
}

// brokenOffCases are renames of /d/a to /d/b.
var brokenOffCases = []struct {
	name    string
	entries []*filer.Entry
	atOnce  bool
}{
	{"directory", brokenOffTree(), false},
	{"directory onto an empty one", append(brokenOffTree(), newDirectoryEntry("/d/b", 20)), false},
	{"file", []*filer.Entry{newFileEntry("/d/a", 10)}, false},
	{"file over a file", []*filer.Entry{newFileEntry("/d/a", 10), newFileEntry("/d/b", 20)}, false},
	{"file over a file at once", []*filer.Entry{newFileEntry("/d/a", 10), newFileEntry("/d/b", 20)}, true},
}

func brokenOffTree() []*filer.Entry {
	return []*filer.Entry{
		newDirectoryEntry("/d/a", 10), newFileEntry("/d/a/f1", 11), newDirectoryEntry("/d/a/m", 12), newFileEntry("/d/a/m/f2", 13),
		newDirectoryEntry("/d/a/m/n", 14), newFileEntry("/d/a/m/n/f3", 15), newFileEntry("/d/a/m/o", 16), newFileEntry("/d/a/z", 17),
	}
}

// checkFollowers runs rename and compares the store afterwards with what a
// follower has that applied the events to the store as it was before.
func checkFollowers(t *testing.T, store *brokenOffStore, entries []*filer.Entry, rename func(fs *FilerServer) error) (events []capturedEvent, err error) {
	t.Helper()
	store.entries["/d"] = newDirectoryEntry("/d", 1)
	for _, entry := range entries {
		store.entries[string(entry.FullPath)] = entry
	}
	before := slices.Sorted(maps.Keys(store.entries))
	known := map[string]bool{}
	for _, p := range before {
		known[p] = true
	}
	queue := &captureQueue{}
	swapNotificationQueue(t, queue)
	fs := &FilerServer{filer: newRenameTestFiler(t, store), entryLockTable: util.NewLockTable[util.FullPath]()}

	err = rename(fs)

	events = queue.snapshot()
	for _, event := range events {
		if event.notification.NewEntry == nil && filer.IsReplacedByRename(event.notification.OldEntry) {
			continue // a peer leaves the file to the event of the rename
		}
		if event.notification.OldEntry != nil {
			if !known[event.key] {
				t.Errorf("an event takes %s away, which followers do not have", event.key)
			}
			delete(known, event.key)
		}
		if created := event.notification.NewEntry; created != nil {
			known[path.Join(event.notification.NewParentPath, created.Name)] = true
		}
	}
	stored := slices.Sorted(maps.Keys(store.entries))
	if got := slices.Sorted(maps.Keys(known)); !slices.Equal(got, stored) {
		t.Errorf("followers have %v\nthe store has %v", got, stored)
	}
	if store.rollsBack && err != nil && !slices.Equal(stored, before) {
		t.Fatalf("not rolled back: %v", stored)
	}
	now := time.Now().UnixNano()
	if through := fs.filer.LocalDeliveredThroughTsNs(now); through < now {
		t.Errorf("a stamp is left in flight, %v back", time.Duration(now-through))
	}
	return events, err
}

func streamAToB(stream filer_pb.SeaweedFiler_StreamRenameEntryServer) func(fs *FilerServer) error {
	return func(fs *FilerServer) error {
		return fs.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{OldDirectory: "/d", OldName: "a", NewDirectory: "/d", NewName: "b", Signatures: []int32{42}}, stream)
	}
}

func atomicAToB(fs *FilerServer) error {
	_, err := fs.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{OldDirectory: "/d", OldName: "a", NewDirectory: "/d", NewName: "b", Signatures: []int32{42}})
	return err
}

// checkSignature fails unless all events carry the signature of the request, or
// none does.
func checkSignature(t *testing.T, events []capturedEvent, want bool) {
	t.Helper()
	for _, event := range events {
		if slices.Contains(event.notification.Signatures, 42) != want {
			t.Errorf("the event of %s has the signatures %v", event.key, event.notification.Signatures)
		}
	}
}

// checkOneName fails when a file has both its old and its new name.
func checkOneName(t *testing.T, store *brokenOffStore) {
	t.Helper()
	names := map[uint64]string{}
	for p, entry := range store.entries {
		if other, found := names[entry.Attr.Inode]; found && !entry.IsDirectory() {
			t.Errorf("one file is at %s and at %s", other, p)
		}
		names[entry.Attr.Inode] = p
	}
}

// cutOffs runs the subtest for 1, 2, 3 and so on until the rename gets through.
func cutOffs(t *testing.T, name string, subtest func(t *testing.T, at int) error) {
	for at := 1; at <= 100; at++ {
		var err error
		t.Run(fmt.Sprintf("%s %d", name, at), func(t *testing.T) { err = subtest(t, at) })
		if err == nil {
			return
		}
	}
	t.Fatal("the rename does not get through")
}

// A store without transactions keeps what a rename has moved when its client
// goes away. Followers have to hear of just that, the client among them, and a
// file is moved whole or not at all.
func TestRenameThatLosesItsClientTellsFollowersWhatMoved(t *testing.T) {
	for _, tc := range brokenOffCases {
		t.Run(tc.name, func(t *testing.T) {
			cutOffs(t, "before response", func(t *testing.T, at int) error {
				store := &brokenOffStore{renameTestStore: newRenameTestStore()}
				store.overwritesAtOnce = tc.atOnce
				events, err := checkFollowers(t, store, tc.entries, streamAToB(&breakingStream{breakAt: at}))
				checkOneName(t, store)
				if err != nil {
					checkSignature(t, events, false)
				} else if at == 1 {
					t.Fatal("the rename did not notice that its client is gone")
				}
				return err
			})
		})
	}
}

// The same when a write of the store fails on the way, also one that took effect. A file is left under both
// names only while the store stays down, and followers have to see both then.
// filer.sync renames with one call: its signature keeps the events from the
// cluster that the rename came from.
func TestRenameThatTheStoreFailsTellsFollowersWhatMoved(t *testing.T) {
	for _, tc := range brokenOffCases {
		for _, kind := range []struct{ down, takesEffect, rollsBack, declares bool }{
			{}, {down: true}, {takesEffect: true}, {down: true, takesEffect: true},
			{rollsBack: true, declares: true}, {rollsBack: true}, {takesEffect: true, rollsBack: true},
		} {
			for _, stream := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s, %+v, stream %v", tc.name, kind, stream), func(t *testing.T) {
					cutOffs(t, "write", func(t *testing.T, at int) error {
						store := &brokenOffStore{renameTestStore: newRenameTestStore(), failAt: at, down: kind.down, takesEffect: kind.takesEffect, rollsBack: kind.rollsBack, declares: kind.declares}
						store.overwritesAtOnce = tc.atOnce
						rename := atomicAToB
						if stream {
							rename = streamAToB(&renameTestStream{})
						}
						events, err := checkFollowers(t, store, tc.entries, rename)
						if !kind.down {
							checkOneName(t, store)
						}
						if err != nil {
							checkSignature(t, events, !stream)
							if kind.rollsBack && len(events) != 0 {
								t.Errorf("%d events of a rename that was rolled back", len(events))
							}
						}
						return err
					})
				})
			}
		}
	}
}

// A rename into a directory that is not there stores the file before it makes
// the directory. When that fails, the old name goes only once the new one has
// its directory.
func TestFailedRenameMakesTheDirectoryOfTheNewName(t *testing.T) {
	// the writes are the file, then its directory
	for _, down := range []bool{false, true} {
		t.Run(fmt.Sprintf("down %v", down), func(t *testing.T) {
			store := &brokenOffStore{renameTestStore: newRenameTestStore(), failAt: 2, down: down}
			checkFollowers(t, store, []*filer.Entry{newFileEntry("/d/a", 10)}, func(fs *FilerServer) error {
				_, err := fs.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{OldDirectory: "/d", OldName: "a", NewDirectory: "/d/n", NewName: "b"})
				if err == nil {
					t.Fatal("the rename did not notice that the directory failed")
				}
				return err
			})
			if store.entries["/d/n/b"] == nil {
				t.Fatalf("the file is not stored: %v", slices.Sorted(maps.Keys(store.entries)))
			}
			if _, kept := store.entries["/d/a"]; kept != down {
				t.Errorf("old name kept: %v", kept)
			}
			if _, made := store.entries["/d/n"]; made == down {
				t.Errorf("directory made: %v", made)
			}
		})
	}
}

// Without its place in the directory listing the new name does not replace the
// old one: both stay, nothing is written over what another filer may have
// stored since, and the rename can be sent again.
func TestFailedRenameKeepsTheOldNameUntilTheNewOneIsListed(t *testing.T) {
	store := &brokenOffStore{renameTestStore: newRenameTestStore(), failAt: 1, takesEffect: true, unlisted: true}
	checkFollowers(t, store, []*filer.Entry{newFileEntry("/d/a", 10)}, func(fs *FilerServer) error {
		if err := atomicAToB(fs); err == nil {
			t.Fatal("the rename did not notice that the write failed")
		}
		if store.entries["/d/a"] == nil || store.entries["/d/b"] == nil || store.writes != 1 {
			t.Fatalf("after %d writes: %v", store.writes, slices.Sorted(maps.Keys(store.entries)))
		}
		return atomicAToB(fs)
	})
	checkOneName(t, store)
}

// A directory stored by a write that returned an error is this rename's own:
// followers are told of it like of any it makes.
func TestRenameTellsOfADirectoryStoredDespiteAnError(t *testing.T) {
	for _, stream := range []bool{true, false} {
		t.Run(fmt.Sprintf("stream %v", stream), func(t *testing.T) {
			// the writes are the file, then its directory
			store := &brokenOffStore{renameTestStore: newRenameTestStore(), failAt: 2, takesEffect: true}
			checkFollowers(t, store, []*filer.Entry{newFileEntry("/d/a", 10)}, func(fs *FilerServer) error {
				if stream {
					return fs.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{OldDirectory: "/d", OldName: "a", NewDirectory: "/d/n", NewName: "b"}, &renameTestStream{})
				}
				_, err := fs.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{OldDirectory: "/d", OldName: "a", NewDirectory: "/d/n", NewName: "b"})
				return err
			})
			if store.entries["/d/n"] == nil || store.entries["/d/n/b"] == nil || store.writes < 2 {
				t.Fatalf("after %d writes: %v", store.writes, slices.Sorted(maps.Keys(store.entries)))
			}
		})
	}
}

// Elasticsearch lists a directory from its beginning, whatever name it is asked
// to start at: the first name there says nothing about the one looked for.
func TestFailedRenameWhereListingsAreNotByName(t *testing.T) {
	store := &brokenOffStore{renameTestStore: newRenameTestStore(), failAt: 1, takesEffect: true, unordered: true}
	checkFollowers(t, store, []*filer.Entry{newFileEntry("/d/a", 10)}, atomicAToB)
	if store.entries["/d/a"] != nil || store.entries["/d/b"] == nil {
		t.Errorf("the store has %v, want the new name only", slices.Sorted(maps.Keys(store.entries)))
	}
}

// The event of a write that took effect with an error is stamped like the row
// it stored: a later stamp would pass for newer than a change made since.
func TestFailedRenameStampsItsEventLikeTheRow(t *testing.T) {
	store := &brokenOffStore{renameTestStore: newRenameTestStore(), failAt: 1, takesEffect: true}
	ctx, sink := filer.WithMetadataEventSink(context.Background())
	checkFollowers(t, store, []*filer.Entry{newFileEntry("/d/a", 10)}, func(fs *FilerServer) error {
		_, err := fs.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{OldDirectory: "/d", OldName: "a", NewDirectory: "/d", NewName: "b"})
		return err
	})
	row, event := store.entries["/d/b"], sink.Last()
	if row == nil || event.GetEventNotification().GetNewEntry().GetName() != "b" {
		t.Fatalf("row %v, last event %v", row, event)
	}
	if event.MutationTsNs != row.CommitTsNs {
		t.Errorf("the event is stamped %d, the row %d", event.MutationTsNs, row.CommitTsNs)
	}
}

// takenNameStore deletes an entry, but its answer is lost, and another client
// has stored next at the name by then.
type takenNameStore struct {
	*renameTestStore
	next *filer.Entry
}

func (s *takenNameStore) DeleteEntry(ctx context.Context, p util.FullPath) error {
	s.entries[string(p)] = s.next
	return errors.New("no answer")
}

// What is at the old name after a failed delete stays unless it is what was
// moved, and no event takes it away.
func TestFailedRenameLeavesWhatTookTheOldName(t *testing.T) {
	rewritten := newFileEntry("/d/a", 10)
	rewritten.CommitTsNs = 5
	for name, next := range map[string]*filer.Entry{"another file": newFileEntry("/d/a", 99), "a later version": rewritten} {
		t.Run(name, func(t *testing.T) {
			store := &takenNameStore{newRenameTestStore(), next}
			store.entries["/d"], store.entries["/d/a"] = newDirectoryEntry("/d", 1), newFileEntry("/d/a", 10)
			queue := &captureQueue{}
			swapNotificationQueue(t, queue)
			fs := &FilerServer{filer: newRenameTestFiler(t, store), entryLockTable: util.NewLockTable[util.FullPath]()}
			if err := atomicAToB(fs); err == nil {
				t.Fatal("the rename did not notice that the delete failed")
			}
			if store.entries["/d/a"] != next || store.entries["/d/b"] == nil {
				t.Errorf("/d/a is %v, /d/b is %v", store.entries["/d/a"], store.entries["/d/b"])
			}
			if events := queue.snapshot(); len(events) != 1 || events[0].notification.OldEntry != nil || events[0].notification.NewEntry.GetName() != "b" {
				t.Errorf("events = %+v, want the new name only", events)
			}
		})
	}
}
