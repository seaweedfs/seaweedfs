package weed_server

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// These tests commit another filer's write between this filer's check of a
// conditional delete and its commit, as the create conflict tests do.

const layoutPath = "/ckpt/run/layout"

// layoutEntry is a layout object as seaweed-block keeps one: a file whose
// generation an extended attribute names.
func layoutEntry(gen, chunk string) *filer.Entry {
	entry := fileEntryWithChunk(layoutPath, 120, chunk)
	entry.Extended = map[string][]byte{"gen": []byte(gen)}
	return entry
}

func deleteOfLayout(gen string) *filer_pb.DeleteEntryRequest {
	return &filer_pb.DeleteEntryRequest{Directory: "/ckpt/run", Name: "layout", IsDeleteData: true, ExpectedExtended: map[string][]byte{"gen": []byte(gen)}}
}

func updateOfLayout(from, to string) *filer_pb.UpdateEntryRequest {
	return &filer_pb.UpdateEntryRequest{Directory: "/ckpt/run", Entry: layoutEntry(to, storedChunk).ToProtoEntry(), ExpectedExtended: map[string][]byte{"gen": []byte(from)}}
}

func checkAnswered(t *testing.T, what string, resp *filer_pb.DeleteEntryResponse, err error) {
	t.Helper()
	if err != nil || resp.GetError() != "" {
		t.Fatalf("%s: %v %q", what, err, resp.GetError())
	}
}

func checkRefused(t *testing.T, what string, resp *filer_pb.DeleteEntryResponse, err error) {
	t.Helper()
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("%s: %v %q, want FailedPrecondition", what, err, resp.GetError())
	}
}

func checkNotStored(t *testing.T, store *versionedTxnStore, paths ...string) {
	t.Helper()
	store.mu.Lock()
	defer store.mu.Unlock()
	for _, p := range paths {
		if _, found := store.entries[p]; found {
			t.Fatalf("%s is still stored", p)
		}
	}
}

// A layout object another filer changed after the check, or deleted and put
// back with another generation, is not deleted.
func TestConditionalDeleteKeepsAnEntryAnotherFilerChanged(t *testing.T) {
	update := func(t *testing.T, b *FilerServer) {
		if _, err := b.UpdateEntry(context.Background(), updateOfLayout("1", "2")); err != nil {
			t.Errorf("b's update: %v", err)
		}
	}
	recreate := func(t *testing.T, b *FilerServer) {
		if resp, err := b.DeleteEntry(context.Background(), deleteOfLayout("1")); err != nil || resp.Error != "" {
			t.Errorf("b's delete: %v %q", err, resp.GetError())
		}
		create := &filer_pb.CreateEntryRequest{Directory: "/ckpt/run", Entry: layoutEntry("2", otherChunk).ToProtoEntry(), OExcl: true}
		if resp, err := b.CreateEntry(context.Background(), create); err != nil || resp.Error != "" {
			t.Errorf("b's create: %v %q", err, resp.GetError())
		}
	}
	for _, tc := range []struct {
		name      string
		nth       int32 // the lookup of the layout by a after which b writes
		write     func(*testing.T, *FilerServer)
		events    []string
		conflicts int32 // commits of a's the store refused
	}{
		{"updated after the check", 1, update, []string{layoutPath}, 0},
		{"updated after the transaction read it", 2, update, []string{layoutPath}, 1},
		{"deleted and created again after the check", 1, recreate, []string{layoutPath, layoutPath}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b, store, queue := twoFilersOnOneStore(t)
			store.entries[layoutPath] = layoutEntry("1", storedChunk)
			meanwhile(store, layoutPath, tc.nth, func() { tc.write(t, b) })

			resp, err := a.DeleteEntry(context.Background(), deleteOfLayout("1"))

			checkRefused(t, "a's delete", resp, err)
			if gen := string(storedEntry(t, store, layoutPath).Extended["gen"]); gen != "2" {
				t.Fatalf("the layout has generation %q, want 2", gen)
			}
			if conflicts := store.conflicts.Load(); conflicts != tc.conflicts {
				t.Fatalf("%d commits refused, want %d", conflicts, tc.conflicts)
			}
			checkEvents(t, queue, tc.events...)
			checkDeletions(t, a.filer)
			checkNoStampInFlight(t, a, b)
		})
	}
}

// Two conditional deletes of one entry through two filers: one deletes it, the
// other is refused, as it is when it comes second on one filer.
func TestConditionalDeletesThroughTwoFilersLetOneThrough(t *testing.T) {
	for _, tc := range []struct {
		nth       int32 // the lookup of the layout by a after which b deletes it
		conflicts int32
	}{
		{1, 0}, // before a's transaction
		{2, 0}, // after a's transaction read the layout; the delete's own lookup misses it
		{3, 1}, // after the delete's own lookup; a's commit is refused
	} {
		nth := tc.nth
		t.Run(fmt.Sprintf("after lookup %d", nth), func(t *testing.T) {
			a, b, store, queue := twoFilersOnOneStore(t)
			store.entries[layoutPath] = layoutEntry("1", storedChunk)
			var bResp *filer_pb.DeleteEntryResponse
			var bErr error
			meanwhile(store, layoutPath, nth, func() {
				bResp, bErr = b.DeleteEntry(context.Background(), deleteOfLayout("1"))
			})

			aResp, aErr := a.DeleteEntry(context.Background(), deleteOfLayout("1"))

			checkAnswered(t, "b's delete, which committed first", bResp, bErr)
			if bResp.GetMetadataEvent().GetEventNotification().GetOldEntry().GetName() != "layout" {
				t.Fatalf("b's response carries event %v, want the delete of the layout", bResp.GetMetadataEvent())
			}
			checkRefused(t, "a's delete", aResp, aErr)
			if conflicts := store.conflicts.Load(); conflicts != tc.conflicts {
				t.Fatalf("%d commits refused, want %d", conflicts, tc.conflicts)
			}
			checkNotStored(t, store, layoutPath)
			checkEvents(t, queue, layoutPath)
			checkDeletions(t, a.filer)
			checkDeletions(t, b.filer, storedChunk)
		})
	}
}

// A directory's delete lists or deletes its children, so it keeps its path:
// the check, then the delete, outside a store transaction.
func TestConditionalDeleteOfADirectoryKeepsItsPath(t *testing.T) {
	for _, tc := range []struct {
		name      string
		recursive bool
		children  []string
	}{
		{"without its contents", false, nil},
		{"with its contents", true, []string{"/ckpt/run/table/data"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, _, store, queue := twoFilersOnOneStore(t)
			table := newDirectoryEntry("/ckpt/run/table", 140)
			table.Extended = map[string][]byte{"v": []byte("1")}
			store.entries["/ckpt/run/table"] = table
			for _, p := range tc.children {
				store.entries[p] = fileEntryWithChunk(p, 141, storedChunk)
			}

			resp, err := a.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{
				Directory: "/ckpt/run", Name: "table", IsDeleteData: true, IsRecursive: tc.recursive, ExpectedExtended: map[string][]byte{"v": []byte("1")},
			})

			checkAnswered(t, "delete", resp, err)
			checkNotStored(t, store, append(tc.children, "/ckpt/run/table")...)
			if commits := store.commitCount(); commits != 0 {
				t.Fatalf("%d store transactions, want none", commits)
			}
			checkEvents(t, queue, append(tc.children, "/ckpt/run/table")...)
		})
	}
}

// A commit whose outcome is unknown may or may not have deleted the entry, and
// one refused every time did not: either way nothing is announced and no chunk
// deleted, which an entry that stayed still reads.
func TestConditionalDeleteThatDoesNotCommitAnnouncesAndDeletesNothing(t *testing.T) {
	for _, tc := range []struct {
		name    string
		refusal error
		commits int
	}{
		{"outcome unknown", errors.New("commit timed out"), 1},
		{"refused every time", fmt.Errorf("%w: write conflict", filer.ErrTransactionConflict), entryUpdateAttempts},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, _, store, queue := twoFilersOnOneStore(t)
			store.entries[layoutPath] = layoutEntry("1", storedChunk)
			store.refuse = func(int) error { return tc.refusal }

			resp, err := a.DeleteEntry(context.Background(), deleteOfLayout("1"))

			if err != nil || !strings.Contains(resp.GetError(), tc.refusal.Error()) {
				t.Fatalf("delete: %v %q, want the commit's error", err, resp.GetError())
			}
			if commits := store.commitCount(); commits != tc.commits {
				t.Fatalf("%d commits tried, want %d", commits, tc.commits)
			}
			storedEntry(t, store, layoutPath)
			checkEvents(t, queue)
			checkDeletions(t, a.filer)
		})
	}
}

// A file that expires after the check is gone for the delete as for any
// lookup, whether it expires before the transaction reads it or before the
// delete's own lookup: refused, and left to a lookup outside a transaction to
// remove.
func TestConditionalDeleteOfAFileThatExpiredMeanwhileIsRefused(t *testing.T) {
	const expiresIn, wait = 250 * time.Millisecond, 500 * time.Millisecond
	for _, tc := range []struct {
		name string
		s3   bool
		nth  int32 // the lookup of the layout during which it expires
	}{
		{"S3 expiry, by the transaction's read", true, 2},
		{"S3 expiry, by the delete's own lookup", true, 3},
		{"TTL, by the transaction's read", false, 2},
		{"TTL, by the delete's own lookup", false, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, _, store, queue := twoFilersOnOneStore(t)
			entry := layoutEntry("1", storedChunk)
			entry.TtlSec = 1
			entry.Crtime = time.Now().Add(expiresIn - time.Second)
			entry.Mtime = entry.Crtime
			if tc.s3 {
				entry.Extended[s3_constants.SeaweedFSExpiresS3] = []byte("true")
			}
			store.entries[layoutPath] = entry
			meanwhile(store, layoutPath, tc.nth, func() { time.Sleep(wait) })

			resp, err := a.DeleteEntry(context.Background(), deleteOfLayout("1"))

			checkRefused(t, "delete", resp, err)
			storedEntry(t, store, layoutPath)
			checkEvents(t, queue)
			checkDeletions(t, a.filer)
		})
	}
}

// A delete held to a cutoff keeps an entry modified after it, as before.
func TestConditionalDeleteInTransactionKeepsAnEntryModifiedAfterItsCutoff(t *testing.T) {
	a, _, store, queue := twoFilersOnOneStore(t)
	store.entries[layoutPath] = layoutEntry("1", storedChunk)
	req := deleteOfLayout("1")
	req.IfNotModifiedAfterNs = time.Unix(1699999999, 0).UnixNano()

	resp, err := a.DeleteEntry(context.Background(), req)

	checkAnswered(t, "delete", resp, err)
	storedEntry(t, store, layoutPath)
	checkEvents(t, queue)
	checkDeletions(t, a.filer)
}

// Deleting one name of a hard-linked file keeps the chunks its other name
// reads; deleting the last name deletes them.
func TestConditionalDeleteInTransactionKeepsTheChunksAnotherHardLinkReads(t *testing.T) {
	a, _, store, queue := twoFilersOnOneStore(t)
	store.entries["/dir"] = newDirectoryEntry("/dir", 100)
	hardLinkedTarget(t, store.renameTestStore, 2)
	deleteOf := func(name string) *filer_pb.DeleteEntryRequest {
		return &filer_pb.DeleteEntryRequest{Directory: "/dir", Name: name, IsDeleteData: true, ExpectedExtended: map[string][]byte{"gen": nil}}
	}

	resp, err := a.DeleteEntry(context.Background(), deleteOf("dst.txt"))
	checkAnswered(t, "delete of the first name", resp, err)
	checkDeletions(t, a.filer)

	resp, err = a.DeleteEntry(context.Background(), deleteOf("other.txt"))
	checkAnswered(t, "delete of the last name", resp, err)
	checkDeletions(t, a.filer, replacedChunk)
	checkEvents(t, queue, "/dir/dst.txt", "/dir/other.txt")
}

// A directory that took the place of the file checked is not deleted, with or
// without its contents: its delete keeps its path. Nor is a remote-backed file,
// whose delete deletes the remote object once a mount covers it.
func TestConditionalDeleteRefusesADirectoryThatTookTheCheckedFilesPlace(t *testing.T) {
	directory := &filer_pb.Entry{
		Name: "layout", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: 1700000100, FileMode: uint32(os.ModeDir | 0755)}, Extended: map[string][]byte{"gen": []byte("1")},
	}
	remoteBacked := &filer_pb.Entry{
		Name: "layout", Attributes: &filer_pb.FuseAttributes{Mtime: 1700000100, FileMode: 0644, FileSize: 10}, Extended: map[string][]byte{"gen": []byte("1")},
		RemoteEntry: &filer_pb.RemoteEntry{StorageName: "r1", RemoteSize: 10, RemoteMtime: 1700000000},
	}
	for _, tc := range []struct {
		name      string
		entry     *filer_pb.Entry
		recursive bool
		children  []string
	}{
		{"without its contents", directory, false, nil},
		{"with its contents", directory, true, []string{"part"}},
		{"a remote-backed file", remoteBacked, false, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b, store, queue := twoFilersOnOneStore(t)
			store.entries[layoutPath] = layoutEntry("1", storedChunk)
			meanwhile(store, layoutPath, 1, func() {
				if resp, err := b.DeleteEntry(context.Background(), deleteOfLayout("1")); err != nil || resp.Error != "" {
					t.Errorf("b's delete: %v %q", err, resp.GetError())
				}
				creates := []*filer_pb.CreateEntryRequest{{Directory: "/ckpt/run", Entry: tc.entry}}
				for _, name := range tc.children {
					creates = append(creates, &filer_pb.CreateEntryRequest{Directory: layoutPath, Entry: &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{Mtime: 1700000100, FileMode: 0644}}})
				}
				for _, req := range creates {
					if resp, err := b.CreateEntry(context.Background(), req); err != nil || resp.Error != "" {
						t.Errorf("b's create of %s: %v %q", req.Entry.Name, err, resp.GetError())
					}
				}
			})
			req := deleteOfLayout("1")
			req.IsRecursive = tc.recursive

			resp, err := a.DeleteEntry(context.Background(), req)

			checkRefused(t, "a's delete", resp, err)
			if stored := storedEntry(t, store, layoutPath); stored.IsDirectory() != tc.entry.IsDirectory || (stored.Remote == nil) != (tc.entry.RemoteEntry == nil) {
				t.Fatalf("%s is %+v, not what b made", layoutPath, stored)
			}
			events := []string{layoutPath, layoutPath}
			for _, name := range tc.children {
				storedEntry(t, store, layoutPath+"/"+name)
				events = append(events, layoutPath+"/"+name)
			}
			checkEvents(t, queue, events...)
			checkDeletions(t, a.filer)
		})
	}
}

// Conditional deletes and updates of one entry race through two filers, each
// held to the generation all of them read: one of them goes through.
func TestConditionalDeletesAndUpdatesRacingThroughTwoFilersLetOneThrough(t *testing.T) {
	for round := 0; round < 20; round++ {
		t.Run(fmt.Sprint(round), func(t *testing.T) {
			a, b, store, queue := twoFilersOnOneStore(t)
			store.entries[layoutPath] = layoutEntry("1", storedChunk)
			store.findDelay = time.Millisecond // lets the racers' checks and writes interleave
			var won atomic.Int32
			var wg sync.WaitGroup
			for racer := 0; racer < 6; racer++ {
				wg.Add(1)
				go func(racer int, server *FilerServer) {
					defer wg.Done()
					if racer%3 == 0 {
						_, err := server.UpdateEntry(context.Background(), updateOfLayout("1", fmt.Sprint(2+racer)))
						switch status.Code(err) {
						case codes.OK:
							won.Add(1)
						case codes.FailedPrecondition, codes.NotFound:
						default:
							t.Errorf("update by racer %d: %v", racer, err)
						}
						return
					}
					resp, err := server.DeleteEntry(context.Background(), deleteOfLayout("1"))
					switch {
					case err == nil && resp.Error == "":
						won.Add(1)
					case status.Code(err) != codes.FailedPrecondition:
						t.Errorf("delete by racer %d: %v %q", racer, err, resp.GetError())
					}
				}(racer, []*FilerServer{a, b}[racer%2])
			}
			wg.Wait()
			if n := won.Load(); n != 1 {
				t.Fatalf("%d writes went through, want 1", n)
			}
			checkEvents(t, queue, layoutPath)
			store.mu.Lock()
			_, stays := store.entries[layoutPath]
			store.mu.Unlock()
			deleted := slices.Concat(queuedDeletions(a.filer), queuedDeletions(b.filer))
			if want := []string{storedChunk}; stays && len(deleted) != 0 || !stays && !slices.Equal(deleted, want) {
				t.Fatalf("chunks deleted: %v, with the layout stored: %v", deleted, stays)
			}
			checkNoStampInFlight(t, a, b)
		})
	}
}

// The delete is announced after the commit as it is outside a transaction:
// marked metadata-only when asked, with the request's signatures and origin,
// and returned in the response.
func TestConditionalDeleteInTransactionIsAnnouncedAsBefore(t *testing.T) {
	a, _, store, queue := twoFilersOnOneStore(t)
	store.entries[layoutPath] = layoutEntry("1", storedChunk)
	req := deleteOfLayout("1")
	req.KeepRemoteObject = true
	req.IsFromOtherCluster = true
	req.Signatures = []int32{42}

	resp, err := a.DeleteEntry(context.Background(), req)

	checkAnswered(t, "delete", resp, err)
	events := queue.snapshot()
	if len(events) != 1 {
		t.Fatalf("%d events, want 1", len(events))
	}
	event := events[0].notification
	if !filer.IsMetadataOnlyDelete(event.GetOldEntry()) || !event.GetIsFromOtherCluster() || !slices.Contains(event.GetSignatures(), 42) || !event.GetDeleteChunks() {
		t.Fatalf("event %v, want a metadata-only delete from the other cluster, signed 42, deleting chunks", event)
	}
	if got := resp.GetMetadataEvent().GetEventNotification(); got.GetOldEntry().GetName() != "layout" {
		t.Fatalf("the response carries %v, want the event", got)
	}
}

// A delete under a remote mount deletes the remote object as well, which a
// refused commit would not bring back, so it keeps its path. So does a delete
// of a remote-backed file outside a mount, which deletes the remote object once
// a mount covers it again.
func TestConditionalDeleteUnderARemoteMountKeepsItsPath(t *testing.T) {
	for _, tc := range []struct {
		name string
		dir  string
		call string
	}{
		{"under a remote mount", "/data/m", "delete origin/m/obj.csv"},
		{"a remote-backed file outside a mount", "/data", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, base, client := remoteMountServer(t, nil)
			p := util.NewFullPath(tc.dir, "obj.csv")
			entry := remoteOnlyRenameEntry(string(p), 170)
			entry.Extended = map[string][]byte{"gen": []byte("1")}
			base.entries[string(p)] = entry

			resp, err := server.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{
				Directory: tc.dir, Name: "obj.csv", IsDeleteData: true, ExpectedExtended: map[string][]byte{"gen": []byte("1")},
			})

			checkAnswered(t, "delete", resp, err)
			if commits := client.store.commitCount(); commits != 0 {
				t.Fatalf("%d store transactions, want none", commits)
			}
			if tc.call != "" && !slices.Contains(client.recorded(), tc.call) {
				t.Fatalf("remote calls %v, want the object deleted", client.recorded())
			}
			if _, err := base.FindEntry(context.Background(), p); !errors.Is(err, filer_pb.ErrNotFound) {
				t.Fatalf("%s: %v, want it deleted", p, err)
			}
		})
	}
}

// A scoped delete checks WORM again inside the transaction: the file the check
// before it read may have been replaced by one WORM holds.
func TestScopedConditionalDeleteChecksWormAgainInTheTransaction(t *testing.T) {
	fs, scope, store := newScopedWormServer(t)
	conf := fs.filer.FilerConf
	fs.filer = newRenameTestFiler(t, conflictRefusingStore{&txnRenameStore{renameTestStore: store}})
	fs.filer.FilerConf = conf
	queue := &captureQueue{}
	swapNotificationQueue(t, queue)
	path := insertScopedWormEntry(t, store, "layout", time.Time{})
	store.entries[string(path)].Extended = map[string][]byte{"gen": []byte("1")}
	var lookups atomic.Int32
	store.afterFind = func(p util.FullPath) {
		// after the scope's WORM check and the condition's lookup
		if p == path && lookups.Add(1) == 2 {
			store.mu.Lock()
			held := store.entries[string(path)].ShallowClone()
			held.WORMEnforcedAtTsNs = time.Now().UnixNano()
			store.entries[string(path)] = held
			store.mu.Unlock()
		}
	}

	err := scopedWormUnary(t, scope, "DeleteEntry", &filer_pb.DeleteEntryRequest{
		Directory: aliceWS, Name: "layout", IsDeleteData: true, ExpectedExtended: map[string][]byte{"gen": []byte("1")},
	}, func(ctx context.Context, request any) (any, error) {
		return fs.DeleteEntry(ctx, request.(*filer_pb.DeleteEntryRequest))
	})

	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("delete: %v, want PermissionDenied", err)
	}
	if _, found := store.entries[string(path)]; !found {
		t.Fatalf("the file WORM holds was deleted")
	}
	if events := queue.snapshot(); len(events) != 0 {
		t.Fatalf("%d events, want none", len(events))
	}
}
