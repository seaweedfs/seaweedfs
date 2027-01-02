package weed_server

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

// emptyingStore is the shared store as one filer sees it. Like a SQL store or TiKV it does
// not delete what is below the folders in a folder. Another filer acts right after the
// first delete of what is in folder.
type emptyingStore struct {
	*racingStore
	folder   util.FullPath
	act      func()
	listings int    // of folder since then
	listed   func() // after the second one, which is for the events
}

func (s *emptyingStore) DeleteFolderChildren(ctx context.Context, folder util.FullPath) error {
	var children []util.FullPath
	_, err := s.racingStore.ListDirectoryEntries(ctx, folder, "", false, 1000, func(entry *filer.Entry) (bool, error) {
		children = append(children, entry.FullPath)
		return true, nil
	})
	for _, child := range children {
		err = errors.Join(err, s.racingStore.DeleteEntry(ctx, child))
	}
	if folder == s.folder && s.act != nil { // other folders are deleted at the same time
		act := s.act
		s.act = nil
		act()
	}
	return err
}

func (s *emptyingStore) ListDirectoryPrefixedEntries(ctx context.Context, dir util.FullPath, start string, includeStart bool, limit int64, prefix string, each filer.ListEachEntryFunc) (string, error) {
	last, err := s.racingStore.ListDirectoryPrefixedEntries(ctx, dir, start, includeStart, limit, prefix, each)
	if dir == s.folder && s.act == nil {
		if s.listings++; s.listings == 2 && s.listed != nil {
			s.listed()
		}
	}
	return last, err
}

// followed is what somebody has at the end who has applied the events in their order.
func followed(events []capturedEvent) map[string]bool {
	has := map[string]bool{}
	for _, event := range events {
		if event.notification.NewEntry != nil {
			has[event.key] = true
			continue
		}
		for p := range has {
			if p == event.key || strings.HasPrefix(p, event.key+"/") {
				delete(has, p)
			}
		}
	}
	return has
}

// A file is created in a folder that another filer is deleting with all that is in it,
// after that one has emptied the folder. The folder is there again for the file, with those
// above it, and whoever follows the events has the same.
func TestFileCreatedInAFolderThatAnotherFilerDeletesWithAllInIt(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name, folder string // where the file is created
		left         []string
	}{
		{"in the folder", "/ckpt/run", []string{"/ckpt", "/ckpt/run", "/ckpt/run/late"}},
		{"in one below it", "/ckpt/run/a/b", []string{"/ckpt", "/ckpt/run", "/ckpt/run/a", "/ckpt/run/a/b", "/ckpt/run/a/b/late"}},
	} {
		for _, check := range parentChecks {
			t.Run(tc.name+", "+check.name, func(t *testing.T) {
				queue := &captureQueue{}
				swapNotificationQueue(t, queue)
				shared := newRenameTestStore()
				h := newRacingFilers(t, shared)
				h.a.filer.SetStoreShared(func() bool { return true })
				create := func(path util.FullPath, skipParents bool) {
					if resp, err := h.b.CreateEntry(ctx, raceTestCreateRequest(path, skipParents)); err != nil || resp.Error != "" {
						t.Errorf("create %s: %v %v", path, err, resp)
					}
				}
				for _, p := range []util.FullPath{"/ckpt/run/f", "/ckpt/run/a/f", "/ckpt/run/a/b/f", "/ckpt/run/c/f"} {
					create(p, false)
				}
				for p, entry := range shared.entries {
					if entry.IsDirectory() && p != "/ckpt" {
						entry.Mime, entry.FileSize, entry.Content = "text/plain", 3, []byte("abc") // an S3 object of that name
					}
				}
				h.a.filer.Store = filer.NewFilerStoreWrapper(&emptyingStore{racingStore: &racingStore{shared}, folder: util.FullPath(tc.folder), act: func() {
					create(util.FullPath(tc.folder).Child("late"), check.skip)
				}})

				resp, err := h.a.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{Directory: "/ckpt", Name: "run", IsRecursive: true, IsDeleteData: true})
				if err != nil || resp.Error != "" {
					t.Fatalf("delete: %v %v", err, resp)
				}

				requireNoOrphans(t, shared)
				var left, has []string
				for p, entry := range shared.entries {
					if p != "/" {
						left = append(left, p)
					}
					if entry.IsDirectory() && entry.ToProtoEntry().IsDirectoryKeyObject() {
						t.Errorf("the object at %s is there again", p)
					}
				}
				for p := range followed(queue.snapshot()) {
					has = append(has, p)
				}
				slices.Sort(left)
				slices.Sort(has)
				if !slices.Equal(left, tc.left) {
					t.Errorf("left: %v, want %v", left, tc.left)
				}
				if !slices.Equal(has, tc.left) {
					t.Errorf("who follows the events has %v, want %v", has, tc.left)
				}
			})
		}
	}
}

// The file is deleted again while its event is about to be sent once more. That event is
// older than the delete's, for whoever gets it later.
func TestFileDeletedWhileItIsAnnouncedOnceMore(t *testing.T) {
	ctx := context.Background()
	swapNotificationQueue(t, &captureQueue{})
	shared := newRenameTestStore()
	h := newRacingFilers(t, shared)
	h.a.filer.SetStoreShared(func() bool { return true })
	const folder, late = util.FullPath("/ckpt/run"), util.FullPath("/ckpt/run/late")
	create := func(path util.FullPath) {
		if err := createOf(h.b, path, false)(); err != nil {
			t.Errorf("create %s: %v", path, err)
		}
	}
	create("/ckpt/run/f")
	var deleted *filer_pb.SubscribeMetadataResponse
	h.a.filer.Store = filer.NewFilerStoreWrapper(&emptyingStore{racingStore: &racingStore{shared}, folder: folder, act: func() { create(late) }, listed: func() {
		resp, err := h.b.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{Directory: string(folder), Name: late.Name()})
		if err != nil || resp.Error != "" {
			t.Errorf("delete %s: %v %v", late, err, resp)
		}
		deleted = resp.GetMetadataEvent()
	}})

	sinkCtx, sink := filer.WithMetadataEventSink(ctx)
	if err := h.a.filer.DeleteEntryMetaAndData(sinkCtx, folder, true, false, false, false, nil, time.Time{}); err != nil {
		t.Fatal(err)
	}
	if event := sink.Last().GetEventNotification(); event.GetNewEntry() != nil || event.GetOldEntry().GetName() != folder.Name() {
		t.Errorf("the request answers with %v, and not with the delete it was sent for", event)
	}
	announced := &filer_pb.SubscribeMetadataResponse{} // the last create of this filer
	if _, _, err := h.a.filer.LocalMetaLogBuffer.LoopProcessLogData("test", log_buffer.NewMessagePosition(1, gapResumeCursorOffset), math.MaxInt64, func() bool { return false }, func(logEntry *filer_pb.LogEntry) (bool, error) {
		event := &filer_pb.SubscribeMetadataResponse{}
		err := proto.Unmarshal(logEntry.Data, event)
		if event.GetEventNotification().GetNewEntry() != nil {
			announced = event
		}
		return false, err
	}); err != nil {
		t.Fatal(err)
	}
	if name := announced.GetEventNotification().GetNewEntry().GetName(); name != late.Name() || deleted == nil {
		t.Fatalf("announced %q, and deleted it in between: %v", name, deleted)
	}
	if want := announced.GetEventNotification().GetNewEntry().GetCommitTsNs(); announced.MutationTsNs < want || want == 0 {
		t.Errorf("it was written at %d, and announced with %d", want, announced.MutationTsNs)
	}
	if fence := h.a.filer.LogFenceTsNs(); announced.MutationTsNs >= announced.TsNs || announced.TsNs > fence {
		t.Errorf("announced at %d with the stamp %d: a write under way would be older", announced.TsNs, announced.MutationTsNs)
	}
	if announced.MutationTsNs == 0 || announced.MutationTsNs >= deleted.TsNs {
		t.Errorf("it was written at %d, and deleted at %d", announced.MutationTsNs, deleted.TsNs)
	}
}

// Another filer makes a folder with a file in it where the delete has already listed the
// folders. Both are deleted with the others.
func TestFolderMadeWhereAnotherFilerDeletesAllFolders(t *testing.T) {
	ctx := context.Background()
	for _, late := range []util.FullPath{"/ckpt/run/new/late", "/ckpt/run/a/new/late", "/ckpt/run/a/b2/new/late"} {
		t.Run(string(late), func(t *testing.T) {
			queue := &captureQueue{}
			swapNotificationQueue(t, queue)
			shared := newRenameTestStore()
			h := newRacingFilers(t, shared)
			h.a.filer.SetStoreShared(func() bool { return true })
			create := func(path util.FullPath) {
				if resp, err := h.b.CreateEntry(ctx, raceTestCreateRequest(path, false)); err != nil || resp.Error != "" {
					t.Errorf("create %s: %v %v", path, err, resp)
				}
			}
			for _, p := range []util.FullPath{"/ckpt/run/f", "/ckpt/run/a/f", "/ckpt/run/a/b/f"} {
				create(p)
			}
			h.a.filer.Store = filer.NewFilerStoreWrapper(&emptyingStore{racingStore: &racingStore{shared}, folder: "/ckpt/run/a/b", act: func() { create(late) }})

			resp, err := h.a.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{Directory: "/ckpt", Name: "run", IsRecursive: true, IsDeleteData: true})
			if err != nil || resp.Error != "" {
				t.Fatalf("delete: %v %v", err, resp)
			}

			for p := range shared.entries {
				if strings.HasPrefix(p, "/ckpt/") {
					t.Errorf("%s is still stored", p)
				}
			}
			if has := followed(queue.snapshot()); len(has) != 1 || !has["/ckpt"] {
				t.Errorf("who follows the events has %v, want /ckpt", has)
			}
		})
	}
}

// actingQueue acts before the nth create event of path is sent, and before the second
// one that says it is deleted.
type actingQueue struct {
	captureQueue
	path     string
	nth      int
	act      func()
	deletes  int
	onDelete func()
}

func (q *actingQueue) SendMessage(key string, message proto.Message) error {
	if event, ok := message.(*filer_pb.EventNotification); ok && key == q.path && event.NewEntry != nil {
		if q.nth--; q.nth == 0 {
			q.act()
		}
	} else if ok && key == q.path {
		if q.deletes++; q.deletes == 2 && q.onDelete != nil {
			q.onDelete()
		}
	}
	return q.captureQueue.SendMessage(key, message)
}

// The file is deleted or written again just before its event is sent once more, or deleted
// then and written again before the event of that is sent. Whoever follows the events has
// what is stored.
func TestFileChangedWhileItsEventIsSentAgain(t *testing.T) {
	ctx := context.Background()
	const late = "/ckpt/run/late"
	for _, tc := range []struct{ deleted, again bool }{{true, false}, {false, true}, {true, true}} {
		t.Run(fmt.Sprintf("deleted %v, written again %v", tc.deleted, tc.again), func(t *testing.T) {
			queue := &actingQueue{path: late, nth: 2}
			swapNotificationQueue(t, queue)
			shared := newRenameTestStore()
			h := newRacingFilers(t, shared)
			h.a.filer.SetStoreShared(func() bool { return true })
			write := func(mtime int64) {
				req := raceTestCreateRequest(late, false)
				req.Entry.Attributes.Mtime = mtime
				if resp, err := h.b.CreateEntry(ctx, req); err != nil || resp.Error != "" {
					t.Errorf("create: %v %v", err, resp)
				}
			}
			queue.act = func() {
				if !tc.deleted {
					write(1700000200)
				} else if resp, err := h.b.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{Directory: "/ckpt/run", Name: "late"}); err != nil || resp.Error != "" {
					t.Errorf("delete: %v %v", err, resp)
				}
			}
			if tc.deleted && tc.again {
				queue.onDelete = func() { write(1700000200) }
			}
			for i, p := range []string{"/ckpt", "/ckpt/run"} {
				shared.entries[p] = newDirectoryEntry(p, uint64(100+i))
			}
			h.a.filer.Store = filer.NewFilerStoreWrapper(&emptyingStore{racingStore: &racingStore{shared}, folder: "/ckpt/run", act: func() { write(1700000100) }})

			if resp, err := h.a.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{Directory: "/ckpt", Name: "run", IsRecursive: true}); err != nil || resp.Error != "" {
				t.Fatalf("delete: %v %v", err, resp)
			}

			if queue.nth > 0 {
				t.Fatal("the event was not sent again")
			}
			events := queue.snapshot()
			if has := followed(events)[late]; has != tc.again || has != (shared.entries[late] != nil) {
				t.Errorf("who follows the events has the file: %v, want %v", has, tc.again)
			}
			for _, event := range slices.Backward(events) {
				if event.key == late && event.notification.NewEntry != nil {
					if got := event.notification.NewEntry.Attributes.Mtime; tc.again && got != 1700000200 {
						t.Errorf("the last event has mtime %d, want that of the last write", got)
					}
					break
				}
			}
		})
	}
}

// A file that is created in a bucket while it is deleted goes with the bucket.
func TestFileCreatedInABucketThatAnotherFilerDeletes(t *testing.T) {
	ctx := context.Background()
	swapNotificationQueue(t, &captureQueue{})
	shared := newRenameTestStore()
	h := newRacingFilers(t, shared)
	for _, fs := range []*FilerServer{h.a, h.b} {
		fs.filer.DirBucketsPath = "/buckets"
	}
	h.a.filer.SetStoreShared(func() bool { return true })
	// others use the collection, so it stays and the test needs no master to drop it
	shared.entries[filer.SharedCollectionsDir+"/test_b"] = newDirectoryEntry(filer.SharedCollectionsDir+"/test_b", 103)
	shared.entries["/buckets"] = newDirectoryEntry("/buckets", 100)
	shared.entries["/buckets/b"] = newDirectoryEntry("/buckets/b", 101)
	shared.entries["/buckets/b/d"] = newDirectoryEntry("/buckets/b/d", 102)
	h.a.filer.Store = filer.NewFilerStoreWrapper(&emptyingStore{racingStore: &racingStore{shared}, folder: "/buckets/b/d", act: func() {
		if resp, err := h.b.CreateEntry(ctx, raceTestCreateRequest("/buckets/b/d/late", false)); err != nil || resp.Error != "" {
			t.Errorf("create: %v %v", err, resp)
		}
	}})

	if err := h.a.filer.DeleteEntryMetaAndData(ctx, "/buckets/b", true, false, false, false, nil, time.Time{}); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"/buckets/b", "/buckets/b/d"} {
		if shared.entries[p] != nil {
			t.Errorf("%s is there again", p)
		}
	}
}
