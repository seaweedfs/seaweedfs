package meta_cache

import (
	"context"
	"reflect"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// findHookStore runs onFind once, inside the first FindEntry after it is
// armed: at that point the caller holds the cache lock and has read the entry
// but nothing else yet.
type findHookStore struct {
	filer.VirtualFilerStore
	armed  atomic.Bool
	onFind func()
}

func (s *findHookStore) FindEntry(ctx context.Context, fp util.FullPath) (*filer.Entry, error) {
	entry, err := s.VirtualFilerStore.FindEntry(ctx, fp)
	if s.armed.CompareAndSwap(true, false) {
		s.onFind()
	}
	return entry, err
}

func peerEvent(tsNs int64, oldEntry, newEntry *filer_pb.Entry) *filer_pb.SubscribeMetadataResponse {
	event := &filer_pb.SubscribeMetadataResponse{
		Directory:         "/dir",
		TsNs:              tsNs,
		EventNotification: &filer_pb.EventNotification{OldEntry: oldEntry, NewEntry: newEntry},
	}
	if newEntry != nil {
		event.EventNotification.NewParentPath = "/dir"
	}
	return event
}

// A rename over f reaches the cache as two events, the removal of the old f
// and then the rename that puts the new one there. A lookup that misses f
// between the two must find the tombstone of the first, which sends it to the
// filer. Here the second event is waiting for the cache lock from the moment
// the lookup has missed the entry, so it is applied as soon as the lookup lets
// go of the lock: a lookup that read the record under a second hold found the
// new entry's record, not a tombstone, and answered that f does not exist.
func TestFindEntryOrRemovalReadsTheEntryAndItsRecordUnderOneLock(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/dir": true})
	defer mc.Shutdown()
	store := &findHookStore{VirtualFilerStore: mc.localStore}
	mc.localStore = store
	ctx := context.Background()

	const (
		listedTsNs        = 1000
		tmpWrittenTsNs    = 1500
		targetRemovedTsNs = 2000
		renamedTsNs       = 2001
	)
	first, tmp, second := fileEntry("f", 1), fileEntry("f.tmp", 2), fileEntry("f", 2)
	for _, event := range []*filer_pb.SubscribeMetadataResponse{
		peerEvent(listedTsNs, nil, first),
		peerEvent(tmpWrittenTsNs, nil, tmp),
		peerEvent(targetRemovedTsNs, first, nil),
	} {
		if err := mc.ApplyMetadataResponse(ctx, event, SubscriberMetadataResponseApplyOptions); err != nil {
			t.Fatalf("apply the event at %d: %v", event.TsNs, err)
		}
	}

	renamed := make(chan error, 1)
	renameWaiting := false
	store.onFind = func() {
		go func() {
			renamed <- mc.ApplyMetadataResponse(ctx, peerEvent(renamedTsNs, tmp, second), SubscriberMetadataResponseApplyOptions)
		}()
		// A reader cannot take the lock once a writer waits for it.
		deadline := time.Now().Add(30 * time.Second)
		for mc.TryRLock() {
			mc.RUnlock()
			if time.Now().After(deadline) {
				return
			}
			runtime.Gosched()
		}
		renameWaiting = true
	}
	store.armed.Store(true)
	entry, _, removedTsNs, removalToConfirm, err := mc.FindEntryOrRemoval(ctx, "/dir/f")
	if !renameWaiting {
		t.Fatal("the rename's event did not come to wait for the cache lock during the lookup")
	}
	if entry != nil || err != filer_pb.ErrNotFound {
		t.Fatalf("the lookup between the two events found %v with %v, want no entry", entry, err)
	}
	if !removalToConfirm || removedTsNs != targetRemovedTsNs {
		t.Fatalf("the lookup between the two events got removalToConfirm=%v at %d, want true at %d: it would answer ENOENT for a name the cache holds once the rename's event is applied",
			removalToConfirm, removedTsNs, targetRemovedTsNs)
	}

	if err := <-renamed; err != nil {
		t.Fatalf("apply the rename: %v", err)
	}
	entry, versionTsNs, _, removalToConfirm, err := mc.FindEntryOrRemoval(ctx, "/dir/f")
	if err != nil || entry == nil || versionTsNs != renamedTsNs || removalToConfirm {
		t.Fatalf("the lookup after the rename's event found %v at %d with removalToConfirm=%v and %v, want the entry at %d",
			entry, versionTsNs, removalToConfirm, err, renamedTsNs)
	}
}

// What FindEntryOrRemoval answers for each way the cache can have or lack an
// entry: only a removal by an event that the filer has not confirmed is one
// to ask the filer about.
func TestFindEntryOrRemovalAnswers(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/dir": true})
	defer mc.Shutdown()
	ctx := context.Background()
	const path = util.FullPath("/dir/f")

	apply := func(tsNs int64, oldEntry, newEntry *filer_pb.Entry) {
		t.Helper()
		if err := mc.ApplyMetadataResponse(ctx, peerEvent(tsNs, oldEntry, newEntry), SubscriberMetadataResponseApplyOptions); err != nil {
			t.Fatalf("apply the event at %d: %v", tsNs, err)
		}
	}
	wantEntry := func(when string, at util.FullPath, wantVersionTsNs int64) {
		t.Helper()
		entry, versionTsNs, removedTsNs, removalToConfirm, err := mc.FindEntryOrRemoval(ctx, at)
		if err != nil || entry == nil || versionTsNs != wantVersionTsNs || removedTsNs != 0 || removalToConfirm {
			t.Fatalf("%s %s: entry %v at %d, removalToConfirm=%v at %d, %v; want the entry at %d",
				at, when, entry, versionTsNs, removalToConfirm, removedTsNs, err, wantVersionTsNs)
		}
		found, foundTsNs, err := mc.FindEntry(ctx, at)
		if err != nil || found == nil || foundTsNs != versionTsNs || found.Mtime != entry.Mtime {
			t.Fatalf("%s %s: FindEntry answers %v at %d with %v, FindEntryOrRemoval %v at %d", at, when, found, foundTsNs, err, entry, versionTsNs)
		}
	}
	wantNone := func(when string, at util.FullPath, wantRemovedTsNs int64, wantToConfirm bool) {
		t.Helper()
		entry, versionTsNs, removedTsNs, removalToConfirm, err := mc.FindEntryOrRemoval(ctx, at)
		if err != filer_pb.ErrNotFound || entry != nil || versionTsNs != 0 {
			t.Fatalf("%s %s: entry %v at %d with %v, want none", at, when, entry, versionTsNs, err)
		}
		if removalToConfirm != wantToConfirm || removedTsNs != wantRemovedTsNs {
			t.Fatalf("%s %s: removalToConfirm=%v at %d, want %v at %d", at, when, removalToConfirm, removedTsNs, wantToConfirm, wantRemovedTsNs)
		}
	}

	wantNone("which the cache never held", path, 0, false)

	apply(1000, nil, fileEntry("f", 1))
	wantEntry("after a peer created it", path, 1000)

	apply(2000, fileEntry("f", 1), nil)
	wantNone("after a peer's event removed it", path, 2000, true)
	wantNone("asked again before the filer answered", path, 2000, true)

	// The filer's answer about an earlier removal does not confirm this one.
	mc.ConfirmRemoval(ctx, path, 1999)
	wantNone("after another removal was confirmed", path, 2000, true)
	mc.ConfirmRemoval(ctx, path, 2000)
	wantNone("after the filer confirmed it gone", path, 0, false)

	apply(3000, nil, fileEntry("f", 3))
	wantEntry("after a peer created it again", path, 3000)

	// This mount's own unlink leaves no event's word to check.
	if err := mc.DeleteEntry(ctx, path); err != nil {
		t.Fatalf("delete: %v", err)
	}
	wantNone("after this mount deleted it", path, 0, false)

	// A rename takes its source away by an event too, and puts an entry at
	// its target, whatever was recorded there.
	apply(4000, nil, fileEntry("f.tmp", 4))
	apply(5000, fileEntry("f.tmp", 4), fileEntry("f", 4))
	wantNone("after a peer renamed it away", "/dir/f.tmp", 5000, true)
	wantEntry("after a peer renamed a file to it", path, 5000)

	// Confirming a removal keeps what its event reported about the file.
	reported, removed := mc.RemovedSince(ctx, "/dir/f.tmp", 5000)
	if !removed || reported.RenamedTo != path {
		t.Fatalf("the removal of f.tmp is recorded as %+v (%v), want it renamed to %s", reported, removed, path)
	}
	mc.ConfirmRemoval(ctx, "/dir/f.tmp", 5000)
	wantNone("after the filer confirmed it gone", "/dir/f.tmp", 0, false)
	if confirmed, removed := mc.RemovedSince(ctx, "/dir/f.tmp", 5000); !removed || !reflect.DeepEqual(confirmed, reported) {
		t.Fatalf("once confirmed, the removal of f.tmp is recorded as %+v (%v), want %+v", confirmed, removed, reported)
	}

	// An entry past its TTL is not there, and no event removed it.
	expired := &filer.Entry{FullPath: "/dir/expired", Attr: filer.Attr{Crtime: time.Unix(1, 0), Mtime: time.Unix(1, 0), Mode: 0o644, TtlSec: 1}}
	if err := mc.InsertEntry(ctx, expired, 6000); err != nil {
		t.Fatalf("insert an expired entry: %v", err)
	}
	wantNone("which is past its TTL", "/dir/expired", 0, false)
}
