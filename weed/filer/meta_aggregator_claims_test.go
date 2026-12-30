package filer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A peer with a store of its own was out of reach, and the clients went on to
// read here. They skip what lies before the position they have, so what was
// changed on the peer meanwhile gets a later one than its time.
func TestLateChangeOfACopiedPeerComesAfterTheClaims(t *testing.T) {
	now := time.Now()
	claimed, away := now.Add(-time.Second).UnixNano(), now.Add(-time.Hour).UnixNano()
	copied, shared := pb.ServerAddress("copied:8888"), pb.ServerAddress("shared:8888")
	for name, c := range map[string]struct {
		peer  pb.ServerAddress
		claim func(ma *MetaAggregator)
		at    []int64
		want  []int64
	}{
		"a client read here": {copied, func(ma *MetaAggregator) { ma.ClaimThrough(claimed) },
			[]int64{away, away + 5, claimed}, []int64{claimed + 1, claimed + 2, claimed + 3}},
		"a client follows from there": {copied, func(ma *MetaAggregator) { ma.NoteFollowed(claimed) },
			[]int64{away}, []int64{claimed + 1}},
		"changed later": {copied, func(ma *MetaAggregator) { ma.ClaimThrough(claimed) },
			[]int64{claimed + 5}, []int64{claimed + 5}},
		"no claim": {copied, func(ma *MetaAggregator) {}, []int64{away}, []int64{away}},
		// the read of the store showed the change
		"a peer on the same store": {shared, func(ma *MetaAggregator) { ma.ClaimThrough(claimed) },
			[]int64{away}, []int64{away}},
	} {
		t.Run(name, func(t *testing.T) {
			ma := newOrderTestAggregator(t)
			ma.filer = newReplayTestFiler(newStubFilerStore())
			c.claim(ma) // while the peer is not followed
			ma.TrackPeerForTesting(c.peer)
			ma.NotePeerStoreForTesting(c.peer, c.peer == shared)
			for i, at := range c.at {
				event := deleteEvent("/dir", "file", at)
				if err := ma.DeliverPeerEventForTesting(c.peer, event); err != nil {
					t.Fatalf("deliver: %v", err)
				}
				if event.TsNs != c.want[i] {
					t.Errorf("the event of %d goes on as one at %d, want %d", at, event.TsNs, c.want[i])
				}
			}
			expectAppended(t, ma, "after the peer is back", c.want...)
		})
	}
}

// What a peer with a store of its own did not bring yet is in no read here, for
// however long it is behind.
func TestClaimEndsWhereACopiedPeerIs(t *testing.T) {
	now := time.Now().UnixNano()
	behind := now - int64(time.Hour)
	self, copied, shared := pb.ServerAddress("self:8888"), pb.ServerAddress("copied:8888"), pb.ServerAddress("shared:8888")
	ma := newOrderTestAggregator(t)
	ma.self = self
	for _, peer := range []pb.ServerAddress{self, copied, shared} {
		ma.TrackPeerForTesting(peer)
	}
	ma.NotePeerStoreForTesting(copied, false)
	ma.NotePeerStoreForTesting(shared, true)
	ma.advancePeerWatermark(self, behind)
	ma.advancePeerWatermark(shared, behind)
	if got := ma.ClaimThrough(now); got != now {
		t.Fatalf("claim through %d before the peer said anything, want %d", got, now)
	}
	ma.advancePeerWatermark(copied, behind)
	if got := ma.ClaimThrough(now + 1); got != behind {
		t.Fatalf("claim through %d, want %d, where the peer is", got, behind)
	}
	ma.advancePeerWatermark(copied, now)
	if got := ma.ClaimThrough(now + 1); got != now {
		t.Fatalf("claim through %d, want %d, where the peer is now", got, now)
	}
}

// Both sides changed a file while they could not reach each other. The later
// change stays, on the filer and with its clients, which would take the earlier
// one for the later by its position.
func TestReplacedChangeIsNotHandedOn(t *testing.T) {
	now := time.Now()
	saved, theirs, ours := now.Add(-time.Hour).UnixNano(), now.Add(-time.Minute).UnixNano(), now.Add(-time.Second).UnixNano()
	move := func(from, to string) *filer_pb.SubscribeMetadataResponse {
		return &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: theirs, EventNotification: &filer_pb.EventNotification{
			OldEntry: &filer_pb.Entry{Name: from}, NewEntry: &filer_pb.Entry{Name: to}, NewParentPath: "/other"}}
	}
	folder := func(event *filer_pb.SubscribeMetadataResponse) *filer_pb.SubscribeMetadataResponse {
		event.EventNotification.OldEntry.IsDirectory = true
		if event.EventNotification.NewEntry != nil {
			event.EventNotification.NewEntry.IsDirectory = true
		}
		return event
	}
	for name, c := range map[string]struct {
		event           *filer_pb.SubscribeMetadataResponse
		claimed, logged int64
		handedOn        []string
	}{
		"changed":                  {overwriteEvent("/dir", "ours", theirs, "theirs"), ours, 0, nil},
		"created":                  {createEvent("/dir", "ours", theirs), ours, 0, nil},
		"deleted":                  {deleteEvent("/dir", "ours", theirs), ours, 0, nil},
		"the log is past it":       {deleteEvent("/dir", "ours", theirs), 0, theirs, nil},
		"another file":             {createEvent("/dir", "file", theirs), ours, 0, []string{"/dir/file > /dir/file"}},
		"moved away":               {move("ours", "file"), ours, 0, []string{"/other/file > /other/file"}},
		"moved over ours":          {move("file", "ours"), ours, 0, []string{"/dir/file > "}},
		"moved from ours to ours":  {move("ours", "ours"), ours, 0, nil},
		"another file moved":       {move("file", "file"), ours, 0, []string{"/dir/file > /other/file"}},
		"a folder with ours in it": {folder(deleteEvent("/", "dir", theirs)), ours, 0, nil},
		"that folder moved":        {folder(&filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: theirs, EventNotification: &filer_pb.EventNotification{OldEntry: &filer_pb.Entry{Name: "dir"}, NewEntry: &filer_pb.Entry{Name: "moved"}, NewParentPath: "/"}}), ours, 0, []string{"/moved > /moved"}},
		"an older folder":          {folder(deleteEvent("/", "older", theirs)), ours, 0, []string{"/older > "}},
		"older files beside ours":  {folder(deleteEvent("/", "mixed", theirs)), ours, 0, []string{"/mixed/old > ", "/mixed/sub/file > ", "/mixed/sub > "}},
		"changed after ours":       {overwriteEvent("/dir", "ours", ours+1, "theirs"), ours + 2, 0, []string{"/dir/ours > /dir/ours"}},
		"its position is in order": {overwriteEvent("/dir", "ours", theirs, "theirs"), theirs - 1, theirs - 1, []string{"/dir/ours > /dir/ours"}},
	} {
		t.Run(name, func(t *testing.T) {
			f, _, subscribe := (&resumingPeer{responses: []*filer_pb.SubscribeMetadataResponse{c.event}}).follow(t, newStubFilerStore(), saved)
			for _, path := range []util.FullPath{"/dir/ours", "/other/ours", "/mixed/ours"} {
				if err := f.Store.InsertEntry(context.Background(), &Entry{FullPath: path, Content: []byte("ours"), CommitTsNs: ours}); err != nil {
					t.Fatalf("insert: %v", err)
				}
			}
			for _, path := range []util.FullPath{"/dir", "/older", "/older/sub", "/older/sub/file", "/mixed", "/mixed/old", "/mixed/sub", "/mixed/sub/file"} {
				mode := os.ModeDir | 0755
				if name := path.Name(); name == "file" || name == "old" {
					mode = 0644
				}
				if err := f.Store.InsertEntry(context.Background(), &Entry{FullPath: path, Attr: Attr{Mode: mode}, CommitTsNs: saved}); err != nil {
					t.Fatalf("insert: %v", err)
				}
			}
			f.MetaAggregator.NoteFollowed(c.claimed)
			f.MetaAggregator.MetaLogBuffer.LastTsNs.Store(c.logged)
			if err := subscribe(make(chan struct{})); err == nil {
				t.Fatal("the subscription did not end")
			}
			var got []string
			if err := f.MetaAggregator.EventsSince(1, func(event *filer_pb.SubscribeMetadataResponse) {
				from, to := filer_pb.MetadataEventSourceFullPath(event), ""
				if event.EventNotification.NewEntry != nil {
					to = filer_pb.MetadataEventTargetFullPath(event)
				}
				got = append(got, from+" > "+to)
				if at := eventMutationTsNs(event); at != c.event.TsNs {
					t.Errorf("handed on with the time %d, want %d", at, c.event.TsNs)
				}
			}); err != nil {
				t.Fatalf("read the events: %v", err)
			}
			if !slices.Equal(got, c.handedOn) {
				t.Fatalf("handed on %q, want %q", got, c.handedOn)
			}
			if entry, err := f.Store.FindEntry(context.Background(), "/dir/ours"); name != "changed after ours" && (err != nil || !slices.Equal(entry.Content, []byte("ours"))) {
				t.Fatalf("the later change is gone from the store: %+v, %v", entry, err)
			}
			if _, err := f.Store.FindEntry(context.Background(), "/mixed/ours"); err != nil {
				t.Fatalf("the later file is gone from its folder: %v", err)
			}
		})
	}
}

// flakyListStore fails its first listing.
type flakyListStore struct {
	*stubFilerStore
	listed atomic.Bool
}

func (s *flakyListStore) ListDirectoryPrefixedEntries(ctx context.Context, dirPath util.FullPath, startFileName string, includeStartFile bool, limit int64, prefix string, eachEntryFunc ListEachEntryFunc) (string, error) {
	if !s.listed.Swap(true) {
		return "", errors.New("i/o timeout talking to store")
	}
	return s.stubFilerStore.ListDirectoryPrefixedEntries(ctx, dirPath, startFileName, includeStartFile, limit, prefix, eachEntryFunc)
}

// What the store takes of an event is not guessed when it can not be read, and
// does not change until the event has its position.
func TestLateChangeIsHandedOnAsTheStoreTakesIt(t *testing.T) {
	now := time.Now()
	saved, theirs, ours := now.Add(-time.Hour).UnixNano(), now.Add(-time.Minute).UnixNano(), now.Add(-time.Second).UnixNano()
	store := &flakyListStore{stubFilerStore: newStubFilerStore()}
	f := newReplayTestFiler(store)
	for path, at := range map[util.FullPath]int64{"/dir": saved, "/dir/old": saved, "/dir/ours": ours} {
		entry := &Entry{FullPath: path, CommitTsNs: at}
		if path == "/dir" {
			entry.Mode = os.ModeDir | 0755
		}
		if err := f.Store.InsertEntry(context.Background(), entry); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	event := deleteEvent("/", "dir", theirs)
	event.EventNotification.OldEntry.IsDirectory = true
	var handedOn []string
	err := replicateMetadataChange(f, "peer:1", event, func(event *filer_pb.SubscribeMetadataResponse) (int64, error) {
		handedOn = append(handedOn, filer_pb.MetadataEventSourceFullPath(event))
		if _, free := f.EntryLockTable.TryAcquireLock("test", "/dir", util.SharedLock); free {
			t.Error("a write in the folder could come in between")
		}
		return now.UnixNano(), nil
	}, nil)
	if err != nil || !slices.Equal(handedOn, []string{"/dir/old"}) {
		t.Fatalf("handed on the removal of %q, want that of /dir/old (%v)", handedOn, err)
	}
}

// flakyCopyStore is a flakyListStore whose buckets are copies of their owners'.
type flakyCopyStore struct{ *flakyListStore }

func (flakyCopyStore) FollowsBucketLog(string) bool    { return true }
func (flakyCopyStore) BucketLogHas(string, int64) bool { return true }

// A change in a bucket that is a copy comes to the store by the log of the
// bucket, but to the clients only by the event: a failed read must not drop it.
func TestLateChangeOfABucketCopyIsHandedOnAfterAFailedRead(t *testing.T) {
	f := newReplayTestFiler(flakyCopyStore{&flakyListStore{stubFilerStore: newStubFilerStore()}})
	f.DirBucketsPath = "/buckets"
	event := deleteEvent("/buckets/b", "dir", time.Now().Add(-time.Minute).UnixNano())
	event.EventNotification.OldEntry.IsDirectory = true
	var handedOn []string
	err := replicateMetadataChange(f, "peer:1", event, func(event *filer_pb.SubscribeMetadataResponse) (int64, error) {
		handedOn = append(handedOn, filer_pb.MetadataEventSourceFullPath(event))
		return event.TsNs + 1, nil
	}, nil)
	if err != nil || !slices.Equal(handedOn, []string{"/buckets/b/dir"}) {
		t.Fatalf("handed on the removal of %q, want that of /buckets/b/dir (%v)", handedOn, err)
	}
}

// A store pages by the bytes of a name, also where they are no valid text.
func TestHoldsNewerPagesByTheStoredNames(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	f := newReplayTestFiler(newStubFilerStore())
	for i := range PaginationSize + 1 {
		if err := f.Store.InsertEntry(ctx, &Entry{FullPath: util.FullPath(fmt.Sprintf("/dir/\xfe%d", i)), CommitTsNs: 1}); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	if newer, err := f.holdsNewer(ctx, "/dir", 2); newer || err != nil {
		t.Fatalf("holds something newer: %v, %v", newer, err)
	}
}

// A client starts to follow while an event of before that is on its way. Whether
// the event is late is known once its position is asked for.
func TestLateChangeIsNoticedWhenItGetsItsPosition(t *testing.T) {
	now := time.Now()
	theirs, ours := now.Add(-time.Minute).UnixNano(), now.Add(-time.Second).UnixNano()
	ma := newOrderTestAggregator(t)
	event := deleteEvent("/dir", "ours", theirs)
	if _, late, err := ma.addCopiedEvent(event, nil); late || err != nil {
		t.Fatalf("before the client: late %v, %v", late, err)
	}
	ma.NoteFollowed(ours)
	if _, late, err := ma.addCopiedEvent(event, nil); !late || err != nil {
		t.Fatalf("after the client: late %v, %v", late, err)
	}
	if position, err := ma.addLateEvent(event); position <= ours || err != nil {
		t.Fatalf("its position is %d (%v), want one after %d", position, err, ours)
	}
}
