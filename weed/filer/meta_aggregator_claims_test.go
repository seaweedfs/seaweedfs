package filer

import (
	"context"
	"os"
	"slices"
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
			for _, at := range c.at {
				if err := ma.DeliverPeerEventForTesting(c.peer, deleteEvent("/dir", "file", at)); err != nil {
					t.Fatalf("deliver: %v", err)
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
		"changed after ours":       {overwriteEvent("/dir", "ours", ours+1, "theirs"), ours + 2, 0, []string{"/dir/ours > /dir/ours"}},
		"its position is in order": {overwriteEvent("/dir", "ours", theirs, "theirs"), theirs - 1, theirs - 1, []string{"/dir/ours > /dir/ours"}},
	} {
		t.Run(name, func(t *testing.T) {
			f, _, subscribe := (&resumingPeer{responses: []*filer_pb.SubscribeMetadataResponse{c.event}}).follow(t, newStubFilerStore(), saved)
			for _, path := range []util.FullPath{"/dir/ours", "/other/ours"} {
				if err := f.Store.InsertEntry(context.Background(), &Entry{FullPath: path, Content: []byte("ours"), CommitTsNs: ours}); err != nil {
					t.Fatalf("insert: %v", err)
				}
			}
			for _, path := range []util.FullPath{"/dir", "/older", "/older/sub", "/older/sub/file"} {
				mode := os.ModeDir | 0755
				if path == "/older/sub/file" {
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
		})
	}
}

// A client starts to follow while an event of before that is on its way. Whether
// the event lost against a newer change is asked for once its position is known.
func TestLateChangeIsCheckedWhenItGetsItsPosition(t *testing.T) {
	now := time.Now()
	theirs, ours := now.Add(-time.Minute).UnixNano(), now.Add(-time.Second).UnixNano()
	ma := newOrderTestAggregator(t)
	ma.filer = newReplayTestFiler(newStubFilerStore())
	event := deleteEvent("/dir", "ours", theirs)
	if _, late, err := ma.placeCopiedEvent(event, nil, false); late || err != nil {
		t.Fatalf("before the client: late %v, %v", late, err)
	}
	ma.NoteFollowed(ours)
	if _, late, err := ma.placeCopiedEvent(event, nil, false); !late || err != nil {
		t.Fatalf("after the client: late %v, %v", late, err)
	}
	if position, late, err := ma.placeCopiedEvent(event, nil, true); position <= ours || late || err != nil {
		t.Fatalf("its position is %d (late %v, %v), want one after %d", position, late, err, ours)
	}
}
