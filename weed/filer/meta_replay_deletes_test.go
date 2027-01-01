package filer

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func replayEvent(dir, oldName, newName string, isDir bool, tsNs int64) *filer_pb.SubscribeMetadataResponse {
	message := &filer_pb.EventNotification{}
	if oldName != "" {
		message.OldEntry = &filer_pb.Entry{Name: oldName, IsDirectory: isDir}
	}
	if newName != "" {
		message.NewEntry = &filer_pb.Entry{Name: newName, IsDirectory: isDir}
		message.NewParentPath = dir
	}
	return &filer_pb.SubscribeMetadataResponse{Directory: dir, EventNotification: message, TsNs: tsNs}
}

// The logs of two peers are read side by side, so what one peer wrote can come
// after the delete or the rename that another made of it.
func TestReplayOfChangeOlderThanPeersDelete(t *testing.T) {
	base := time.Now().Add(-time.Minute).UnixNano()
	for _, tt := range []struct {
		name         string
		events       []*filer_pb.SubscribeMetadataResponse
		gone, stored []util.FullPath
	}{
		{"create after delete", []*filer_pb.SubscribeMetadataResponse{
			replayEvent("/d", "k", "", false, base+2),
			replayEvent("/d", "", "k", false, base+1),
		}, []util.FullPath{"/d/k"}, nil},
		{"update after delete", []*filer_pb.SubscribeMetadataResponse{
			replayEvent("/d", "k", "", false, base+2),
			replayEvent("/d", "k", "k", false, base+1),
		}, []util.FullPath{"/d/k"}, nil},
		{"create after rename", []*filer_pb.SubscribeMetadataResponse{
			replayEvent("/d", "k", "m", false, base+2),
			replayEvent("/d", "", "k", false, base+1),
		}, []util.FullPath{"/d/k"}, []util.FullPath{"/d/m"}},
		{"create after delete of the directory", []*filer_pb.SubscribeMetadataResponse{
			replayEvent("/", "d", "", true, base+2),
			replayEvent("/", "", "d", true, base),
			replayEvent("/d/e", "", "k", false, base+1),
			replayEvent("/", "", "dd", false, base+1),
		}, []util.FullPath{"/d", "/d/e/k"}, []util.FullPath{"/dd"}},
		{"created again", []*filer_pb.SubscribeMetadataResponse{
			replayEvent("/d", "k", "", false, base+2),
			replayEvent("/d", "", "k", false, base+3),
		}, nil, []util.FullPath{"/d/k"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newReplayTestFiler(newStubFilerStore())
			for i, event := range tt.events {
				peer := pb.ServerAddress("filer-b:8888")
				if i == 0 {
					peer = "filer-a:8888"
				}
				if err := f.replay(peer, event, nil); err != nil {
					t.Fatalf("replay: %v", err)
				}
			}
			for _, p := range tt.gone {
				if _, err := f.Store.FindEntry(context.Background(), p); !errors.Is(err, filer_pb.ErrNotFound) {
					t.Errorf("%s is back: %v", p, err)
				}
			}
			for _, p := range tt.stored {
				if _, err := f.Store.FindEntry(context.Background(), p); err != nil {
					t.Errorf("%s is missing: %v", p, err)
				}
			}
		})
	}
}

// A delete that leaves its folder in place, as the folder was made again since,
// does not hold back a delete below it that comes later.
func TestReplayOfDeleteOlderThanTheFoldersDelete(t *testing.T) {
	base := time.Now().Add(-time.Minute).UnixNano()
	f := newReplayTestFiler(newStubFilerStore())
	for i, event := range []*filer_pb.SubscribeMetadataResponse{
		replayEvent("/d", "", "x", false, base+1),
		replayEvent("/", "", "d", true, base+4),
		replayEvent("/", "d", "", true, base+3),
		replayEvent("/d", "x", "", false, base+2),
		replayEvent("/d", "", "y", false, base+2),
	} {
		peer := pb.ServerAddress("filer-b:8888")
		if i == 2 {
			peer = "filer-a:8888"
		}
		taken, err := f.notReplaced(context.Background(), peer, event)
		if err != nil {
			t.Fatalf("notReplaced: %v", err)
		}
		if message := event.EventNotification; message.OldEntry.GetName() == "x" && taken == nil {
			t.Error("the delete of /d/x is not handed on")
		}
		if err := f.replay(peer, event, nil); err != nil {
			t.Fatalf("replay: %v", err)
		}
	}
	for _, p := range []util.FullPath{"/d/x", "/d/y"} {
		if _, err := f.Store.FindEntry(context.Background(), p); !errors.Is(err, filer_pb.ErrNotFound) {
			t.Errorf("%s is stored: %v", p, err)
		}
	}
	if _, err := f.Store.FindEntry(context.Background(), "/d"); err != nil {
		t.Errorf("the new folder is missing: %v", err)
	}
}

// The first copy of a peer's tree can hold what another peer has deleted since.
func TestTraversedEntryOlderThanPeersDelete(t *testing.T) {
	base := time.Now().Add(-time.Minute).UnixNano()
	f := newReplayTestFiler(newStubFilerStore())
	if err := f.replay("filer-a:8888", replayEvent("/", "d", "", true, base+2), nil); err != nil {
		t.Fatalf("replay: %v", err)
	}
	for _, tt := range []struct {
		path        util.FullPath
		stampTsNs   int64
		wantMissing bool
	}{
		{"/d", base + 1, true},
		{"/d/old", base + 1, true},
		{"/d/new", base + 3, false},
		{"/d/unstamped", 0, false},
	} {
		entry := &Entry{FullPath: tt.path, Attr: Attr{Mtime: time.Unix(0, base)}, CommitTsNs: tt.stampTsNs}
		if err := f.applyTraversedEntry(context.Background(), "filer-b:8888", entry, max(tt.stampTsNs, base)); err != nil {
			t.Fatalf("applyTraversedEntry %s: %v", tt.path, err)
		}
		if _, err := f.Store.FindEntry(context.Background(), tt.path); errors.Is(err, filer_pb.ErrNotFound) != tt.wantMissing {
			t.Errorf("%s: %v, want missing %v", tt.path, err, tt.wantMissing)
		}
	}
}

// A peer's delete does not hold back what the same peer logged after it, also
// when it is followed under the other form of its address by then.
func TestReplayOfOlderStampAfterDeleteOfTheSamePeer(t *testing.T) {
	base := time.Now().Add(-time.Minute).UnixNano()
	ctx := context.Background()
	f := newReplayTestFiler(newStubFilerStore())
	if err := f.replay("filer-a:8888", replayEvent("/", "d", "", true, base+2), nil); err != nil {
		t.Fatalf("replay: %v", err)
	}
	for _, tt := range []struct {
		peer   pb.ServerAddress
		name   string
		stored bool
	}{
		{"filer-a:8888", "k", true},
		{"filer-a:8888.18888", "l", true},
		{"filer-b:8888", "m", false},
	} {
		event := replayEvent("/d", "", tt.name, false, base+1)
		if taken, err := f.notReplaced(ctx, tt.peer, event); err != nil || (taken != nil) != tt.stored {
			t.Errorf("%s from %s is handed on: %v, %v", tt.name, tt.peer, taken != nil, err)
		}
		if err := f.replay(tt.peer, event, nil); err != nil {
			t.Fatalf("replay: %v", err)
		}
		if _, err := f.Store.FindEntry(ctx, util.FullPath("/d").Child(tt.name)); (err == nil) != tt.stored {
			t.Errorf("%s from %s: %v, want stored %v", tt.name, tt.peer, err, tt.stored)
		}
	}
}

// A rename over an entry logs the delete of that entry with a newer stamp than
// the move. Another peer's delete from in between holds the move back, whichever
// of the two deletes comes first.
func TestReplayOfMoveOlderThanAnotherPeersDelete(t *testing.T) {
	base := time.Now().Add(-time.Minute).UnixNano()
	const a, b, c = pb.ServerAddress("filer-a:8888"), pb.ServerAddress("filer-b:8888"), pb.ServerAddress("filer-c:8888")
	type deleted struct {
		peer pb.ServerAddress
		tsNs int64
	}
	for _, tt := range []struct {
		name    string
		deletes []deleted
		stored  bool
	}{
		{"other delete first", []deleted{{b, base + 2}, {a, base + 3}}, false},
		{"other delete last", []deleted{{a, base + 3}, {b, base + 2}}, false},
		{"other delete between two", []deleted{{a, base + 3}, {b, base + 2}, {a, base + 4}}, false},
		{"other deletes from two peers", []deleted{{b, base + 2}, {c, base}, {a, base + 3}}, false},
		{"other deletes older than the move", []deleted{{b, base}, {a, base + 3}, {c, base}}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newReplayTestFiler(newStubFilerStore())
			for _, d := range tt.deletes {
				if err := f.replay(d.peer, replayEvent("/", "f", "", false, d.tsNs), nil); err != nil {
					t.Fatalf("replay: %v", err)
				}
			}
			if err := f.replay(a, replayEvent("/", "new", "f", false, base+1), nil); err != nil {
				t.Fatalf("replay: %v", err)
			}
			if _, err := f.Store.FindEntry(context.Background(), "/f"); (err == nil) != tt.stored {
				t.Errorf("/f: %v, want stored %v", err, tt.stored)
			}
		})
	}
}

// A peer's change can be older than the delete of the file here and come after it.
func TestReplayOfChangeOlderThanOwnDelete(t *testing.T) {
	const peer = pb.ServerAddress("filer-b:8888")
	file := func(path util.FullPath) *Entry { return &Entry{FullPath: path} }
	remove := func(t *testing.T, f *Filer, path util.FullPath) {
		if err := f.DeleteEntryMetaAndData(context.Background(), path, false, false, false, false, nil, time.Time{}); err != nil {
			t.Fatalf("delete %s: %v", path, err)
		}
	}
	for _, tt := range []struct {
		name        string
		entry       *Entry
		sharesStore bool
		gone        bool
		change      func(t *testing.T, f *Filer)
		event       func(before, after int64) *filer_pb.SubscribeMetadataResponse
		path        util.FullPath
		stored      bool
	}{
		{name: "update from before the delete", entry: file("/d/k"),
			change: func(t *testing.T, f *Filer) { remove(t, f, "/d/k") },
			event: func(before, _ int64) *filer_pb.SubscribeMetadataResponse {
				return replayEvent("/d", "k", "k", false, before)
			}, path: "/d/k"},
		{name: "update from before the delete, of a peer that was gone", entry: file("/d/k"), gone: true,
			change: func(t *testing.T, f *Filer) { remove(t, f, "/d/k") },
			event: func(before, _ int64) *filer_pb.SubscribeMetadataResponse {
				return replayEvent("/d", "k", "k", false, before)
			}, path: "/d/k"},
		{name: "update from before the rename", entry: file("/d/k"),
			change: func(t *testing.T, f *Filer) {
				if err := f.Store.DeleteEntry(context.Background(), "/d/k"); err != nil {
					t.Fatal(err)
				}
				f.NotifyUpdateEvent(context.Background(), file("/d/k"), file("/d/m"), false, false, nil)
			},
			event: func(before, _ int64) *filer_pb.SubscribeMetadataResponse {
				return replayEvent("/d", "k", "k", false, before)
			}, path: "/d/k"},
		{name: "created after the delete", entry: file("/d/k"),
			change: func(t *testing.T, f *Filer) { remove(t, f, "/d/k") },
			event: func(_, after int64) *filer_pb.SubscribeMetadataResponse {
				return replayEvent("/d", "", "k", false, after)
			}, path: "/d/k", stored: true},
		{name: "file put in a folder that was empty here", entry: &Entry{FullPath: "/d/e", Attr: Attr{Mode: os.ModeDir | 0755}},
			change: func(t *testing.T, f *Filer) { remove(t, f, "/d/e") },
			event: func(before, _ int64) *filer_pb.SubscribeMetadataResponse {
				return replayEvent("/d/e", "", "k", false, before)
			}, path: "/d/e/k", stored: true},
		{name: "written anew before the old one expired here", entry: file("/d/k"),
			change: func(t *testing.T, f *Filer) {
				if err := f.Store.DeleteEntry(context.Background(), "/d/k"); err != nil {
					t.Fatal(err)
				}
				expired := &Entry{FullPath: "/d/k", Attr: Attr{Crtime: time.Now().Add(-time.Hour), TtlSec: 60}}
				f.NotifyUpdateEvent(context.Background(), expired, nil, false, false, nil)
			},
			event: func(before, _ int64) *filer_pb.SubscribeMetadataResponse {
				return replayEvent("/d", "k", "k", false, before)
			}, path: "/d/k", stored: true},
		{name: "nothing is recorded for a shared store", entry: file("/d/k"), sharesStore: true,
			change: func(t *testing.T, f *Filer) { remove(t, f, "/d/k") },
			event: func(before, _ int64) *filer_pb.SubscribeMetadataResponse {
				return replayEvent("/d", "k", "k", false, before)
			}, path: "/d/k", stored: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newTestFiler(t, newStubFilerStore(), nil)
			f.EntryLockTable = util.NewLockTable[util.FullPath]()
			f.MetaAggregator = newTestAggregator()
			f.MetaAggregator.filer = f
			f.MetaAggregator.TrackPeerForTesting(peer)
			if tt.sharesStore {
				f.MetaAggregator.notePeerReplayed(peer, f.MetaAggregator.peerChans[peer], math.MaxInt64)
			}
			if tt.gone {
				f.MetaAggregator.removePeerLocked(peer)
			}
			if err := f.Store.InsertEntry(context.Background(), tt.entry); err != nil {
				t.Fatal(err)
			}
			before := time.Now().UnixNano()
			tt.change(t, f)
			if err := f.replay(peer, tt.event(before, time.Now().Add(time.Second).UnixNano()), nil); err != nil {
				t.Fatalf("replay: %v", err)
			}
			_, err := f.Store.FindEntry(context.Background(), tt.path)
			if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
				t.Fatal(err)
			}
			if stored := err == nil; stored != tt.stored {
				t.Errorf("%s stored: %v, want %v", tt.path, stored, tt.stored)
			}
		})
	}
}

// A filer on the same store brings the delete, and one on another store an older
// change of the file.
func TestReplayOfChangeOlderThanDeleteInTheSameStore(t *testing.T) {
	const other = pb.ServerAddress("filer-c:8888")
	deletedAt := time.Now().Add(-10 * time.Second).UnixNano()
	for name, event := range map[string]*filer_pb.SubscribeMetadataResponse{
		"deleted": deleteEvent("/d", "k", deletedAt),
		"renamed": replayEvent("/d", "k", "m", false, deletedAt),
	} {
		t.Run(name, func(t *testing.T) {
			sibling := serveTestPeer(t, &backlogPeer{backlog: []*filer_pb.SubscribeMetadataResponse{event}, through: time.Now().UnixNano()})
			ma := newOrderTestAggregator(t)
			f := newReplayTestFiler(newStubFilerStore())
			ma.filer, f.MetaAggregator = f, ma
			ma.TrackPeerForTesting(sibling)
			ma.TrackPeerForTesting(other)
			if _, err := ma.doSubscribeToOneFiler(f, "self:8888", sibling, deletedAt-int64(time.Minute), ma.peerChans[sibling]); err != nil {
				t.Fatalf("subscribe: %v", err)
			}
			if err := f.replay(other, replayEvent("/d", "k", "k", false, deletedAt-1), nil); err != nil {
				t.Fatalf("replay: %v", err)
			}
			if _, err := f.Store.FindEntry(context.Background(), "/d/k"); !errors.Is(err, filer_pb.ErrNotFound) {
				t.Errorf("find the file from before the delete: %v, want %v", err, filer_pb.ErrNotFound)
			}
			if err := f.replay(other, replayEvent("/d", "", "k", false, deletedAt+1), nil); err != nil {
				t.Fatalf("replay: %v", err)
			}
			if _, err := f.Store.FindEntry(context.Background(), "/d/k"); err != nil {
				t.Errorf("find the file made after the delete: %v", err)
			}
		})
	}
}

func TestReplayedDeletesAreBounded(t *testing.T) {
	var d replayedDeletes
	base := time.Now().UnixNano()
	d.add("filer-a:8888", "/old", false, base, 0)
	d.add("filer-a:8888", "/dir", true, base, 0)
	d.prunedAt = time.Time{}
	d.add("filer-a:8888", "/new", false, base+1, base)
	if d.after("filer-b:8888", "/old", base-1) || d.after("filer-b:8888", "/dir/x", base-1) || !d.after("filer-b:8888", "/new", base) {
		t.Fatalf("kept %v and %v, want only /new", d.files, d.dirs)
	}
	for i := range int64(replayedDeletesLimit) {
		d.add("filer-a:8888", util.FullPath(fmt.Sprintf("/f%d", i)), false, base+2+i, 0)
	}
	if n := len(d.files) + len(d.dirs); n > replayedDeletesLimit {
		t.Fatalf("%d deletes recorded, want at most %d", n, replayedDeletesLimit)
	}
	if last := base + 1 + replayedDeletesLimit; d.after("filer-b:8888", "/new", base) || !d.after("filer-b:8888", util.FullPath(fmt.Sprintf("/f%d", replayedDeletesLimit-1)), last-1) {
		t.Fatal("at the limit, the oldest deletes make room for the newest")
	}
}

// Deletes are kept until each peer has claimed to have sent what is older, and
// sends none of it again.
func TestReplayedThroughFollowsThePeersClaims(t *testing.T) {
	savedTsNs := time.Now().Add(-time.Hour).UnixNano()
	for _, tt := range []struct {
		name     string
		broken   bool
		silent   bool
		kvPutErr error
		want     bool
	}{
		{name: "idle peer", want: true},
		{name: "peer that claims nothing", silent: true},
		{name: "change that could not be applied", broken: true},
		{name: "position that could not be saved", kvPutErr: errors.New("the store is down")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store := newStubFilerStore()
			hold := make(chan struct{})
			f, _, subscribe := (&resumingPeer{responses: []*filer_pb.SubscribeMetadataResponse{
				createEvent("/dir", "a", savedTsNs+1),
				createEvent("/dir", "b", savedTsNs+2),
			}, hold: hold, silent: tt.silent}).follow(t, store, savedTsNs)
			if tt.broken {
				store.findErrByPath = map[string]error{"/dir/a": errors.New("broken entry")}
			}
			store.setKvPutErr(tt.kvPutErr)
			ended := make(chan error, 1)
			go func() { ended <- subscribe(make(chan struct{})) }()
			defer func() {
				close(hold)
				<-ended
			}()

			for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
				_, err := store.FindEntry(context.Background(), "/dir/b")
				if err == nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("the changes were not applied: %v", err)
				}
			}
			wait := 10 * time.Second
			if !tt.want {
				wait = 500 * time.Millisecond
			}
			for deadline := time.Now().Add(wait); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
				if through := f.MetaAggregator.ReplayedThroughTsNs(); through > savedTsNs+2 {
					if !tt.want {
						t.Fatalf("no change up to %d is expected any more", through)
					}
					return
				}
			}
			if tt.want {
				t.Fatal("the peer's claim was not taken")
			}
		})
	}
}

func TestRemovedPeerHoldsReplayedThrough(t *testing.T) {
	ma := newTestAggregator()
	a, b := pb.ServerAddress("filer-a:8888"), pb.ServerAddress("filer-b:8888")
	for _, peer := range []pb.ServerAddress{a, b} {
		ma.TrackPeerForTesting(peer)
	}
	ma.notePeerReplayed(a, ma.peerChans[a], 200)
	if got := ma.ReplayedThroughTsNs(); got != 0 {
		t.Fatalf("replayed through %d before b was heard, want 0", got)
	}
	ma.notePeerReplayed(b, ma.peerChans[b], 100)
	ma.markPeerWatermarkRemoved(b)
	ma.peerRemovedAtNs[b] = time.Now().Add(-2 * peerWatermarkRemovalGrace).UnixNano()
	if got := ma.ReplayedThroughTsNs(); got != 100 {
		t.Fatalf("replayed through %d while b can still come back, want 100", got)
	}
	ma.peerRemovedAtNs[b] = time.Now().Add(-2 * peerResumeRetention).UnixNano()
	if got := ma.ReplayedThroughTsNs(); got != 200 {
		t.Fatalf("replayed through %d once b is forgotten, want 200", got)
	}
}

// A peer added again may be back on another store. What its stopped subscription
// claimed, or still claims, says nothing about what the next one brings.
func TestReaddedPeerClaimsNothingOfItsStoppedSubscription(t *testing.T) {
	ma := newTestAggregator()
	hold := make(chan struct{})
	ma.peerSubscribeLoop = func(_ *Filer, _, _ pb.ServerAddress, _ time.Time, _ chan struct{}) { <-hold }
	defer func() {
		close(hold)
		ma.peerWg.Wait()
	}()
	peer := pb.ServerAddress("filer-a:8888")
	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(peer), IsAdd: true}, time.Now())
	stopped := ma.peerChans[peer]
	ma.notePeerReplayed(peer, stopped, math.MaxInt64)
	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(peer)}, time.Now())
	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(peer), IsAdd: true}, time.Now())
	if got := ma.ReplayedThroughTsNs(); got != 0 {
		t.Fatalf("replayed through %d by the claim from before, want 0", got)
	}
	ma.notePeerReplayed(peer, stopped, math.MaxInt64)
	if got := ma.ReplayedThroughTsNs(); got != 0 {
		t.Fatalf("replayed through %d by the stopped subscription, want 0", got)
	}
	ma.notePeerReplayed(peer, ma.peerChans[peer], 100)
	if got := ma.ReplayedThroughTsNs(); got != 100 {
		t.Fatalf("replayed through %d, want 100", got)
	}
}
