package weed_server

import (
	"context"
	"fmt"
	"math"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// newFile is a file with the one name x and no link id.
func (h *linkingFilers) newFile(inode uint64) *linkedRound {
	h.t.Helper()
	h.rounds++
	r := &linkedRound{h: h, dir: fmt.Sprintf("/links/%d", h.rounds), fileId: needle.NewFileId(3, uint64(h.rounds), 1).String()}
	attributes := raceFileAttributes()
	attributes.Inode = inode
	if err := r.create(h.addrA, &filer_pb.Entry{Name: "x", Attributes: attributes, Chunks: raceChunk(r.fileId)}, false); err != nil {
		h.t.Fatal(err)
	}
	return r
}

func (r *linkedRound) linkEntry(addr pb.ServerAddress, inode uint64, from, to string) (resp *filer_pb.LinkEntryResponse, err error) {
	err = r.call(addr, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		resp, err = client.LinkEntry(ctx, &filer_pb.LinkEntryRequest{OldDirectory: r.dir, OldName: from, Inode: inode, NewDirectory: r.dir, NewName: to})
		return err
	})
	return resp, err
}

func TestLinkEntry(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	r := h.newFile(77)
	for i, name := range []string{r.nameOwnedBy("a", h.addrA), r.nameOwnedBy("b", h.addrB)} {
		resp, err := r.linkEntry(h.addrA, 77, "x", name)
		if err != nil || resp.Created.ErrorCode != filer_pb.FilerError_OK {
			t.Fatalf("link %s: %v %v", name, resp, err)
		}
		source, created := resp.Source.GetMetadataEvent().GetEventNotification().GetNewEntry(), resp.Created.GetMetadataEvent().GetEventNotification().GetNewEntry()
		if source.GetName() != "x" || created.GetName() != name || created.GetHardLinkCounter() != int32(i+2) {
			t.Errorf("the answer has %v and %v", source, created)
		}
		for _, each := range []string{"x", name} {
			entry, err := r.lookup(h.addrB, each)
			if err != nil || entry.HardLinkCounter != int32(i+2) || entry.Attributes.Inode != 77 || !sameLinkId(entry, created) {
				t.Errorf("%s after %d links: %v %v", each, i+1, entry, err)
			}
			if entry.Attributes.Mtime != raceFileAttributes().Mtime || entry.Attributes.Ctime <= entry.Attributes.Mtime {
				t.Errorf("%s: mtime %d, ctime %d", each, entry.Attributes.Mtime, entry.Attributes.Ctime)
			}
		}
		r.linkId = created.HardLinkId
	}
	if r.unlinkAllBut("x", r.nameOwnedBy("a", h.addrA), r.nameOwnedBy("b", h.addrB)) {
		t.Error("the data went before the last name")
	}
}

func sameLinkId(a, b *filer_pb.Entry) bool {
	return len(a.GetHardLinkId()) > 0 && string(a.GetHardLinkId()) == string(b.GetHardLinkId())
}

func TestLinkEntryRefusals(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	r := h.newFile(77)
	if err := r.create(h.addrA, &filer_pb.Entry{Name: "taken", Attributes: raceFileAttributes()}, false); err != nil {
		t.Fatal(err)
	}
	directory := raceFileAttributes()
	directory.FileMode = uint32(os.ModeDir | 0o755)
	if err := r.create(h.addrA, &filer_pb.Entry{Name: "dir", IsDirectory: true, Attributes: directory}, false); err != nil {
		t.Fatal(err)
	}
	for _, refused := range []struct {
		from  string
		inode uint64
		want  codes.Code
	}{{"x", 78, codes.FailedPrecondition}, {"dir", 0, codes.FailedPrecondition}, {"none", 0, codes.NotFound}} {
		if _, err := r.linkEntry(h.addrA, refused.inode, refused.from, "new"); status.Code(err) != refused.want {
			t.Errorf("link %s as %d: %v, want %v", refused.from, refused.inode, err, refused.want)
		}
	}
	if resp, err := r.linkEntry(h.addrA, 77, "x", "taken"); err != nil || resp.Created.ErrorCode != filer_pb.FilerError_ENTRY_ALREADY_EXISTS {
		t.Errorf("link over a name: %v %v", resp, err)
	}
	if x, err := r.lookup(h.addrA, "x"); err != nil || len(x.HardLinkId) != 0 {
		t.Errorf("the refused links left %v %v", x, err)
	}
	if _, err := r.lookup(h.addrA, "new"); err == nil {
		t.Error("a refused link made its name")
	}
}

// Mounts show a hash for a file stored without a number, and keep showing it.
func TestLinkEntryOfAFileWithoutANumber(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	r := h.newFile(1)
	path := util.NewFullPath(r.dir, "x")
	stored, err := h.shared.FindEntry(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	stored.Inode = 0
	if err := h.shared.UpdateEntry(context.Background(), stored); err != nil {
		t.Fatal(err)
	}
	shown := path.AsInode(stored.Crtime.Unix())
	if _, err := r.linkEntry(h.addrA, shown+1, "x", "y"); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("link of another number: %v", err)
	}
	if _, err := r.linkEntry(h.addrA, shown, "x", "y"); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"x", "y"} {
		if entry, err := r.lookup(h.addrA, name); err != nil || entry.Attributes.Inode != shown {
			t.Errorf("%s has %d, want %d: %v", name, entry.GetAttributes().GetInode(), shown, err)
		}
	}
}

// Links of a file that has one name, all at once and through both filers: one
// link id, and every name counted.
func TestLinkEntriesAtOnce(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	for range 20 {
		r := h.newFile(77)
		var wg sync.WaitGroup
		names := []string{"x"}
		for i := range 8 {
			name := fmt.Sprintf("n%d", i)
			names = append(names, name)
			wg.Add(1)
			go func() {
				defer wg.Done()
				resp, err := r.linkEntry([]pb.ServerAddress{h.addrA, h.addrB}[i%2], 77, "x", name)
				if err != nil || resp.Created.ErrorCode != filer_pb.FilerError_OK {
					t.Errorf("link %s: %v %v", name, resp, err)
				}
			}()
		}
		wg.Wait()
		for _, name := range names {
			if entry, err := r.lookup(h.addrA, name); err != nil || entry.HardLinkCounter != int32(len(names)) {
				t.Fatalf("%s: %v %v, want %d names", name, entry, err, len(names))
			}
		}
	}
}

// Many clients link one file at the same time, as when each installs the same package from
// a shared cache. Each link changes the file, so they go one after the other, and none has
// another one start over.
func TestManyLinksOfOneFileAtOnce(t *testing.T) {
	store := newMapStore(t).(*renameTestStore)
	h := newLinkingFilers(t, store)
	r := h.newFile(77)
	lookups := func() int { return store.findEntryCallCount(r.dir + "/x") }
	link := func(i int) {
		name := fmt.Sprintf("n%d", i)
		if resp, err := r.linkEntry([]pb.ServerAddress{h.addrA, h.addrB}[i%2], 77, "x", name); err != nil || resp.Created.ErrorCode != filer_pb.FilerError_OK {
			t.Errorf("link %s: %v %v", name, resp, err)
		}
	}
	link(0) // gives the file its link id
	before := lookups()
	link(1)
	each := lookups() - before

	const n = 64
	before = lookups()
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() { link(2 + i) })
	}
	wg.Wait()
	if total := lookups() - before; total != n*each {
		t.Errorf("%d links at once looked the file up %d times, want %d times each", n, total, each)
	}
	if entry, err := r.lookup(h.addrA, "x"); err != nil || entry.HardLinkCounter != n+3 {
		t.Errorf("x: %v %v, want %d names", entry, err, n+3)
	}
}

// The file's only name goes while it gets another one. Either the new name is
// there and has the data, or the link fails.
func TestLinkEntryWhileTheOnlyNameGoes(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	made := 0
	for i := range 300 {
		r := h.newFile(77)
		linked := make(chan error, 1)
		go func() {
			_, err := r.linkEntry(h.addrB, 77, "x", "y")
			linked <- err
		}()
		for range i % 7 * 200 { // moves the unlink through the link
			_ = fmt.Sprint(i)
		}
		if err := r.unlink(h.addrA, "x"); err != nil {
			t.Fatal(err)
		}
		linkErr := <-linked
		entry, err := r.lookup(h.addrA, "y")
		if (linkErr == nil) != (err == nil) {
			t.Fatalf("link: %v, but the new name: %v", linkErr, err)
		}
		if err != nil {
			if code := status.Code(linkErr); code != codes.NotFound {
				t.Fatalf("link of a file that is gone: %v", linkErr)
			}
			continue
		}
		made++
		if entry.HardLinkCounter != 1 {
			t.Fatalf("one name is left and counted %d times", entry.HardLinkCounter)
		}
		if r.unlinkAllBut("y") {
			t.Fatalf("round %d: y is there and its data was deleted", i)
		}
	}
	t.Logf("%d of 300 links came first", made)
}

// Two of the file's three names go after LinkEntry has read the count, and before
// the filer that stores the new name does so.
func TestLinkEntryWhileOtherNamesGo(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	for _, owner := range []struct {
		name string
		fs   *FilerServer
		addr pb.ServerAddress
	}{{"on the filer that read the count", h.fsA, h.addrA}, {"on another filer", h.fsB, h.addrB}} {
		t.Run(owner.name, func(t *testing.T) {
			h.rounds++
			r := &linkedRound{h: h, dir: fmt.Sprintf("/links/%d", h.rounds), fileId: needle.NewFileId(3, uint64(h.rounds), 1).String()}
			x, added := r.nameOwnedBy("x", h.addrA), r.nameOwnedBy("new", owner.addr)
			attributes := raceFileAttributes()
			attributes.Inode = 77
			if err := r.create(h.addrA, &filer_pb.Entry{Name: x, Attributes: attributes, Chunks: raceChunk(r.fileId)}, false); err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"a", "b"} {
				if resp, err := r.linkEntry(h.addrA, 77, x, name); err != nil || resp.Created.ErrorCode != filer_pb.FilerError_OK {
					t.Fatalf("link %s: %v %v", name, resp, err)
				}
			}
			before, err := r.lookup(h.addrA, x)
			if err != nil || before.HardLinkCounter != 3 {
				t.Fatalf("%s as set up: %v %v", x, before, err)
			}
			r.linkId = before.HardLinkId

			unlock, _, err := owner.fs.lockEntryWrite("test", util.NewFullPath(r.dir, added))
			if err != nil {
				t.Fatal(err)
			}
			release := sync.OnceFunc(unlock)
			defer release()
			linked := make(chan error, 1)
			go func() {
				resp, err := r.linkEntry(h.addrA, 77, x, added)
				if err == nil && resp.Created.ErrorCode != filer_pb.FilerError_OK {
					err = fmt.Errorf("%v", resp.Created)
				}
				linked <- err
			}()
			for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
				now, err := r.lookup(h.addrA, x)
				if err != nil || time.Now().After(deadline) {
					t.Fatalf("the link did not update %s: %v %v", x, now, err)
				}
				if now.CommitTsNs != before.CommitTsNs {
					break
				}
			}
			for _, name := range []string{"a", "b"} {
				if err := r.unlink(h.addrA, name); err != nil {
					t.Fatal(err)
				}
			}
			release()
			if err := <-linked; err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{x, added} {
				if entry, err := r.lookup(h.addrA, name); err != nil || entry.HardLinkCounter != 2 {
					t.Errorf("%s: %v %v, want 2 names", name, entry, err)
				}
			}
			if r.unlinkAllBut(x, added) {
				t.Error("the data went before the last name")
			}
			if err := r.unlink(h.addrA, x); err != nil {
				t.Fatal(err)
			}
			if _, err := h.shared.KvGet(context.Background(), r.linkId); err != filer.ErrKvNotFound {
				t.Errorf("the file's record outlived its last name: %v", err)
			}
		})
	}
}

func TestCreateOfALinkWhoseFileIsGone(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	r := h.newRound()
	x, err := r.lookup(h.addrA, "x")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"x", "y"} {
		if err := r.unlink(h.addrA, name); err != nil {
			t.Fatal(err)
		}
	}
	x.Name = "z"
	err = r.call(h.addrA, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		resp, err := client.CreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: r.dir, Entry: x, OExcl: true, LinkMustExist: true})
		if err == nil && resp.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED {
			t.Errorf("answer: %v", resp)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.lookup(h.addrA, "z"); err == nil {
		t.Error("the refused name was stored")
	}
}

// replayedStore hands each name stored here on to replay, as the other filer
// gets it from this one's log.
type replayedStore struct {
	filer.FilerStore
	replay func(ctx context.Context, entry *filer.Entry)
}

func (s *replayedStore) InsertEntry(ctx context.Context, entry *filer.Entry) error {
	err := s.FilerStore.InsertEntry(ctx, entry)
	if err == nil && s.replay != nil {
		s.replay(ctx, entry)
	}
	return err
}

// The filer that stores the new name has a store of its own, and has not heard
// of the names made just before. The last event of the file counts them all.
func TestLinkEntryOnAFilerThatLagsBehind(t *testing.T) {
	swapNotificationQueue(t, &captureQueue{})
	var stores []*replayedStore
	c := newTwoFilers(t, func(fs *FilerServer) {
		store := &replayedStore{FilerStore: newMapStore(t)}
		stores = append(stores, store)
		fs.filer.Store = filer.NewFilerStoreWrapper(store)
		filer.CountLinksForTesting(fs.filer)
		fs.filer.Signature = int32(len(stores))
	})
	ring := []pb.ServerAddress{c.addrA, c.addrB}
	setRing(c.fsA, 0, ring)
	setRing(c.fsB, 0, ring)
	r := &linkedRound{h: &linkingFilers{twoFilers: c, t: t}, dir: "/links", fileId: needle.NewFileId(3, 1, 1).String()}

	ctx := context.Background()
	x := r.nameOwnedBy("x", c.addrA)
	attributes := raceFileAttributes()
	attributes.Inode = 77
	if err := r.create(c.addrA, &filer_pb.Entry{Name: x, Attributes: attributes, Chunks: raceChunk(r.fileId)}, false); err != nil {
		t.Fatal(err)
	}
	link := func(name string) *filer_pb.LinkEntryResponse {
		t.Helper()
		resp, err := r.linkEntry(c.addrA, 77, x, name)
		if err != nil || resp.Created.ErrorCode != filer_pb.FilerError_OK {
			t.Fatalf("link %s: %v %v", name, resp, err)
		}
		return resp
	}
	link(r.nameOwnedBy("a", c.addrA))
	known, err := r.lookup(c.addrA, x)
	if err != nil {
		t.Fatal(err)
	}
	known.HardLinkCounter = 1
	if err := c.fsB.filer.Store.InsertEntry(ctx, filer.FromPbEntry(r.dir, known)); err != nil {
		t.Fatal(err)
	}
	link(r.nameOwnedBy("aa", c.addrA))
	stores[1].replay = func(ctx context.Context, entry *filer.Entry) {
		if len(entry.HardLinkId) == 0 {
			return
		}
		replayed := *entry
		if err := c.fsA.filer.Store.InsertEntry(context.Background(), &replayed); err != nil {
			t.Error(err)
		}
	}

	resp := link(r.nameOwnedBy("b", c.addrB))
	created, source := resp.Created.GetMetadataEvent(), resp.Source.GetMetadataEvent()
	if count := created.GetEventNotification().GetNewEntry().GetHardLinkCounter(); count != 3 {
		t.Fatalf("the filer that lags behind counts %d names, want the 3 it was told of", count)
	}
	if count := source.GetEventNotification().GetNewEntry().GetHardLinkCounter(); count != 4 || source.TsNs <= created.TsNs {
		t.Errorf("the file's last event counts %d names at %d, after the new name's at %d; want 4", count, source.GetTsNs(), created.TsNs)
	}
}

// The filer that passes a link on hears of the file and then of its new name.
// It answers once it has both: until then a delete of the old name would be that
// of the last one, and take the chunks.
func TestForwardedLinkIsAnsweredWithItsNewName(t *testing.T) {
	swapNotificationQueue(t, &captureQueue{})
	var stores []*replayedStore
	c := newTwoFilers(t, func(fs *FilerServer) {
		store := &replayedStore{FilerStore: newMapStore(t)}
		stores = append(stores, store)
		fs.filer.Store = filer.NewFilerStoreWrapper(store)
		filer.CountLinksForTesting(fs.filer)
		fs.filer.Signature = int32(len(stores))
	})
	ring := []pb.ServerAddress{c.addrA, c.addrB}
	setRing(c.fsA, 0, ring)
	setRing(c.fsB, 0, ring)
	ma := filer.NewMetaAggregator(c.fsA.filer, c.addrA, c.dial)
	c.fsA.filer.MetaAggregator = ma
	t.Cleanup(ma.Shutdown)
	ma.TrackPeerForTesting(c.addrB)
	r := &linkedRound{h: &linkingFilers{twoFilers: c, t: t}, dir: "/links", fileId: needle.NewFileId(3, 1, 1).String()}

	x, b := r.nameOwnedBy("x", c.addrB), r.nameOwnedBy("b", c.addrB)
	attributes := raceFileAttributes()
	attributes.Inode = 77
	for _, addr := range ring {
		if err := r.create(addr, &filer_pb.Entry{Name: x, Attributes: attributes, Chunks: raceChunk(r.fileId)}, false); err != nil {
			t.Fatal(err)
		}
	}
	stores[1].replay = func(_ context.Context, entry *filer.Entry) {
		if entry.Name() != b {
			return
		}
		replayed := *entry
		ma.ReportPeerWatermarksForTesting(c.addrB, entry.CommitTsNs-1, 0)
		time.AfterFunc(200*time.Millisecond, func() {
			if err := c.fsA.filer.Store.InsertEntry(context.Background(), &replayed); err != nil {
				t.Error(err)
			}
			ma.ReportPeerWatermarksForTesting(c.addrB, entry.CommitTsNs, 0)
		})
	}

	if resp, err := r.linkEntry(c.addrA, 77, x, b); err != nil || resp.Created.ErrorCode != filer_pb.FilerError_OK {
		t.Fatalf("link: %v %v", resp, err)
	}
	if _, err := r.lookup(c.addrA, b); err != nil {
		t.Errorf("the link is answered by a filer that does not have the new name: %v", err)
	}
	time.Sleep(300 * time.Millisecond) // the replay above
}

// Where a third filer stored the new name, its event is the one to wait for, and
// not that every filer reports what it has logged until now.
func TestForwardedLinkWaitsForTheFilerOfItsNewName(t *testing.T) {
	c := newTwoFilers(t, func(fs *FilerServer) {
		fs.filer.Store = filer.NewFilerStoreWrapper(newMapStore(t))
		fs.filer.Signature = 1
	})
	third := pb.ServerAddress("127.0.0.1:1")
	setRing(c.fsA, 0, []pb.ServerAddress{c.addrA, c.addrB, third})
	ma := filer.NewMetaAggregator(c.fsA.filer, c.addrA, c.dial)
	c.fsA.filer.MetaAggregator = ma
	t.Cleanup(ma.Shutdown)
	ma.TrackPeerForTesting(c.addrB)
	ma.TrackPeerForTesting(third)
	r := &linkedRound{h: &linkingFilers{twoFilers: c, t: t}, dir: "/links"}
	newPath := util.NewFullPath(r.dir, r.nameOwnedBy("b", third))

	linkId, now := filer.NewHardLinkId(), time.Now().UnixNano()
	ma.ReportPeerWatermarksForTesting(c.addrB, now, 0)
	ma.ReportPeerWatermarksForTesting(third, now, 0)
	time.AfterFunc(100*time.Millisecond, func() {
		if err := c.fsA.filer.Store.InsertEntry(context.Background(), &filer.Entry{FullPath: newPath, HardLinkId: linkId, HardLinkCounter: 2}); err != nil {
			t.Error(err)
		}
		ma.ReportPeerWatermarksForTesting(third, now+1, 0)
	})

	start := time.Now()
	c.fsA.awaitLinkEvents(context.Background(), c.addrB, newPath,
		&filer_pb.UpdateEntryResponse{LogTsNs: now, LogSignature: 2},
		&filer_pb.CreateEntryResponse{LogSignature: 3, MetadataEvent: &filer_pb.SubscribeMetadataResponse{
			TsNs:              now + 1,
			EventNotification: &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{HardLinkId: linkId}},
		}})
	if took := time.Since(start); took > ownerEventsCatchUpCap/2 {
		t.Errorf("waited %v", took)
	}
	if _, err := c.fsA.filer.Store.FindEntry(context.Background(), newPath); err != nil {
		t.Errorf("answered without the new name: %v", err)
	}
}

// readStore reports each path that is looked up in it, once it has the answer.
type readStore struct {
	filer.FilerStore
	wasRead func(path util.FullPath)
}

func (s *readStore) FindEntry(ctx context.Context, path util.FullPath) (*filer.Entry, error) {
	entry, err := s.FilerStore.FindEntry(ctx, path)
	if s.wasRead != nil {
		s.wasRead(path)
	}
	return entry, err
}

// The owner of a link keeps its own store, and has an older copy of the file, or
// none, when the link is passed on right after a write. The clock that the write is
// stamped by is ahead of the hosts' clocks.
func TestForwardedLinkWaitsForTheLatestContent(t *testing.T) {
	ctx := context.Background()
	var stores []*readStore
	c := newTwoFilers(t, func(fs *FilerServer) {
		store := &readStore{FilerStore: newMapStore(t)}
		stores = append(stores, store)
		fs.filer.Store = filer.NewFilerStoreWrapper(store)
		filer.CountLinksForTesting(fs.filer)
	})
	ring := []pb.ServerAddress{c.addrA, c.addrB}
	setRing(c.fsA, 0, ring)
	setRing(c.fsB, 0, ring)
	ma := filer.NewMetaAggregator(c.fsB.filer, c.addrB, c.dial)
	c.fsB.filer.MetaAggregator = ma
	t.Cleanup(ma.Shutdown)
	ma.TrackPeerForTesting(c.addrA)
	r := &linkedRound{h: &linkingFilers{twoFilers: c, t: t}, dir: "/links"}
	committed := time.Now().Add(time.Minute).UnixNano()
	// A change stamped after this write was logged before it.
	ma.ReportPeerWatermarksForTesting(c.addrA, committed+1, 0)
	ma.ReportPeerReplayedForTesting(c.addrA, committed-1)

	for _, known := range []string{"", "old"} {
		t.Run("owner has "+known, func(t *testing.T) {
			path := util.NewFullPath(r.dir, r.nameOwnedBy("x"+known, c.addrB))
			insert := func(fs *FilerServer, content string, commitTsNs int64) error {
				return fs.filer.Store.InsertEntry(ctx, &filer.Entry{FullPath: path, Attr: filer.Attr{Mode: 0o644, Inode: 77, Crtime: time.Now(), Mtime: time.Now()}, Content: []byte(content), CommitTsNs: commitTsNs})
			}
			if known != "" {
				if err := insert(c.fsB, known, committed-1); err != nil {
					t.Fatal(err)
				}
			}
			if err := insert(c.fsA, "new", committed); err != nil {
				t.Fatal(err)
			}
			replayed := make(chan error, 1)
			var once sync.Once
			stores[1].wasRead = func(read util.FullPath) {
				if read == path {
					once.Do(func() {
						time.AfterFunc(100*time.Millisecond, func() { replayed <- insert(c.fsB, "new", committed) })
					})
				}
			}

			resp, err := r.linkEntry(c.addrA, 77, path.Name(), r.nameOwnedBy("y"+known, c.addrB))
			select {
			case replayErr := <-replayed:
				if replayErr != nil {
					t.Fatal(replayErr)
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("the owner did not look for the file: %v %v", resp, err)
			}
			if err != nil || resp.Created.ErrorCode != filer_pb.FilerError_OK {
				t.Fatalf("link: %v %v", resp, err)
			}
			if content := resp.Source.GetMetadataEvent().GetEventNotification().GetNewEntry().GetContent(); string(content) != "new" {
				t.Errorf("the link is of %q", content)
			}
		})
	}
}

// Without the change that the sender has, the owner goes by what it has only once
// everything that the other filers changed up to then is replayed.
func TestLinkOfAChangeThatDoesNotArrive(t *testing.T) {
	c := newTwoFilers(t, func(fs *FilerServer) { fs.filer.Store = filer.NewFilerStoreWrapper(newMapStore(t)) })
	ring := []pb.ServerAddress{c.addrA, c.addrB}
	setRing(c.fsA, 0, ring)
	setRing(c.fsB, 0, ring)
	ma := filer.NewMetaAggregator(c.fsB.filer, c.addrB, c.dial)
	c.fsB.filer.MetaAggregator = ma
	t.Cleanup(ma.Shutdown)
	r := &linkedRound{h: &linkingFilers{twoFilers: c, t: t}, dir: "/links"}
	path := util.NewFullPath(r.dir, r.nameOwnedBy("z", c.addrB))
	committed := time.Now().UnixNano()
	wait := func() codes.Code {
		fromA := peer.NewContext(context.Background(), &peer.Peer{Addr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)}})
		ctx, cancel := context.WithTimeout(fromA, 50*time.Millisecond)
		defer cancel()
		return status.Code(c.fsB.awaitLinkSource(ctx, path, committed))
	}
	if code := wait(); code != codes.Unavailable {
		t.Errorf("no other filer is known: %v, want Unavailable", code)
	}
	sharing := pb.ServerAddress("127.0.0.1:1.1")
	ma.TrackPeerForTesting(sharing)
	ma.ReportPeerReplayedForTesting(sharing, math.MaxInt64)
	if code := wait(); code != codes.Unavailable {
		t.Errorf("the sender is not followed yet: %v, want Unavailable", code)
	}
	ma.TrackPeerForTesting(c.addrA)
	ma.ReportPeerWatermarksForTesting(c.addrA, committed+1, 0)
	ma.ReportPeerReplayedForTesting(c.addrA, committed-1)
	if code := wait(); code != codes.Unavailable {
		t.Errorf("only a later change has arrived: %v, want Unavailable", code)
	}
	ma.ReportPeerReplayedForTesting(c.addrA, committed)
	if code := wait(); code != codes.OK {
		t.Errorf("the file is gone: %v, want OK", code)
	}
	ma.ReportPeerReplayedForTesting(c.addrA, math.MaxInt64)
	if code := wait(); code != codes.OK {
		t.Errorf("all filers are on one store: %v, want OK", code)
	}
}
