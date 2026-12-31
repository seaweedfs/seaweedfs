package weed_server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// Two mounts each add a name to one hard-linked file. Writes are routed by
// path, and both filers agree on the ring: the new names belong to different
// filers. Every name has to be counted all the same, or deleting the others
// deletes the file under the one that is left.

// gatedStore is one filer's view of the shared store. It can hold that
// filer's next write of a hard link record.
type gatedStore struct {
	*racingStore
	gate atomic.Pointer[pausePoint]
	read atomic.Pointer[pausePoint] // holds a read of its key that has its answer
}

func (s *gatedStore) KvGet(ctx context.Context, key []byte) ([]byte, error) {
	value, err := s.racingStore.KvGet(ctx, key)
	if read := s.read.Load(); read != nil && bytes.Equal(read.key, key) {
		read.hold()
	}
	return value, err
}

func (s *gatedStore) KvPut(ctx context.Context, key []byte, value []byte) error {
	if gate := s.gate.Load(); gate != nil && bytes.Equal(gate.key, key) {
		gate.hold()
	}
	return s.racingStore.KvPut(ctx, key, value)
}

type linkingFilers struct {
	*twoFilers
	t              *testing.T
	storeA, storeB *gatedStore
	shared         filer.FilerStore
	rounds         int
}

func newLinkingFilers(t *testing.T, shared filer.FilerStore) *linkingFilers {
	swapNotificationQueue(t, &captureQueue{})
	var stores []*gatedStore
	c := newTwoFilers(t, func(fs *FilerServer) {
		store := &gatedStore{racingStore: &racingStore{shared}}
		stores = append(stores, store)
		fs.filer.Store = filer.NewFilerStoreWrapper(store)
		filer.CountLinksForTesting(fs.filer)
		fs.filer.SetLinkLock(fs.lockLinkOnRing)
	})
	for _, on := range []struct {
		fs         *FilerServer
		self, peer pb.ServerAddress
	}{{c.fsA, c.addrA, c.addrB}, {c.fsB, c.addrB, c.addrA}} {
		on.fs.filer.MetaAggregator = filer.NewMetaAggregator(on.fs.filer, on.self, c.dial)
		t.Cleanup(on.fs.filer.MetaAggregator.Shutdown)
		on.fs.filer.MetaAggregator.TrackPeerForTesting(on.peer)
		on.fs.filer.MetaAggregator.NotePeerStoreForTesting(on.peer, true)
	}
	ring := []pb.ServerAddress{c.addrA, c.addrB}
	setRing(c.fsA, 0, ring)
	setRing(c.fsB, 0, ring)
	return &linkingFilers{twoFilers: c, t: t, storeA: stores[0], storeB: stores[1], shared: shared}
}

// linkedRound is a file with the names x and y and the chunk fileId.
type linkedRound struct {
	h      *linkingFilers
	dir    string
	fileId string
	linkId []byte
}

func (h *linkingFilers) newRound() *linkedRound {
	h.t.Helper()
	h.rounds++
	r := &linkedRound{
		h:      h,
		dir:    fmt.Sprintf("/links/%d", h.rounds),
		fileId: needle.NewFileId(3, uint64(h.rounds), 1).String(),
	}
	if err := r.create(h.addrA, &filer_pb.Entry{Name: "x", Attributes: raceFileAttributes(), Chunks: raceChunk(r.fileId)}, false); err != nil {
		h.t.Fatalf("%s: create x: %v", r.dir, err)
	}
	if err := r.link(h.addrA, "x", "y"); err != nil {
		h.t.Fatalf("%s: link x to y: %v", r.dir, err)
	}
	x, err := r.lookup(h.addrA, "x")
	if err != nil || x.HardLinkCounter != 2 {
		h.t.Fatalf("%s: x as set up: %v, %v", r.dir, x, err)
	}
	r.linkId = x.HardLinkId
	return r
}

// nameOwnedBy returns a name in the round's directory whose writes go to owner.
func (r *linkedRound) nameOwnedBy(prefix string, owner pb.ServerAddress) string {
	r.h.t.Helper()
	for i := 0; i < 1000; i++ {
		name := fmt.Sprintf("%s%d", prefix, i)
		if r.h.fsA.filer.Dlm.LockRing.WriteOwner(entryRouteKey(util.NewFullPath(r.dir, name))) == owner {
			return name
		}
	}
	r.h.t.Fatalf("no name that belongs to %s", owner)
	return ""
}

func (r *linkedRound) call(addr pb.ServerAddress, fn func(ctx context.Context, client filer_pb.SeaweedFilerClient) error) error {
	return pb.WithFilerClient(false, 0, addr, r.h.dial, func(client filer_pb.SeaweedFilerClient) error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		return fn(ctx, client)
	})
}

func (r *linkedRound) lookup(addr pb.ServerAddress, name string) (entry *filer_pb.Entry, err error) {
	err = r.call(addr, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: r.dir, Name: name})
		if err == nil {
			entry = resp.Entry
		}
		return err
	})
	return entry, err
}

func (r *linkedRound) create(addr pb.ServerAddress, entry *filer_pb.Entry, exclusive bool) error {
	return r.call(addr, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		_, err := filer_pb.CreateEntryWithResponse(ctx, client, &filer_pb.CreateEntryRequest{
			Directory: r.dir, Entry: entry, OExcl: exclusive, SkipCheckParentDirectory: exclusive,
		})
		return err
	})
}

// link is the mount's link(2): countSource, then addName.
func (r *linkedRound) link(addr pb.ServerAddress, src, dst string) error {
	source, err := r.countSource(addr, src)
	if err != nil {
		return err
	}
	return r.addName(addr, source, dst)
}

// countSource counts the new name in the source, only over the entry it read,
// and again from what is stored when another mount was faster.
func (r *linkedRound) countSource(addr pb.ServerAddress, src string) (*filer_pb.Entry, error) {
	for attempt := 1; ; attempt++ {
		stored, err := r.lookup(addr, src)
		if err != nil {
			return nil, err
		}
		linked := proto.Clone(stored).(*filer_pb.Entry)
		if len(linked.HardLinkId) == 0 {
			linked.HardLinkId, linked.HardLinkCounter = filer.NewHardLinkId(), 1
		}
		linked.HardLinkCounter++
		err = r.call(addr, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
			_, err := client.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{
				Directory: r.dir, Entry: linked,
				Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
					{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: stored},
				}},
			})
			return err
		})
		if err == nil {
			return linked, nil
		}
		if status.Code(err) != codes.FailedPrecondition || attempt == 30 {
			return nil, err
		}
	}
}

func (r *linkedRound) addName(addr pb.ServerAddress, source *filer_pb.Entry, dst string) error {
	added := proto.Clone(source).(*filer_pb.Entry)
	added.Name = dst
	return r.create(addr, added, true)
}

func (r *linkedRound) unlink(addr pb.ServerAddress, name string) error {
	return r.call(addr, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		resp, err := client.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{Directory: r.dir, Name: name, IsDeleteData: true})
		if err == nil && resp.GetError() != "" {
			err = errors.New(resp.GetError())
		}
		return err
	})
}

// recordedCount is the link count in the file's record, 0 when it is gone.
func (r *linkedRound) recordedCount() int32 {
	r.h.t.Helper()
	value, err := r.h.shared.KvGet(context.Background(), r.linkId)
	if errors.Is(err, filer.ErrKvNotFound) {
		return 0
	}
	record := &filer.Entry{}
	if err == nil {
		err = record.DecodeAttributesAndChunks(value)
	}
	if err != nil {
		r.h.t.Fatalf("%s: link record: %v", r.dir, err)
	}
	return record.HardLinkCounter
}

// unlinkAllBut deletes names one after the other and reports whether kept can
// still read its data.
func (r *linkedRound) unlinkAllBut(kept string, names ...string) (lost bool) {
	r.h.t.Helper()
	for _, name := range names {
		if err := r.unlink(r.h.addrA, name); err != nil {
			r.h.t.Fatalf("%s: unlink %s: %v", r.dir, name, err)
		}
	}
	entry, err := r.h.shared.FindEntry(context.Background(), util.NewFullPath(r.dir, kept))
	if err != nil {
		r.h.t.Fatalf("%s: nobody unlinked %s: %v", r.dir, kept, err)
	}
	if !readsChunk(entry, r.fileId) {
		r.h.t.Fatalf("%s: %s reads %v", r.dir, kept, entry.GetChunks())
	}
	for _, fs := range []*FilerServer{r.h.fsA, r.h.fsB} {
		for _, fileId := range queuedDeletions(fs.filer) {
			lost = lost || fileId == r.fileId
		}
	}
	return lost
}

// checkEveryNameCounts adds a name through each filer, the first held where it
// has read the count and not written it yet, and the second as well if it gets
// there. mountB is the filer the second mount talks to.
func checkEveryNameCounts(t *testing.T, h *linkingFilers, mountB pb.ServerAddress) {
	r := h.newRound()
	a, b := r.nameOwnedBy("a", h.addrA), r.nameOwnedBy("b", h.addrB)
	sourceA, err := r.countSource(h.addrA, "x")
	if err != nil {
		t.Fatal(err)
	}
	sourceB, err := r.countSource(mountB, "y")
	if err != nil {
		t.Fatal(err)
	}

	type adding struct {
		gate *pausePoint
		done chan error
	}
	start := func(store *gatedStore, addr pb.ServerAddress, source *filer_pb.Entry, name string) *adding {
		add := &adding{gate: newPausePoint("", r.linkId), done: make(chan error, 1)}
		store.gate.Store(add.gate)
		go func() { add.done <- r.addName(addr, source, name) }()
		select {
		case <-add.gate.reached:
		case err := <-add.done:
			t.Fatalf("adding %s ended without a write of the link record: %v", name, err)
		case <-time.After(300 * time.Millisecond): // waits for the other
		}
		return add
	}
	addA := start(h.storeA, h.addrA, sourceA, a)
	addB := start(h.storeB, mountB, sourceB, b)
	close(addB.gate.resume)
	close(addA.gate.resume)
	for _, add := range []*adding{addB, addA} {
		if err := <-add.done; err != nil {
			t.Fatal(err)
		}
	}

	if count := r.recordedCount(); count != 4 {
		t.Errorf("the file has 4 names, its record counts %d", count)
	}
	if r.unlinkAllBut(a, "x", "y", b) {
		t.Errorf("%s is left and its chunk %s was deleted", a, r.fileId)
	}
}

func checkTwoFilersCountEveryName(t *testing.T, newStore func(t *testing.T) filer.FilerStore) {
	t.Run("a mount on each filer", func(t *testing.T) {
		h := newLinkingFilers(t, newStore(t))
		checkEveryNameCounts(t, h, h.addrB)
	})
	// the filer both mounts talk to forwards the second name to its owner
	t.Run("both mounts on one filer", func(t *testing.T) {
		h := newLinkingFilers(t, newStore(t))
		checkEveryNameCounts(t, h, h.addrA)
	})
}

// linkAtOnce runs rounds in which two mounts link the file at the same time,
// with nothing held, and returns how many were counted low and how many lost
// the data of the name that was left.
func (h *linkingFilers) linkAtOnce(rounds int, ownerB pb.ServerAddress) (low, lost int) {
	h.t.Helper()
	for i := 0; i < rounds; i++ {
		r := h.newRound()
		a, b := r.nameOwnedBy("a", h.addrA), r.nameOwnedBy("b", ownerB)
		var wg sync.WaitGroup
		var errA, errB error
		start := make(chan struct{})
		wg.Add(2)
		go func() { defer wg.Done(); <-start; errA = r.link(h.addrA, "x", a) }()
		go func() { defer wg.Done(); <-start; errB = r.link(h.addrB, "y", b) }()
		close(start)
		wg.Wait()
		if errA != nil || errB != nil {
			h.t.Fatalf("%s: link a: %v, link b: %v", r.dir, errA, errB)
		}
		if r.recordedCount() < 4 {
			low++
		}
		if r.unlinkAllBut(a, "x", "y", b) {
			lost++
		}
	}
	return low, lost
}

func newMapStore(*testing.T) filer.FilerStore {
	store := newRenameTestStore()
	store.kv = map[string][]byte{}
	return store
}

// A store that takes every write. The SQL stores do so for these writes, too.
func TestTwoFilersCountEveryNameOfAHardLink(t *testing.T) {
	checkTwoFilersCountEveryName(t, newMapStore)
}

func TestLinksAtOnceThroughTwoFilersAreAllCounted(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	for _, owner := range []pb.ServerAddress{h.addrA, h.addrB} {
		if low, lost := h.linkAtOnce(100, owner); low != 0 || lost != 0 {
			t.Errorf("new names of A and %s: of 100 rounds %d were counted low, %d lost data", owner, low, lost)
		}
	}
}

// Conditional writes through two names on two filers: the second finds the
// file changed, and does not undo the first.
func TestWritesThroughTwoNamesOnTwoFilersDoNotUndoEachOther(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	r := h.newRound()
	names := map[string]pb.ServerAddress{r.nameOwnedBy("a", h.addrA): h.addrA, r.nameOwnedBy("b", h.addrB): h.addrB}
	for name, addr := range names {
		if err := r.link(addr, "x", name); err != nil {
			t.Fatal(err)
		}
	}
	const each = 20
	var wg sync.WaitGroup
	for name, addr := range names {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for done := 0; done < each; {
				stored, err := r.lookup(addr, name)
				if err != nil {
					t.Error(err)
					return
				}
				changed := proto.Clone(stored).(*filer_pb.Entry)
				changed.Attributes.Mtime++
				err = r.call(addr, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
					_, err := client.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{Directory: r.dir, Entry: changed,
						Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: stored}}}})
					return err
				})
				if err == nil {
					done++
				} else if status.Code(err) != codes.FailedPrecondition {
					t.Error(err)
					return
				}
			}
		}()
	}
	before, err := r.lookup(h.addrA, "x")
	if err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	after, err := r.lookup(h.addrA, "x")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := after.Attributes.Mtime, raceFileAttributes().Mtime+2*each; got != want {
		t.Errorf("mtime %d after %d writes that each add one, want %d (%d when they began)", got, 2*each, want, before.Attributes.Mtime)
	}
}

// Two renames that each put a name of one linked file over a name of the other
// take both files' locks, and neither waits for ever.
func TestRenamesOfTwoLinkedFilesOverEachOther(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	for range 20 {
		one, two := h.newRound(), h.newRound()
		var wg sync.WaitGroup
		for _, move := range []struct {
			addr     pb.ServerAddress
			from, to *linkedRound
		}{{h.addrA, one, two}, {h.addrB, two, one}} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				err := move.from.call(move.addr, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
					_, err := client.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{
						OldDirectory: move.from.dir, OldName: "x", NewDirectory: move.to.dir, NewName: "y"})
					return err
				})
				if err != nil {
					t.Errorf("rename %s/x to %s/y: %v", move.from.dir, move.to.dir, err)
				}
			}()
		}
		wg.Wait()
		for _, r := range []*linkedRound{one, two} {
			if count := r.recordedCount(); count != 1 {
				t.Errorf("%s: one name is left, its record counts %d", r.dir, count)
			}
		}
	}
}

// Two writes that each put a linked file over a name of the other: both files
// are counted right, whichever comes first, and neither waits for ever.
func TestLinkedFilesWrittenOverEachOther(t *testing.T) {
	exists := &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_EXISTS}}}
	transact := func(over *linkedRound, addr pb.ServerAddress, condition *filer_pb.WriteCondition, put *filer_pb.ObjectMutation) error {
		put.Type, put.Directory = filer_pb.ObjectMutation_PUT, over.dir
		return over.call(addr, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
			resp, err := client.ObjectTransaction(ctx, &filer_pb.ObjectTransactionRequest{
				LockKey: string(util.NewFullPath(over.dir, put.Entry.Name)), Condition: condition, Mutations: []*filer_pb.ObjectMutation{put},
			})
			if err == nil && resp.GetError() != "" {
				err = errors.New(resp.GetError())
			}
			return err
		})
	}
	for _, tc := range []struct {
		name  string
		write func(over *linkedRound, addr pb.ServerAddress, entry *filer_pb.Entry) error
	}{
		{"create", func(over *linkedRound, addr pb.ServerAddress, entry *filer_pb.Entry) error {
			return over.create(addr, entry, false)
		}},
		{"transaction with a condition", func(over *linkedRound, addr pb.ServerAddress, entry *filer_pb.Entry) error {
			return transact(over, addr, exists, &filer_pb.ObjectMutation{Entry: entry})
		}},
		{"mutation with a condition", func(over *linkedRound, addr pb.ServerAddress, entry *filer_pb.Entry) error {
			return transact(over, addr, nil, &filer_pb.ObjectMutation{Entry: entry, Condition: exists})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newLinkingFilers(t, newMapStore(t))
			for range 20 {
				writeLinkedFilesOverEachOther(t, h, tc.write)
			}
		})
	}
}

func writeLinkedFilesOverEachOther(t *testing.T, h *linkingFilers, write func(over *linkedRound, addr pb.ServerAddress, entry *filer_pb.Entry) error) {
	one, two := h.newRound(), h.newRound()
	var wg sync.WaitGroup
	began := time.Now()
	for _, w := range []struct {
		addr       pb.ServerAddress
		file, over *linkedRound
	}{{h.addrA, one, two}, {h.addrB, two, one}} {
		entry, err := w.file.lookup(w.addr, "x")
		if err != nil {
			t.Fatal(err)
		}
		entry.Name = "y"
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := write(w.over, w.addr, entry); err != nil {
				t.Errorf("write %s/x over %s/y: %v", w.file.dir, w.over.dir, err)
			}
		}()
	}
	wg.Wait()
	for _, r := range []*linkedRound{one, two} {
		if count := r.recordedCount(); count != 2 {
			t.Fatalf("%s has two names, its record counts %d", r.dir, count)
		}
	}
	if took := time.Since(began); took > 5*time.Second {
		t.Fatalf("the two writes waited for each other for %v", took)
	}
}

// One filer stores a name of a linked file, or moves it, while another takes the
// name off the file. The names that are left are counted, whoever is first.
func TestNameTakenOffWhileAnotherFilerStoresIt(t *testing.T) {
	rename := func(ctx context.Context, r *linkedRound, x, z string) error {
		_, err := r.h.fsB.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{OldDirectory: r.dir, OldName: x, NewDirectory: r.dir, NewName: z})
		return err
	}
	update := func(ctx context.Context, r *linkedRound, x, _ string) error {
		entry, err := r.lookup(r.h.addrB, x)
		if err != nil {
			return err
		}
		entry.Attributes.Mtime++
		_, err = r.h.fsB.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{Directory: r.dir, Entry: entry})
		return err
	}
	unlink := func(r *linkedRound, x string) error { return r.unlink(r.h.addrA, x) }
	replace := func(r *linkedRound, x string) error {
		return r.create(r.h.addrA, &filer_pb.Entry{Name: x, Attributes: raceFileAttributes(), Content: []byte("new")}, false)
	}
	for _, tc := range []struct {
		name    string
		store   func(ctx context.Context, r *linkedRound, x, z string) error
		takeOff func(r *linkedRound, x string) error
		moved   bool
	}{
		{"unlink during rename", rename, unlink, true},
		{"replace during rename", rename, replace, true},
		{"unlink during update", update, unlink, false},
		{"replace during update", update, replace, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newLinkingFilers(t, newMapStore(t))
			r := h.newRound()
			x, z := r.nameOwnedBy("a", h.addrA), r.nameOwnedBy("z", h.addrA)
			if err := r.link(h.addrA, "x", x); err != nil {
				t.Fatal(err)
			}
			written := x
			if tc.moved {
				written = z
			}
			pause := newPausePoint(util.NewFullPath(r.dir, written), nil)
			stored, takenOff := make(chan error, 1), make(chan error, 1)
			go func() { stored <- tc.store(context.WithValue(context.Background(), pauseKey{}, pause), r, x, z) }()
			select {
			case <-pause.reached:
			case err := <-stored:
				t.Fatalf("ended without a write of %s: %v", written, err)
			}
			go func() { takenOff <- tc.takeOff(r, x) }()
			time.Sleep(200 * time.Millisecond) // it waits for the other filer
			close(pause.resume)
			if err := <-stored; err != nil {
				t.Error(err)
			}
			if err := <-takenOff; err != nil {
				t.Error(err)
			}
			names := int32(0)
			for _, name := range []string{"x", "y", x, z} {
				if entry, err := h.shared.FindEntry(context.Background(), util.NewFullPath(r.dir, name)); err == nil && bytes.Equal(entry.HardLinkId, r.linkId) {
					names++
				}
			}
			if count := r.recordedCount(); count != names {
				t.Errorf("the file has %d names, its record counts %d", names, count)
			}
		})
	}
}

// A delete that waits for the filer writing the name goes by the attributes
// written, not by those it found before.
func TestConditionalDeleteWaitsForAWriteOfALinkedName(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	r := h.newRound()
	x := r.nameOwnedBy("a", h.addrA)
	if err := r.link(h.addrA, "x", x); err != nil {
		t.Fatal(err)
	}
	entry, err := r.lookup(h.addrB, x)
	if err != nil {
		t.Fatal(err)
	}
	entry.Extended = map[string][]byte{"version": []byte("2")}
	pause := newPausePoint("", r.linkId)
	h.storeB.gate.Store(pause)
	stored, deleted := make(chan error, 1), make(chan error, 1)
	go func() {
		_, err := h.fsB.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: r.dir, Entry: entry})
		stored <- err
	}()
	select {
	case <-pause.reached:
	case err := <-stored:
		t.Fatalf("ended without a write of %s: %v", x, err)
	}
	go func() {
		deleted <- r.call(h.addrA, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
			_, err := client.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{
				Directory: r.dir, Name: x, IsDeleteData: true, ExpectedExtended: map[string][]byte{"version": nil},
			})
			return err
		})
	}()
	time.Sleep(200 * time.Millisecond) // it waits for the other filer
	close(pause.resume)
	if err := <-stored; err != nil {
		t.Error(err)
	}
	if err := <-deleted; status.Code(err) != codes.FailedPrecondition {
		t.Errorf("delete: %v", err)
	}
	if _, err := r.lookup(h.addrA, x); err != nil {
		t.Errorf("%s: %v", x, err)
	}
	if count := r.recordedCount(); count != 3 {
		t.Errorf("the file has 3 names, its record counts %d", count)
	}
}

// conditionalWrites are the writes of a name that check a condition first.
var conditionalWrites = []struct {
	name  string
	write func(ctx context.Context, client filer_pb.SeaweedFilerClient, r *linkedRound, condition *filer_pb.WriteCondition, entry *filer_pb.Entry) (refused bool, err error)
}{
	{"create", func(ctx context.Context, client filer_pb.SeaweedFilerClient, r *linkedRound, condition *filer_pb.WriteCondition, entry *filer_pb.Entry) (bool, error) {
		resp, err := client.CreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: r.dir, Entry: entry, Condition: condition})
		return refusedOrFailed(resp, err)
	}},
	{"update", func(ctx context.Context, client filer_pb.SeaweedFilerClient, r *linkedRound, condition *filer_pb.WriteCondition, entry *filer_pb.Entry) (bool, error) {
		_, err := client.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{Directory: r.dir, Entry: entry, Condition: condition})
		if status.Code(err) == codes.FailedPrecondition {
			return true, nil
		}
		return false, err
	}},
	{"transaction put", func(ctx context.Context, client filer_pb.SeaweedFilerClient, r *linkedRound, condition *filer_pb.WriteCondition, entry *filer_pb.Entry) (bool, error) {
		return transactOnce(ctx, client, r, entry.Name, condition, &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PUT, Entry: entry})
	}},
	{"transaction delete", func(ctx context.Context, client filer_pb.SeaweedFilerClient, r *linkedRound, condition *filer_pb.WriteCondition, entry *filer_pb.Entry) (bool, error) {
		return transactOnce(ctx, client, r, entry.Name, condition, &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_DELETE, Name: entry.Name, IsDeleteData: true})
	}},
	{"transaction patch", func(ctx context.Context, client filer_pb.SeaweedFilerClient, r *linkedRound, condition *filer_pb.WriteCondition, entry *filer_pb.Entry) (bool, error) {
		return transactOnce(ctx, client, r, entry.Name, condition, &filer_pb.ObjectMutation{
			Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Name: entry.Name, SetExtended: map[string][]byte{"patched": []byte("1")}})
	}},
	{"mutation put", func(ctx context.Context, client filer_pb.SeaweedFilerClient, r *linkedRound, condition *filer_pb.WriteCondition, entry *filer_pb.Entry) (bool, error) {
		return transactOnce(ctx, client, r, entry.Name, nil, &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PUT, Entry: entry, Condition: condition})
	}},
	{"mutation delete", func(ctx context.Context, client filer_pb.SeaweedFilerClient, r *linkedRound, condition *filer_pb.WriteCondition, entry *filer_pb.Entry) (bool, error) {
		return transactOnce(ctx, client, r, entry.Name, nil, &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_DELETE, Name: entry.Name, IsDeleteData: true, Condition: condition})
	}},
}

func transactOnce(ctx context.Context, client filer_pb.SeaweedFilerClient, r *linkedRound, name string, condition *filer_pb.WriteCondition, m *filer_pb.ObjectMutation) (bool, error) {
	m.Directory = r.dir
	resp, err := client.ObjectTransaction(ctx, &filer_pb.ObjectTransactionRequest{
		LockKey: string(util.NewFullPath(r.dir, name)), Condition: condition, Mutations: []*filer_pb.ObjectMutation{m},
	})
	return refusedOrFailed(resp, err)
}

// refusedOrFailed tells a write refused by its condition from one that failed,
// which the filer reports in the response too.
func refusedOrFailed(resp interface {
	GetError() string
	GetErrorCode() filer_pb.FilerError
}, err error) (refused bool, _ error) {
	if err != nil {
		return false, err
	}
	if resp.GetErrorCode() == filer_pb.FilerError_PRECONDITION_FAILED {
		return true, nil
	}
	if resp.GetError() != "" {
		return false, errors.New(resp.GetError())
	}
	return false, nil
}

// writeDuringUpdate runs write through filer A while filer B stores changed
// over the same name of a linked file: write has found the name as it was, and
// waits for B.
func (r *linkedRound) writeDuringUpdate(changed *filer_pb.Entry, write func(ctx context.Context, client filer_pb.SeaweedFilerClient) (refused bool, err error)) (refused bool, err error) {
	t, h := r.h.t, r.h
	t.Helper()
	pause := newPausePoint("", r.linkId)
	h.storeB.gate.Store(pause)
	updated := make(chan error, 1)
	go func() {
		_, err := h.fsB.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: r.dir, Entry: changed})
		updated <- err
	}()
	select {
	case <-pause.reached:
	case err := <-updated:
		t.Fatalf("ended without a write of %s: %v", changed.Name, err)
	}
	written := make(chan struct{})
	read := newPausePoint("", r.linkId)
	close(read.resume)
	h.storeA.read.Store(read)
	go func() {
		defer close(written)
		err = r.call(h.addrA, func(ctx context.Context, client filer_pb.SeaweedFilerClient) (err error) {
			refused, err = write(ctx, client)
			return err
		})
	}()
	select {
	case <-read.reached:
	case <-written:
		t.Fatalf("ended without a lookup of %s: %v", changed.Name, err)
	}
	close(pause.resume)
	if err := <-updated; err != nil {
		t.Error(err)
	}
	<-written
	return refused, err
}

// newLinkedName returns a third name of a new file, whose writes go to filer A,
// and its entry.
func (h *linkingFilers) newLinkedName() (r *linkedRound, stored *filer_pb.Entry) {
	h.t.Helper()
	r = h.newRound()
	x := r.nameOwnedBy("a", h.addrA)
	if err := r.link(h.addrA, "x", x); err != nil {
		h.t.Fatal(err)
	}
	stored, err := r.lookup(h.addrB, x)
	if err != nil {
		h.t.Fatal(err)
	}
	return r, stored
}

// A conditional write that waits for the filer writing the name goes by what is
// written, not by what it found before.
func TestConditionalWriteWaitsForAWriteOfALinkedName(t *testing.T) {
	for _, tc := range conditionalWrites {
		t.Run(tc.name, func(t *testing.T) {
			h := newLinkingFilers(t, newMapStore(t))
			r, stored := h.newLinkedName()
			x := stored.Name
			changed := proto.Clone(stored).(*filer_pb.Entry)
			changed.Extended = map[string][]byte{"version": []byte("2")}
			unchanged := &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: stored}}}
			refused, err := r.writeDuringUpdate(changed, func(ctx context.Context, client filer_pb.SeaweedFilerClient) (bool, error) {
				return tc.write(ctx, client, r, unchanged, &filer_pb.Entry{Name: x, Attributes: raceFileAttributes(), Content: []byte("new")})
			})
			if err != nil || !refused {
				t.Errorf("refused %v, %v: the entry changed while it waited", refused, err)
			}
			if entry, err := r.lookup(h.addrA, x); err != nil || string(entry.Extended["version"]) != "2" || !bytes.Equal(entry.HardLinkId, r.linkId) {
				t.Errorf("the other filer's write is gone: %v, %v", entry, err)
			}
			if count := r.recordedCount(); count != 3 {
				t.Errorf("the file has 3 names, its record counts %d", count)
			}
		})
	}
}

// What the other filer wrote has expired when the wait ends: the condition is
// checked on no entry, as a lookup finds none, and the name is counted off.
func TestConditionalWriteWaitsForALinkedNameThatExpires(t *testing.T) {
	for _, s3Expiring := range []bool{false, true} {
		for _, wanted := range []filer_pb.WriteCondition_Kind{filer_pb.WriteCondition_IF_EXISTS, filer_pb.WriteCondition_IF_NOT_EXISTS} {
			for _, tc := range conditionalWrites {
				t.Run(fmt.Sprintf("%s %v s3=%v", tc.name, wanted, s3Expiring), func(t *testing.T) {
					h := newLinkingFilers(t, newMapStore(t))
					r, stored := h.newLinkedName()
					x := stored.Name
					expired := proto.Clone(stored).(*filer_pb.Entry)
					expired.Attributes.TtlSec = 1 // its times are long past
					if s3Expiring {
						expired.Extended = map[string][]byte{s3_constants.SeaweedFSExpiresS3: []byte("true")}
					}
					condition := &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: wanted}}}
					refused, err := r.writeDuringUpdate(expired, func(ctx context.Context, client filer_pb.SeaweedFilerClient) (bool, error) {
						return tc.write(ctx, client, r, condition, &filer_pb.Entry{Name: x, Attributes: raceFileAttributes(), Content: []byte("new")})
					})
					if tc.name == "update" {
						if status.Code(err) != codes.NotFound {
							t.Errorf("update of no entry: %v", err)
						}
					} else if err != nil || refused != (wanted == filer_pb.WriteCondition_IF_EXISTS) {
						t.Errorf("refused %v, %v", refused, err)
					}
					if wanted == filer_pb.WriteCondition_IF_NOT_EXISTS && slices.Contains([]string{"create", "transaction put", "mutation put"}, tc.name) {
						if entry, err := r.lookup(h.addrA, x); err != nil || string(entry.Content) != "new" {
							t.Errorf("not written: %v, %v", entry, err)
						}
					}
					if count := r.recordedCount(); count != 2 {
						t.Errorf("the file has 2 names left, its record counts %d", count)
					}
				})
			}
		}
	}
}

// A linked name in a folder that is renamed is replaced after it was listed: the
// file that replaced it is moved, not the link.
func TestLinkedNameReplacedInAFolderBeingRenamed(t *testing.T) {
	store := newRenameTestStore()
	store.kv = map[string][]byte{}
	h := newLinkingFilers(t, store)
	r := h.newRound()
	if err := r.link(h.addrA, "x", "sub/z"); err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	store.afterList = func(dir util.FullPath) {
		if dir == util.NewFullPath(r.dir, "sub") {
			once.Do(func() {
				if err := r.create(h.addrA, &filer_pb.Entry{Name: "sub/z", Attributes: raceFileAttributes(), Content: []byte("new")}, false); err != nil {
					t.Error(err)
				}
			})
		}
	}
	if err := r.call(h.addrB, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		_, err := client.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{OldDirectory: r.dir, OldName: "sub", NewDirectory: r.dir, NewName: "moved"})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if moved, err := r.lookup(h.addrA, "moved/z"); err != nil || len(moved.HardLinkId) > 0 || string(moved.Content) != "new" {
		t.Errorf("moved: %v, %v", moved, err)
	}
	if count := r.recordedCount(); count != 2 {
		t.Errorf("the file has 2 names, its record counts %d", count)
	}
}

// A filer that stalls past its lease does not write the count it read before.
func TestLinkIsNotCountedUnderALostLock(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	r := h.newRound()
	var lost atomic.Bool
	h.fsA.filer.SetLinkLock(func(context.Context, filer.HardLinkId) (func(), func() bool, error) {
		return func() {}, func() bool { return !lost.Load() }, nil
	})
	a, b := r.nameOwnedBy("a", h.addrA), r.nameOwnedBy("b", h.addrA)
	if err := r.link(h.addrA, "x", a); err != nil {
		t.Fatal(err)
	}
	x, err := r.lookup(h.addrA, "x")
	if err != nil {
		t.Fatal(err)
	}
	lost.Store(true)
	if err := r.addName(h.addrA, x, b); err == nil {
		t.Fatal("linked without the lock")
	}
	if _, err := r.lookup(h.addrA, b); err == nil {
		t.Error("the name was stored")
	}
	if count := r.recordedCount(); count != 3 {
		t.Errorf("three names, the record counts %d", count)
	}

	// a record from before the filer counted names: its count is not written down either
	names := append([]byte("names."), x.HardLinkId...)
	if err := h.fsA.filer.Store.KvDelete(context.Background(), names); err != nil {
		t.Fatal(err)
	}
	if err := r.addName(h.addrA, x, b); err == nil {
		t.Fatal("linked without the lock")
	}
	if _, err := h.fsA.filer.Store.KvGet(context.Background(), names); !errors.Is(err, filer.ErrKvNotFound) {
		t.Errorf("names were recorded without the lock: %v", err)
	}
}

func TestCancelledRequestStopsWaitingForALink(t *testing.T) {
	fs := newLinkingFilers(t, newMapStore(t)).fsA
	id := filer.NewHardLinkId()
	_, unlock, err := fs.lockLinkWrite(context.Background(), "holder", id)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, _, err := fs.lockLinkWrite(ctx, "waiter", id)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("got a lock that is held")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("still waiting after the cancel")
	}
	unlock()
	_, unlock, err = fs.lockLinkWrite(context.Background(), "next", id)
	if err != nil {
		t.Fatal(err)
	}
	unlock()
}

// refusingStore fails updates while refuse is set.
type refusingStore struct {
	filer.FilerStore
	refuse atomic.Pointer[func()]
}

func (s *refusingStore) UpdateEntry(ctx context.Context, entry *filer.Entry) error {
	if refuse := s.refuse.Load(); refuse != nil {
		(*refuse)()
		return errors.New("refused")
	}
	return s.FilerStore.UpdateEntry(ctx, entry)
}

// Once the lock is lost, a rename keeps its target, and a name the store did
// not take is not counted off: another filer may have counted since.
func TestLostLinkLockUndoesNothing(t *testing.T) {
	store := &refusingStore{FilerStore: newMapStore(t)}
	h := newLinkingFilers(t, store)
	r := h.newRound()
	var lost atomic.Bool
	h.fsA.filer.SetLinkLock(func(context.Context, filer.HardLinkId) (func(), func() bool, error) {
		return func() {}, func() bool { return !lost.Load() }, nil
	})
	target, z := r.nameOwnedBy("t", h.addrA), r.nameOwnedBy("z", h.addrA)
	for _, name := range []string{target, z} {
		if err := r.create(h.addrA, &filer_pb.Entry{Name: name, Attributes: raceFileAttributes(), Content: []byte(name)}, false); err != nil {
			t.Fatal(err)
		}
	}

	lost.Store(true)
	if err := r.call(h.addrA, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		_, err := client.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{OldDirectory: r.dir, OldName: "x", NewDirectory: r.dir, NewName: target})
		return err
	}); err == nil {
		t.Error("renamed without the lock")
	}
	for _, name := range []string{"x", target} {
		if _, err := r.lookup(h.addrA, name); err != nil {
			t.Errorf("%s after a refused rename: %v", name, err)
		}
	}

	lost.Store(false)
	linked, err := r.lookup(h.addrA, z)
	if err != nil {
		t.Fatal(err)
	}
	linked.HardLinkId, linked.HardLinkCounter = filer.NewHardLinkId(), 2
	lose := func() { lost.Store(true) }
	store.refuse.Store(&lose)
	if err := r.call(h.addrA, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		_, err := client.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{Directory: r.dir, Entry: linked})
		return err
	}); err == nil {
		t.Fatal("the store refused the name")
	}
	if _, err := store.KvGet(context.Background(), append([]byte("names."), linked.HardLinkId...)); err != nil {
		t.Errorf("the names were deleted without the lock: %v", err)
	}
}

func TestLostLinkLockKeepsALinkedTarget(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	r := h.newRound()
	target, z := r.nameOwnedBy("t", h.addrA), r.nameOwnedBy("z", h.addrA)
	if err := r.link(h.addrA, "x", target); err != nil {
		t.Fatal(err)
	}
	if err := r.create(h.addrA, &filer_pb.Entry{Name: z, Attributes: raceFileAttributes(), Content: []byte(z)}, false); err != nil {
		t.Fatal(err)
	}
	h.fsA.filer.SetLinkLock(func(context.Context, filer.HardLinkId) (func(), func() bool, error) {
		return func() {}, func() bool { return false }, nil
	})
	if err := r.call(h.addrA, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		_, err := client.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{OldDirectory: r.dir, OldName: z, NewDirectory: r.dir, NewName: target})
		return err
	}); err == nil {
		t.Error("replaced a linked file without its lock")
	}
	if entry, err := r.lookup(h.addrA, target); err != nil || entry.HardLinkCounter != 3 {
		t.Errorf("%s after a refused rename: %v, %v", target, entry, err)
	}
}

// The filer that has the lock next may number it as the first one did.
func TestLinkLockTakenAgainIsNotTheOneHeld(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	const gone = pb.ServerAddress("127.0.0.1:1.1") // the backup, or B would go on from A's number
	first, next := []pb.ServerAddress{h.addrA, h.addrB, gone}, []pb.ServerAddress{h.addrB}
	setRing(h.fsA, 0, first)
	setRing(h.fsB, 0, first)
	var id filer.HardLinkId
	var key string
	for {
		id = filer.NewHardLinkId()
		key = fmt.Sprintf("hard-link.%x", []byte(id))
		primary, backup := h.fsA.filer.Dlm.LockRing.Ring.GetPrimaryAndBackup(key)
		if primary == h.addrA && backup == gone {
			break
		}
	}
	release, held, err := h.fsA.lockLinkOnRing(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if !held() {
		t.Fatal("not held")
	}
	lost, found := h.fsA.filer.Dlm.GetLock(key)
	if !found {
		t.Fatal("the ring has no such lock")
	}
	if _, err := h.fsA.filer.Dlm.Unlock(key, lost.Token); err != nil {
		t.Fatal(err)
	}
	for _, fs := range []*FilerServer{h.fsA, h.fsB} {
		fs.filer.Dlm.LockRing.SetSnapshot(slices.Clone(next), 2)
	}
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if again, found := h.fsB.filer.Dlm.GetLock(key); found {
			if again.Generation != lost.Generation {
				t.Fatalf("generation %d, want %d again", again.Generation, lost.Generation)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the renewal did not take the lock again")
		}
	}
	time.Sleep(200 * time.Millisecond)
	if held() {
		t.Error("a lock taken again counts as held since the first time")
	}
}
