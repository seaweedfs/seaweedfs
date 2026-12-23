package weed_server

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// Two filers on one store can both take themselves for a path's write owner
// while their rings disagree. These tests commit the other filer's write
// between this filer's lookup and its write, on a store that refuses a commit
// over a key changed since the transaction began, as TiKV does.

// versionedTxnStore is txnRenameStore with a version per path, refusing a
// commit over a path another writer changed after the transaction began.
// Tests write to the store from afterFind: the refuse and afterOp hooks run
// under commitMu and would deadlock.
type versionedTxnStore struct {
	*txnRenameStore
	commitMu  sync.Mutex
	versions  map[util.FullPath]uint64
	conflicts atomic.Int32 // commits refused for a path changed meanwhile
}

type versionedTxnBeganKey struct{}

func newVersionedTxnStore() *versionedTxnStore {
	return &versionedTxnStore{txnRenameStore: newTxnRenameStore(), versions: map[util.FullPath]uint64{}}
}

func (s *versionedTxnStore) RefusesConflictingCommits() bool { return true }

func (s *versionedTxnStore) BeginTransaction(ctx context.Context) (context.Context, error) {
	ctx, err := s.txnRenameStore.BeginTransaction(ctx)
	if err != nil {
		return ctx, err
	}
	s.commitMu.Lock()
	began := maps.Clone(s.versions)
	s.commitMu.Unlock()
	return context.WithValue(ctx, versionedTxnBeganKey{}, began), nil
}

func (s *versionedTxnStore) CommitTransaction(ctx context.Context) error {
	began, _ := ctx.Value(versionedTxnBeganKey{}).(map[util.FullPath]uint64)
	written := slices.Collect(maps.Keys(txnWrites(ctx)))
	s.commitMu.Lock()
	defer s.commitMu.Unlock()
	for _, p := range written {
		if s.versions[p] != began[p] {
			s.conflicts.Add(1)
			return fmt.Errorf("%w: write conflict on %s", filer.ErrTransactionConflict, p)
		}
	}
	if err := s.txnRenameStore.CommitTransaction(ctx); err != nil {
		return err
	}
	for _, p := range written {
		s.versions[p]++
	}
	return nil
}

func (s *versionedTxnStore) InsertEntry(ctx context.Context, entry *filer.Entry) error {
	if txnWrites(ctx) != nil {
		return s.txnRenameStore.InsertEntry(ctx, entry)
	}
	s.commitMu.Lock()
	defer s.commitMu.Unlock()
	s.versions[entry.FullPath]++
	return s.txnRenameStore.InsertEntry(ctx, entry)
}

func (s *versionedTxnStore) UpdateEntry(ctx context.Context, entry *filer.Entry) error {
	return s.InsertEntry(ctx, entry)
}

func (s *versionedTxnStore) DeleteEntry(ctx context.Context, p util.FullPath) error {
	if txnWrites(ctx) != nil {
		return s.txnRenameStore.DeleteEntry(ctx, p)
	}
	s.commitMu.Lock()
	defer s.commitMu.Unlock()
	s.versions[p]++
	return s.txnRenameStore.DeleteEntry(ctx, p)
}

// twoFilersOnOneStore builds two filer servers on one store holding /ckpt/run.
func twoFilersOnOneStore(t *testing.T) (a, b *FilerServer, store *versionedTxnStore, queue *captureQueue) {
	t.Helper()
	store = newVersionedTxnStore()
	store.entries["/ckpt/run"] = newDirectoryEntry("/ckpt/run", 110)
	queue = &captureQueue{}
	swapNotificationQueue(t, queue)
	server := func() *FilerServer {
		return &FilerServer{filer: newRenameTestFiler(t, store), option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}
	}
	return server(), server(), store, queue
}

// meanwhile runs write once, right after the nth lookup of p returns, outside
// the store's locks, as another filer's write committing at that moment.
func meanwhile(store *versionedTxnStore, p util.FullPath, nth int32, write func()) {
	var lookups atomic.Int32
	store.afterFind = func(found util.FullPath) {
		if found == p && lookups.Add(1) == nth {
			write()
		}
	}
}

func storedEntry(t *testing.T, store *versionedTxnStore, p string) *filer.Entry {
	t.Helper()
	entry, err := store.renameTestStore.FindEntry(context.Background(), util.FullPath(p))
	if err != nil {
		t.Fatalf("%s: %v", p, err)
	}
	return entry
}

// checkEvents compares the paths of the events subscribers were told about, in
// order.
func checkEvents(t *testing.T, queue *captureQueue, want ...string) {
	t.Helper()
	var got []string
	for _, event := range queue.snapshot() {
		got = append(got, event.key)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("metadata events for %v, want %v", got, want)
	}
}

// checkNoStampInFlight: every stamp a write took went to its event or was
// released. One left in flight holds every filer's delivery watermark below it.
func checkNoStampInFlight(t *testing.T, servers ...*FilerServer) {
	t.Helper()
	for _, server := range servers {
		now := time.Now().UnixNano()
		if claim := server.filer.LocalDeliveredThroughTsNs(now); claim != now {
			t.Fatalf("a stamp is still in flight: delivery is claimed through %d, not %d", claim, now)
		}
	}
}

func exclusiveCreateOfHead(holder string) *filer_pb.CreateEntryRequest {
	return &filer_pb.CreateEntryRequest{
		Directory: "/ckpt/run",
		Entry: &filer_pb.Entry{
			Name:       "head",
			Attributes: &filer_pb.FuseAttributes{Mtime: 1700000100, FileMode: 0644},
			Extended:   map[string][]byte{"holder": []byte(holder)},
		},
		OExcl: true,
	}
}

// Two hosts claim one volume through two filers, each by an exclusive create of
// its HEAD: one claim has to lose, even when it also carries a condition.
func TestExclusiveCreatesThroughTwoFilersLetOneThrough(t *testing.T) {
	for _, tc := range []struct {
		name      string
		condition *filer_pb.WriteCondition
		nth       int32 // the lookup of HEAD by the first filer after which the other claim commits
	}{
		{"exclusive", nil, 1},
		{"exclusive and conditional, after the condition is checked", ifNotExists(), 1},
		{"exclusive and conditional, after the write's own lookup", ifNotExists(), 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b, store, queue := twoFilersOnOneStore(t)
			claim := func(holder string) *filer_pb.CreateEntryRequest {
				req := exclusiveCreateOfHead(holder)
				req.Condition = tc.condition
				return req
			}
			var bResp *filer_pb.CreateEntryResponse
			var bErr error
			meanwhile(store, "/ckpt/run/head", tc.nth, func() {
				bResp, bErr = b.CreateEntry(context.Background(), claim("b"))
			})

			aResp, aErr := a.CreateEntry(context.Background(), claim("a"))

			if aErr != nil || bErr != nil || bResp == nil {
				t.Fatalf("CreateEntry: a %v, b %v (%v)", aErr, bErr, bResp)
			}
			if bResp.ErrorCode != filer_pb.FilerError_OK || bResp.Error != "" {
				t.Fatalf("b's create, which committed first: %v %q", bResp.ErrorCode, bResp.Error)
			}
			if aResp.ErrorCode != filer_pb.FilerError_ENTRY_ALREADY_EXISTS {
				t.Fatalf("a's create: %v %q, want ENTRY_ALREADY_EXISTS", aResp.ErrorCode, aResp.Error)
			}
			if holder := string(storedEntry(t, store, "/ckpt/run/head").Extended["holder"]); holder != "b" {
				t.Fatalf("HEAD is held by %q, want b", holder)
			}
			checkEvents(t, queue, "/ckpt/run/head")
			checkNoStampInFlight(t, a, b)
		})
	}
}

func ifNotExists() *filer_pb.WriteCondition {
	return &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}}}
}

// flushOfF is a content flush of /ckpt/run/f as weed mount sends it: a create
// that holds only while the stored entry is still the one the flush started
// from.
func flushOfF(t *testing.T, base *filer.Entry, chunk string) *filer_pb.CreateEntryRequest {
	t.Helper()
	return &filer_pb.CreateEntryRequest{
		Directory: "/ckpt/run",
		Entry: &filer_pb.Entry{
			Name:       "f",
			Attributes: &filer_pb.FuseAttributes{Mtime: 1700000100, FileMode: 0644, Inode: 101, FileSize: 4},
			Chunks:     []*filer_pb.FileChunk{written(chunk, 2)},
		},
		Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
			Kind:          filer_pb.WriteCondition_IF_ENTRY_EQUAL,
			ExpectedEntry: base.ToProtoEntry(),
		}}},
	}
}

// Two mounts flush f through two filers from the same entry: the second commit
// must be refused, not overwrite the first.
func TestConditionalCreatesThroughTwoFilersLetOneThrough(t *testing.T) {
	for _, tc := range []struct {
		name string
		nth  int32 // the lookup of f by the first filer after which the other flush commits
	}{
		{"after the condition is checked", 1},
		{"after the write's own lookup", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b, store, queue := twoFilersOnOneStore(t)
			base := fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
			store.entries["/ckpt/run/f"] = base
			var bResp *filer_pb.CreateEntryResponse
			var bErr error
			meanwhile(store, "/ckpt/run/f", tc.nth, func() {
				bResp, bErr = b.CreateEntry(context.Background(), flushOfF(t, base, otherChunk))
			})

			aResp, aErr := a.CreateEntry(context.Background(), flushOfF(t, base, updatedChunk))

			if aErr != nil || bErr != nil || bResp == nil {
				t.Fatalf("CreateEntry: a %v, b %v (%v)", aErr, bErr, bResp)
			}
			if bResp.ErrorCode != filer_pb.FilerError_OK || bResp.Error != "" {
				t.Fatalf("b's flush, which committed first: %v %q", bResp.ErrorCode, bResp.Error)
			}
			if aResp.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED {
				t.Fatalf("a's flush: %v %q, want PRECONDITION_FAILED", aResp.ErrorCode, aResp.Error)
			}
			checkChunk(t, store.txnRenameStore, "/ckpt/run/f", otherChunk)
			// b replaced the stored chunk; a, refused, deletes nothing
			checkDeletions(t, a.filer)
			checkDeletions(t, b.filer, storedChunk)
			checkEvents(t, queue, "/ckpt/run/f")
			checkNoStampInFlight(t, a, b)
		})
	}
}

// rm f through another filer during a flush: the flush must not bring f back.
func TestConditionalCreateDoesNotBringBackAnEntryAnotherFilerDeleted(t *testing.T) {
	a, b, store, queue := twoFilersOnOneStore(t)
	base := fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
	store.entries["/ckpt/run/f"] = base
	meanwhile(store, "/ckpt/run/f", 1, func() {
		resp, err := b.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: "/ckpt/run", Name: "f", IsDeleteData: true})
		if err != nil || resp.Error != "" {
			t.Errorf("rm f: %v %v", err, resp)
		}
	})

	resp, err := a.CreateEntry(context.Background(), flushOfF(t, base, updatedChunk))

	if err != nil || resp.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED {
		t.Fatalf("flush: %v %v, want PRECONDITION_FAILED", err, resp)
	}
	if _, err := store.renameTestStore.FindEntry(context.Background(), "/ckpt/run/f"); !errors.Is(err, filer_pb.ErrNotFound) {
		t.Fatalf("f after the flush: %v, want it to stay deleted", err)
	}
	checkDeletions(t, a.filer)
	checkDeletions(t, b.filer, storedChunk)
	checkEvents(t, queue, "/ckpt/run/f")
	checkNoStampInFlight(t, a, b)
}

// A conditional PUT whose condition still holds after another filer's change
// is stored over it: the transaction checks the request's condition.
func TestConditionalCreateHoldsWhileItsConditionHolds(t *testing.T) {
	for _, tc := range []struct {
		name string
		nth  int32 // the lookup of f by the first filer after which the other filer's write commits
	}{
		{"after the condition is checked", 1},
		{"after the write's own lookup", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b, store, queue := twoFilersOnOneStore(t)
			store.entries["/ckpt/run/f"] = fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
			meanwhile(store, "/ckpt/run/f", tc.nth, func() {
				tagged := fileEntryWithChunk("/ckpt/run/f", 101, storedChunk).ToProtoEntry()
				tagged.Extended = map[string][]byte{"tag": []byte("blue")}
				resp, err := b.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{Directory: "/ckpt/run", Entry: tagged})
				if err != nil || resp.Error != "" {
					t.Errorf("tag f: %v %v", err, resp)
				}
			})
			req := flushOfF(t, store.entries["/ckpt/run/f"], updatedChunk)
			req.Condition = &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
				Kind: filer_pb.WriteCondition_IF_EXTENDED_NOT_EQUAL, ExtKey: "hold", ExtValue: "on",
			}}}

			resp, err := a.CreateEntry(context.Background(), req)

			if err != nil || resp.Error != "" {
				t.Fatalf("CreateEntry: %v %v", err, resp)
			}
			checkChunk(t, store.txnRenameStore, "/ckpt/run/f", updatedChunk)
			// the PUT replaced what the other filer stored, chunk and all
			if old := resp.GetMetadataEvent().GetEventNotification().GetOldEntry(); string(old.GetExtended()["tag"]) != "blue" {
				t.Fatalf("the PUT's event replaces %v, want the tagged entry", old)
			}
			checkDeletions(t, a.filer, storedChunk)
			checkDeletions(t, b.filer)
			checkEvents(t, queue, "/ckpt/run/f", "/ckpt/run/f")
			checkNoStampInFlight(t, a, b)
		})
	}
}

// A create long enough to keep the replaced entry's manifests is taken only
// over that entry; a shorter one is held to its condition only.
func TestCreateThatMayKeepStoredManifestsIsHeldToThatEntry(t *testing.T) {
	for _, tc := range []struct {
		name   string
		chunks int
		want   filer_pb.FilerError
	}{
		{"a chunk list long enough to keep them", filer.SmallChunkManifestBatch, filer_pb.FilerError_PRECONDITION_FAILED},
		{"a shorter chunk list", 1, filer_pb.FilerError_OK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, _, store, queue := twoFilersOnOneStore(t)
			manifest := written(storedChunk, 1)
			manifest.IsChunkManifest = true
			store.entries["/ckpt/run/f"] = fileEntryWithChunkValue("/ckpt/run/f", 101, manifest)
			meanwhile(store, "/ckpt/run/f", 1, func() {
				tagged := fileEntryWithChunk("/ckpt/run/f", 101, otherChunk)
				tagged.Extended = map[string][]byte{"tag": []byte("blue")}
				if err := store.InsertEntry(context.Background(), tagged); err != nil {
					t.Errorf("tag f: %v", err)
				}
			})
			req := flushOfF(t, store.entries["/ckpt/run/f"], updatedChunk)
			req.Condition = &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
				Kind: filer_pb.WriteCondition_IF_EXTENDED_NOT_EQUAL, ExtKey: "hold", ExtValue: "on",
			}}}
			// chunks too big to fold, starting and stopping nowhere the stored
			// manifest does: preparing them needs no volume server
			req.Entry.Chunks = nil
			for i := 0; i < tc.chunks; i++ {
				req.Entry.Chunks = append(req.Entry.Chunks, &filer_pb.FileChunk{FileId: fmt.Sprintf("6,%x", 0x1000+i), Offset: int64(i+1) << 20, Size: 1 << 20, ModifiedTsNs: 2})
			}

			resp, err := a.CreateEntry(context.Background(), req)

			if err != nil || resp.ErrorCode != tc.want {
				t.Fatalf("CreateEntry: %v %v, want %v", err, resp, tc.want)
			}
			if tc.want == filer_pb.FilerError_OK {
				checkDeletions(t, a.filer, otherChunk)
				checkEvents(t, queue, "/ckpt/run/f")
			} else {
				checkChunk(t, store.txnRenameStore, "/ckpt/run/f", otherChunk)
				checkDeletions(t, a.filer)
				checkEvents(t, queue)
			}
			checkNoStampInFlight(t, a)
		})
	}
}

// A rerun starts from the entry as requested, not with the inode and crtime
// of an entry an earlier attempt wrote over.
func TestCreateRerunStartsFromTheRequestedEntry(t *testing.T) {
	a, b, store, queue := twoFilersOnOneStore(t)
	store.entries["/ckpt/run/f"] = fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
	// the second lookup of f is the read inside the first attempt
	meanwhile(store, "/ckpt/run/f", 2, func() {
		resp, err := b.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: "/ckpt/run", Name: "f", IsDeleteData: true})
		if err != nil || resp.Error != "" {
			t.Errorf("rm f: %v %v", err, resp)
		}
	})
	req := &filer_pb.CreateEntryRequest{
		Directory: "/ckpt/run",
		Entry: &filer_pb.Entry{
			Name:       "f",
			Attributes: &filer_pb.FuseAttributes{Mtime: 1700000100, FileMode: 0644, FileSize: 4},
			Chunks:     []*filer_pb.FileChunk{written(updatedChunk, 2)},
		},
		Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
			Kind: filer_pb.WriteCondition_IF_EXTENDED_NOT_EQUAL, ExtKey: "hold", ExtValue: "on",
		}}},
	}

	resp, err := a.CreateEntry(context.Background(), req)

	if err != nil || resp.Error != "" {
		t.Fatalf("CreateEntry: %v %v", err, resp)
	}
	if conflicts := store.conflicts.Load(); conflicts != 1 {
		t.Fatalf("%d commits refused, want the first attempt's", conflicts)
	}
	stored := storedEntry(t, store, "/ckpt/run/f")
	if stored.Inode == 101 || stored.Crtime.Equal(time.Unix(1700000000, 0)) {
		t.Fatalf("the new f has inode %d and crtime %v of the deleted one", stored.Inode, stored.Crtime)
	}
	if old := resp.GetMetadataEvent().GetEventNotification().GetOldEntry(); old != nil {
		t.Fatalf("the create's event replaces %v, want nothing", old)
	}
	checkDeletions(t, a.filer)
	checkDeletions(t, b.filer, storedChunk)
	checkEvents(t, queue, "/ckpt/run/f", "/ckpt/run/f")
	checkNoStampInFlight(t, a, b)
}

// The root is never written, so a create of it announces nothing, whatever
// stamp the request carried.
func TestCreateOfTheRootInTransactionAnnouncesNothing(t *testing.T) {
	a, _, _, queue := twoFilersOnOneStore(t)
	req := &filer_pb.CreateEntryRequest{Directory: "/", Entry: &filer_pb.Entry{IsDirectory: true}, OExcl: true}
	// a stamp the request carries is not one CreateEntry took
	root := &filer.Entry{FullPath: "/", Attr: filer.Attr{Mode: os.ModeDir | 0755}, CommitTsNs: 1700000000000000000}

	if _, err := a.createEntryInTransaction(context.Background(), req, root, filer.Root, a.filer.MaxFilenameLength); err != nil {
		t.Fatalf("createEntryInTransaction: %v", err)
	}
	checkEvents(t, queue)
	checkNoStampInFlight(t, a)
}

// A path holding an expired S3 entry is free to create on; the entry is
// removed by a lookup outside the transaction.
func TestExclusiveCreateTakesThePlaceOfAnExpiredEntry(t *testing.T) {
	a, _, store, queue := twoFilersOnOneStore(t)
	expired := fileEntryWithChunk("/ckpt/run/head", 101, storedChunk)
	expired.TtlSec = 60
	expired.Extended = map[string][]byte{s3_constants.SeaweedFSExpiresS3: []byte("true")}
	store.entries["/ckpt/run/head"] = expired

	resp, err := a.CreateEntry(context.Background(), exclusiveCreateOfHead("a"))

	if err != nil || resp.Error != "" {
		t.Fatalf("CreateEntry: %v %v", err, resp)
	}
	if holder := string(storedEntry(t, store, "/ckpt/run/head").Extended["holder"]); holder != "a" {
		t.Fatalf("HEAD is held by %q, want a", holder)
	}
	events := queue.snapshot()
	if len(events) != 2 || events[0].notification.GetNewEntry() != nil || events[1].notification.GetOldEntry() != nil {
		t.Fatalf("metadata events %+v, want the expired entry's delete, then the create", events)
	}
	checkNoStampInFlight(t, a)
}

// An entry that expires between the outer lookup and the transaction makes
// the create give way, remove it outside the transaction, and run again.
func TestCreateLetsAnEntryThatExpiredMeanwhileGoFirst(t *testing.T) {
	for _, tc := range []struct {
		name      string
		exclusive bool
		looked    bool // the lookup before the transaction found the entry, live
	}{
		{"conditional", false, true},
		{"exclusive", true, true},
		{"stored expired by another filer after the lookup", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, _, store, queue := twoFilersOnOneStore(t)
			live := fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
			live.Mtime = time.Now()
			live.TtlSec = 3600
			live.Extended = map[string][]byte{s3_constants.SeaweedFSExpiresS3: []byte("true")}
			if tc.looked {
				store.entries["/ckpt/run/f"] = live
			}
			meanwhile(store, "/ckpt/run/f", 1, func() {
				expired := live.ShallowClone()
				expired.Mtime = time.Unix(1700000000, 0)
				if err := store.InsertEntry(context.Background(), expired); err != nil {
					t.Errorf("expire f: %v", err)
				}
			})
			req := flushOfF(t, live, updatedChunk)
			req.Condition = &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
				Kind: filer_pb.WriteCondition_IF_EXTENDED_NOT_EQUAL, ExtKey: "hold", ExtValue: "on",
			}}}
			if tc.exclusive {
				req.Condition, req.OExcl = nil, true
			}

			resp, err := a.CreateEntry(context.Background(), req)

			if err != nil || resp.Error != "" {
				t.Fatalf("CreateEntry: %v %v", err, resp)
			}
			checkChunk(t, store.txnRenameStore, "/ckpt/run/f", updatedChunk)
			events := queue.snapshot()
			if len(events) != 2 || events[0].notification.GetNewEntry() != nil || events[1].notification.GetOldEntry() != nil {
				t.Fatalf("metadata events %+v, want the expired entry's delete, then the create", events)
			}
			checkDeletions(t, a.filer)
			checkNoStampInFlight(t, a)
		})
	}
}

// txnCountingStore is conflictRefusingStore telling whether a transaction is
// open, so a test can see what runs inside one.
type txnCountingStore struct {
	conflictRefusingStore
	open atomic.Int32
}

type txnCountingKey struct{}

func (s *txnCountingStore) BeginTransaction(ctx context.Context) (context.Context, error) {
	ctx, err := s.conflictRefusingStore.BeginTransaction(ctx)
	if err != nil {
		return ctx, err
	}
	s.open.Add(1)
	return context.WithValue(ctx, txnCountingKey{}, &atomic.Bool{}), nil
}

// end closes the transaction once: a refused commit is rolled back after it.
func (s *txnCountingStore) end(ctx context.Context) {
	if ended, _ := ctx.Value(txnCountingKey{}).(*atomic.Bool); ended != nil && ended.CompareAndSwap(false, true) {
		s.open.Add(-1)
	}
}

func (s *txnCountingStore) CommitTransaction(ctx context.Context) error {
	defer s.end(ctx)
	return s.conflictRefusingStore.CommitTransaction(ctx)
}

func (s *txnCountingStore) RollbackTransaction(ctx context.Context) error {
	defer s.end(ctx)
	return s.conflictRefusingStore.RollbackTransaction(ctx)
}

// statCountingRemoteClient counts the remote stats a create makes, and those
// made while a transaction is open. The remote holds objects, by remote path.
type statCountingRemoteClient struct {
	*renameRemoteClient
	store      *txnCountingStore
	objects    map[string]*filer_pb.RemoteEntry
	stats      atomic.Int32
	statsInTxn atomic.Int32
}

func (c *statCountingRemoteClient) StatFile(loc *remote_pb.RemoteStorageLocation) (*filer_pb.RemoteEntry, error) {
	c.stats.Add(1)
	if c.store.open.Load() > 0 {
		c.statsInTxn.Add(1)
	}
	if object, found := c.objects[loc.Path]; found {
		return object, nil
	}
	return c.renameRemoteClient.StatFile(loc)
}

// remoteMountServer is a filer server on a conflict-refusing store, with
// /data/m mounted on a remote holding objects (remote paths start at /m).
func remoteMountServer(t *testing.T, objects map[string]*filer_pb.RemoteEntry) (*FilerServer, *renameTestStore, *statCountingRemoteClient) {
	t.Helper()
	client := &statCountingRemoteClient{renameRemoteClient: &renameRemoteClient{}, objects: objects}
	server, base := newRenameRemoteTestServer(t, client)
	client.store = &txnCountingStore{conflictRefusingStore: conflictRefusingStore{&txnRenameStore{renameTestStore: base}}}
	server.filer.Store = filer.NewFilerStoreWrapper(client.store)
	swapNotificationQueue(t, &captureQueue{})
	return server, base, client
}

// A create under a remote mount stats the remote before the transaction, never
// inside it, where it would hold the transaction open.
func TestCreateInTransactionStatsTheRemoteOnlyBeforeTheTransaction(t *testing.T) {
	for _, tc := range []struct {
		name      string
		exclusive bool
		directory string
		stats     int32
	}{
		{"conditional", false, "/data/m", 1},
		{"exclusive", true, "/data/m", 1},
		{"under a directory the create makes", false, "/data/m/newdir", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, base, client := remoteMountServer(t, nil)
			req := &filer_pb.CreateEntryRequest{
				Directory: tc.directory,
				Entry:     &filer_pb.Entry{Name: "new", Attributes: &filer_pb.FuseAttributes{Mtime: 1700000100, FileMode: 0644}},
				Condition: ifNotExists(),
			}
			if tc.exclusive {
				req.Condition, req.OExcl = nil, true
			}

			resp, err := server.CreateEntry(context.Background(), req)

			if err != nil || resp.Error != "" {
				t.Fatalf("CreateEntry: %v %v", err, resp)
			}
			if inTxn := client.statsInTxn.Load(); inTxn != 0 {
				t.Fatalf("%d remote stats inside the transaction, want none", inTxn)
			}
			if stats := client.stats.Load(); stats != tc.stats {
				t.Fatalf("%d remote stats, want %d", stats, tc.stats)
			}
			if _, err := base.FindEntry(context.Background(), util.FullPath(tc.directory).Child("new")); err != nil {
				t.Fatalf("the created entry: %v", err)
			}
		})
	}
}

// A remote object at a parent's key is fetched before the transaction and
// promoted to a prefix object, not hidden behind a directory.
func TestCreateInTransactionPromotesARemoteObjectAtItsParentsKey(t *testing.T) {
	server, base, client := remoteMountServer(t, map[string]*filer_pb.RemoteEntry{
		"/m/reports": {StorageName: "r1", RemoteSize: 10, RemoteMtime: 1700000000, RemoteETag: `"reports"`},
	})
	req := &filer_pb.CreateEntryRequest{
		Directory: "/data/m/reports",
		Entry:     &filer_pb.Entry{Name: "2026.csv", Attributes: &filer_pb.FuseAttributes{Mtime: 1700000100, FileMode: 0644}},
		Condition: ifNotExists(),
	}

	resp, err := server.CreateEntry(context.Background(), req)

	if err != nil || resp.Error != "" {
		t.Fatalf("CreateEntry: %v %v", err, resp)
	}
	parent, err := base.FindEntry(context.Background(), "/data/m/reports")
	if err != nil {
		t.Fatalf("the parent: %v", err)
	}
	if !parent.IsDirectory() || string(parent.Extended[s3_constants.SeaweedFSPrefixObject]) != "true" || parent.Remote.GetRemoteSize() != 10 {
		t.Fatalf("the parent is %+v, want the remote object promoted to a prefix object", parent)
	}
	if inTxn := client.statsInTxn.Load(); inTxn != 0 {
		t.Fatalf("%d remote stats inside the transaction, want none", inTxn)
	}
}

// A create that skips its parents fetches none either: it makes no parent,
// and a scoped caller's grant is not checked on them.
func TestCreateInTransactionThatSkipsParentsFetchesNone(t *testing.T) {
	server, base, client := remoteMountServer(t, map[string]*filer_pb.RemoteEntry{
		"/m/reports": {StorageName: "r1", RemoteSize: 10, RemoteMtime: 1700000000, RemoteETag: `"reports"`},
	})
	req := &filer_pb.CreateEntryRequest{
		Directory:                "/data/m/reports",
		Entry:                    &filer_pb.Entry{Name: "2026.csv", Attributes: &filer_pb.FuseAttributes{Mtime: 1700000100, FileMode: 0644}},
		OExcl:                    true,
		SkipCheckParentDirectory: true,
	}

	resp, err := server.CreateEntry(context.Background(), req)

	if err != nil || resp.Error != "" {
		t.Fatalf("CreateEntry: %v %v", err, resp)
	}
	if _, err := base.FindEntry(context.Background(), "/data/m/reports"); !errors.Is(err, filer_pb.ErrNotFound) {
		t.Fatalf("the parent after the create: %v, want it left unfetched", err)
	}
	if stats := client.stats.Load(); stats != 1 {
		t.Fatalf("%d remote stats, want the target's only", stats)
	}
}

// remoteObjectClient answers every stat with an object.
type remoteObjectClient struct {
	*renameRemoteClient
}

func (c *remoteObjectClient) StatFile(*remote_pb.RemoteStorageLocation) (*filer_pb.RemoteEntry, error) {
	return &filer_pb.RemoteEntry{StorageName: "r1", RemoteSize: 3, RemoteMtime: 1700000000}, nil
}

// An exclusive create fails over the remote object its lookup found, though
// the store did not keep the entry the lookup fetched for it.
func TestExclusiveCreateInTransactionRefusesTheRemoteObjectItsLookupFound(t *testing.T) {
	server, base := newRenameRemoteTestServer(t, &remoteObjectClient{&renameRemoteClient{}})
	server.filer.Store = filer.NewFilerStoreWrapper(conflictRefusingStore{&txnRenameStore{renameTestStore: base}})
	swapNotificationQueue(t, &captureQueue{})
	req := &filer_pb.CreateEntryRequest{
		Directory: "/buckets/b/dst",
		Entry:     &filer_pb.Entry{Name: "new", Attributes: &filer_pb.FuseAttributes{Mtime: 1700000100, FileMode: 0644}},
		OExcl:     true,
	}
	found := &filer.Entry{
		FullPath: "/buckets/b/dst/new",
		Attr:     filer.Attr{Mode: 0644, FileSize: 3},
		Remote:   &filer_pb.RemoteEntry{StorageName: "r1", RemoteSize: 3, RemoteMtime: 1700000000},
	}

	_, err := server.createEntryInTransaction(context.Background(), req, filer.FromPbEntry(req.Directory, req.Entry), found, server.filer.MaxFilenameLength)

	if !errors.Is(err, filer_pb.ErrEntryAlreadyExists) {
		t.Fatalf("exclusive create over the remote object: %v, want ErrEntryAlreadyExists", err)
	}
}

// An expired S3 object where the create makes a parent is removed outside
// the transaction, and the create runs again.
func TestCreateLetsAnExpiredParentGoFirst(t *testing.T) {
	a, _, store, queue := twoFilersOnOneStore(t)
	expired := fileEntryWithChunk("/ckpt/run/a", 101, storedChunk)
	expired.TtlSec = 60
	expired.Extended = map[string][]byte{s3_constants.SeaweedFSExpiresS3: []byte("true")}
	store.entries["/ckpt/run/a"] = expired
	req := exclusiveCreateOfHead("a")
	req.Directory = "/ckpt/run/a"

	resp, err := a.CreateEntry(context.Background(), req)

	if err != nil || resp.Error != "" {
		t.Fatalf("CreateEntry: %v %v", err, resp)
	}
	if !storedEntry(t, store, "/ckpt/run/a").IsDirectory() {
		t.Fatalf("/ckpt/run/a is not a directory")
	}
	events := queue.snapshot()
	if len(events) != 3 || events[0].notification.GetNewEntry() != nil || events[0].notification.GetOldEntry().GetName() != "a" ||
		!events[1].notification.GetNewEntry().GetIsDirectory() || events[2].notification.GetNewEntry().GetName() != "head" {
		t.Fatalf("metadata events %+v, want the expired object's delete, the directory, then the entry", events)
	}
	checkNoStampInFlight(t, a)
}

// A create that fails for certain deletes the manifests it wrote, keeping
// the request's and the replaced entry's chunks; an uncertain one keeps all.
func TestRefusedCreateInTransactionDeletesTheManifestsItWrote(t *testing.T) {
	const manifest = "5,0e05"
	for _, tc := range []struct {
		name   string
		refuse func(commit int) error
		create func(base *filer.Entry) *filer_pb.CreateEntryRequest
		want   []string
	}{
		{"exclusive over an entry", nil, func(*filer.Entry) *filer_pb.CreateEntryRequest {
			req := exclusiveCreateOfHead("a")
			req.Entry.Name = "f"
			return req
		}, []string{manifest}},
		{"refused every time", writeConflict, func(base *filer.Entry) *filer_pb.CreateEntryRequest { return flushOfF(t, base, updatedChunk) }, []string{manifest}},
		{"outcome unknown", func(int) error { return errors.New("commit result undetermined") }, func(base *filer.Entry) *filer_pb.CreateEntryRequest { return flushOfF(t, base, updatedChunk) }, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, _, store, _ := twoFilersOnOneStore(t)
			base := fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
			store.entries["/ckpt/run/f"] = base
			store.refuse = tc.refuse
			req := tc.create(base)
			newEntry := filer.FromPbEntry(req.Directory, req.Entry)
			// prepared as cleanupChunks does for a long chunk list: a manifest
			// it wrote, the request's chunks and one it kept from the stored entry
			written := written(manifest, 3)
			written.IsChunkManifest = true
			newEntry.Chunks = append(slices.Clone(newEntry.Chunks), written, base.Chunks[0])

			_, err := a.createEntryInTransaction(context.Background(), req, newEntry, base, a.filer.MaxFilenameLength)

			if err == nil {
				t.Fatalf("createEntryInTransaction committed, want it refused")
			}
			checkDeletions(t, a.filer, tc.want...)
			checkChunk(t, store.txnRenameStore, "/ckpt/run/f", storedChunk)
			checkNoStampInFlight(t, a)
		})
	}
}

// Replacing one name of a hard-linked file leaves the chunk to its other name.
func TestCreateInTransactionKeepsTheChunksAnotherHardLinkReads(t *testing.T) {
	a, _, store, queue := twoFilersOnOneStore(t)
	store.entries["/dir"] = newDirectoryEntry("/dir", 100)
	hardLinkedTarget(t, store.renameTestStore, 2)
	dst, err := a.filer.FindEntry(context.Background(), "/dir/dst.txt")
	if err != nil {
		t.Fatalf("find dst: %v", err)
	}
	req := &filer_pb.CreateEntryRequest{
		Directory: "/dir",
		Entry:     dstEntry(nil, 0, written(writtenChunk, 2)),
		Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
			Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: dst.ToProtoEntry(),
		}}},
	}

	resp, err := a.CreateEntry(context.Background(), req)

	if err != nil || resp.Error != "" {
		t.Fatalf("CreateEntry: %v %v", err, resp)
	}
	checkChunk(t, store.txnRenameStore, "/dir/dst.txt", writtenChunk)
	checkOtherLink(t, a.filer, replacedChunk, 1)
	checkDeletions(t, a.filer)
	checkEvents(t, queue, "/dir/dst.txt")
	checkNoStampInFlight(t, a)
}

// A create refused for another filer's directory runs again; subscribers see
// only what committed.
func TestRefusedCreateRunsAgainAndAnnouncesWhatCommitted(t *testing.T) {
	a, b, store, queue := twoFilersOnOneStore(t)
	// the third lookup of x is the one CreateEntry makes right before it
	// stores x as the new entry's parent, after the lookup that finds no x
	// and the read that finds no expired one
	meanwhile(store, "/ckpt/run/x", 3, func() {
		resp, err := b.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{
			Directory: "/ckpt/run",
			Entry: &filer_pb.Entry{
				Name:        "x",
				IsDirectory: true,
				Attributes:  &filer_pb.FuseAttributes{Mtime: 1700000100, FileMode: uint32(os.ModeDir | 0755), Inode: 120},
			},
		})
		if err != nil || resp.Error != "" {
			t.Errorf("mkdir x: %v %v", err, resp)
		}
	})

	req := exclusiveCreateOfHead("a")
	req.Directory = "/ckpt/run/x"
	resp, err := a.CreateEntry(context.Background(), req)

	if err != nil || resp.Error != "" {
		t.Fatalf("CreateEntry: %v %v", err, resp)
	}
	if conflicts := store.conflicts.Load(); conflicts != 1 {
		t.Fatalf("%d commits refused, want the first attempt's", conflicts)
	}
	if inode := storedEntry(t, store, "/ckpt/run/x").Inode; inode != 120 {
		t.Fatalf("x has inode %d, want 120 as the other filer made it", inode)
	}
	storedEntry(t, store, "/ckpt/run/x/head")
	checkEvents(t, queue, "/ckpt/run/x", "/ckpt/run/x/head")
	checkNoStampInFlight(t, a, b)
}

// Directories a transactional create made are announced after the commit,
// before the entry.
func TestCreateInTransactionAnnouncesTheDirectoriesItMade(t *testing.T) {
	a, _, store, queue := twoFilersOnOneStore(t)
	req := exclusiveCreateOfHead("a")
	req.Directory = "/ckpt/run/y/z"

	resp, err := a.CreateEntry(context.Background(), req)

	if err != nil || resp.Error != "" {
		t.Fatalf("CreateEntry: %v %v", err, resp)
	}
	if !storedEntry(t, store, "/ckpt/run/y/z").IsDirectory() {
		t.Fatalf("/ckpt/run/y/z is not a directory")
	}
	checkEvents(t, queue, "/ckpt/run/y", "/ckpt/run/y/z", "/ckpt/run/y/z/head")
	checkNoStampInFlight(t, a)
}

// A create whose commit keeps being refused, or is uncertain, sends no event
// and deletes no chunks.
func TestCreateWithoutACommitAnnouncesAndDeletesNothing(t *testing.T) {
	for _, tc := range []struct {
		name    string
		refuse  func(commit int) error
		commits int
	}{
		{"refused every time", writeConflict, entryUpdateAttempts},
		{"outcome unknown", func(int) error { return errors.New("commit result undetermined") }, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, _, store, queue := twoFilersOnOneStore(t)
			base := fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
			store.entries["/ckpt/run/f"] = base
			store.refuse = tc.refuse

			resp, err := a.CreateEntry(context.Background(), flushOfF(t, base, updatedChunk))

			if err != nil || resp.Error == "" {
				t.Fatalf("CreateEntry: %v %v, want a commit error", err, resp)
			}
			if commits := store.commitCount(); commits != tc.commits {
				t.Fatalf("%d commits tried, want %d", commits, tc.commits)
			}
			checkChunk(t, store.txnRenameStore, "/ckpt/run/f", storedChunk)
			checkDeletions(t, a.filer)
			checkEvents(t, queue)
			checkNoStampInFlight(t, a)
		})
	}
}

// Claims and flushes race through two filers: one of each set is stored and
// the others refused, however they interleave.
func TestCreatesRacingThroughTwoFilersLetOneThroughEach(t *testing.T) {
	const racers = 6
	race := func(t *testing.T, a, b *FilerServer, send func(server *FilerServer, racer int) (*filer_pb.CreateEntryResponse, error), refused filer_pb.FilerError) int32 {
		t.Helper()
		var wg sync.WaitGroup
		var won atomic.Int32
		for racer := 0; racer < racers; racer++ {
			server := a
			if racer%2 == 1 {
				server = b
			}
			wg.Add(1)
			go func(racer int, server *FilerServer) {
				defer wg.Done()
				resp, err := send(server, racer)
				switch {
				case err != nil:
					t.Errorf("racer %d: %v", racer, err)
				case resp.ErrorCode == filer_pb.FilerError_OK && resp.Error == "":
					won.Add(1)
				case resp.ErrorCode != refused:
					t.Errorf("racer %d: %v %q, want OK or %v", racer, resp.ErrorCode, resp.Error, refused)
				}
			}(racer, server)
		}
		wg.Wait()
		return won.Load()
	}

	t.Run("exclusive creates", func(t *testing.T) {
		a, b, _, queue := twoFilersOnOneStore(t)
		const names = 20
		for n := 0; n < names; n++ {
			won := race(t, a, b, func(server *FilerServer, racer int) (*filer_pb.CreateEntryResponse, error) {
				req := exclusiveCreateOfHead(fmt.Sprint(racer))
				req.Entry.Name = fmt.Sprintf("head%d", n)
				return server.CreateEntry(context.Background(), req)
			}, filer_pb.FilerError_ENTRY_ALREADY_EXISTS)
			if won != 1 {
				t.Fatalf("head%d: %d claims won, want 1", n, won)
			}
		}
		if events := len(queue.snapshot()); events != names {
			t.Fatalf("%d metadata events, want one per name", events)
		}
		checkNoStampInFlight(t, a, b)
	})

	t.Run("conditional flushes", func(t *testing.T) {
		a, b, store, queue := twoFilersOnOneStore(t)
		base := fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
		store.entries["/ckpt/run/f"] = base
		won := race(t, a, b, func(server *FilerServer, racer int) (*filer_pb.CreateEntryResponse, error) {
			return server.CreateEntry(context.Background(), flushOfF(t, base, fmt.Sprintf("%d,0d%02d", 4+racer, racer)))
		}, filer_pb.FilerError_PRECONDITION_FAILED)
		if won != 1 {
			t.Fatalf("%d flushes stored, want 1", won)
		}
		if deleted := slices.Compact(slices.Sorted(slices.Values(append(queuedDeletions(a.filer), queuedDeletions(b.filer)...)))); !slices.Equal(deleted, []string{storedChunk}) {
			t.Fatalf("chunks deleted: %v, want only the replaced %s", deleted, storedChunk)
		}
		checkEvents(t, queue, "/ckpt/run/f")
		checkNoStampInFlight(t, a, b)
	})
}

// A rename into a directory it makes promotes a remote object at that
// directory's key, as a create does.
func TestRenamePromotesARemoteObjectAtTheKeyOfAParentItMakes(t *testing.T) {
	server, base, _ := remoteMountServer(t, map[string]*filer_pb.RemoteEntry{
		"/m/reports": {StorageName: "r1", RemoteSize: 10, RemoteMtime: 1700000000, RemoteETag: `"reports"`},
	})
	base.entries["/data/m/a.csv"] = newFileEntry("/data/m/a.csv", 101)

	if err := renameFile(server, "/data/m/a.csv", "/data/m/reports/a.csv"); err != nil {
		t.Fatalf("rename: %v", err)
	}

	parent, err := base.FindEntry(context.Background(), "/data/m/reports")
	if err != nil {
		t.Fatalf("the parent: %v", err)
	}
	if !parent.IsDirectory() || string(parent.Extended[s3_constants.SeaweedFSPrefixObject]) != "true" || parent.Remote.GetRemoteSize() != 10 {
		t.Fatalf("the parent is %+v, want the remote object promoted to a prefix object", parent)
	}
}

// Filers that report the capability take conditional writes of one entry side by
// side, so all their entries have to be in a store that refuses conflicts.
func TestFilerAdvertisesThatItsStoreChecksConditions(t *testing.T) {
	for _, tc := range []struct {
		name  string
		store filer.FilerStore
		other string // a path with a store of its own
		want  bool
	}{
		{name: "store that refuses conflicts", store: newVersionedTxnStore(), want: true},
		{name: "store that does not", store: newRenameTestStore()},
		{name: "path with a store of its own", store: newVersionedTxnStore(), other: "/other/"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stores := filer.NewFilerStoreWrapper(tc.store)
			if tc.other != "" {
				stores.AddPathSpecificStore(tc.other, "other", newRenameTestStore())
			}
			fs := newCheckWithMasterFilerServer()
			fs.filer.Store = stores
			resp, err := fs.GetFilerConfiguration(context.Background(), &filer_pb.GetFilerConfigurationRequest{})
			if err != nil {
				t.Fatalf("GetFilerConfiguration: %v", err)
			}
			if got := slices.Contains(resp.GetCapabilities(), filer_pb.CapabilityStoreChecksConditions); got != tc.want {
				t.Fatalf("capabilities %v have %q: %v, want %v", resp.GetCapabilities(), filer_pb.CapabilityStoreChecksConditions, got, tc.want)
			}
		})
	}
}
