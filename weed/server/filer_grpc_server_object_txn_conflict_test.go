package weed_server

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// Two filers can both take themselves for the owner of an object's lock_key
// while their rings disagree, and both pass a conditional PUT's check under
// their own path lock. These tests commit the other filer's PUT between this
// filer's lookup and its write.

// onRequestTxnStore is versionedTxnStore the way PostgreSQL runs a transaction
// at REPEATABLE READ, and only for one that asks: such a transaction fails its
// write of a path another writer changed after it began, at the write, and
// every call after that. Other transactions refuse nothing.
type onRequestTxnStore struct {
	*versionedTxnStore
	asked       atomic.Int32 // transactions begun that asked to refuse conflicts
	refuseWrite bool         // refuse every write of a transaction that asked
}

// onRequestTxn is a transaction that asked: the versions it began at, and
// whether a write of it was refused.
type onRequestTxn struct {
	began   map[util.FullPath]uint64
	aborted atomic.Bool
}

type onRequestTxnKey struct{}

var errAbortedTxn = errors.New("current transaction is aborted, commands ignored until end of transaction block")

func onRequestTxnOf(ctx context.Context) *onRequestTxn {
	txn, _ := ctx.Value(onRequestTxnKey{}).(*onRequestTxn)
	return txn
}

// RefusesConflictingCommits hides versionedTxnStore's: this store refuses
// nothing unless asked.
func (s *onRequestTxnStore) RefusesConflictingCommits() bool { return false }

func (s *onRequestTxnStore) RefusesConflictsOnRequest() bool { return true }

func (s *onRequestTxnStore) BeginTransaction(ctx context.Context) (context.Context, error) {
	ctx, err := s.txnRenameStore.BeginTransaction(ctx)
	if err != nil || !filer.ConflictsRefused(ctx) {
		return ctx, err
	}
	s.asked.Add(1)
	s.commitMu.Lock()
	began := maps.Clone(s.versions)
	s.commitMu.Unlock()
	return context.WithValue(ctx, onRequestTxnKey{}, &onRequestTxn{began: began}), nil
}

func (s *onRequestTxnStore) CommitTransaction(ctx context.Context) error {
	if txn := onRequestTxnOf(ctx); txn != nil && txn.aborted.Load() {
		clear(txnWrites(ctx))
		return fmt.Errorf("%w: the database refused a write of the transaction", filer.ErrTransactionConflict)
	}
	written := slices.Collect(maps.Keys(txnWrites(ctx)))
	s.commitMu.Lock()
	defer s.commitMu.Unlock()
	if err := s.txnRenameStore.CommitTransaction(ctx); err != nil {
		return err
	}
	for _, p := range written {
		s.versions[p]++
	}
	return nil
}

// refusal fails a write of p by a transaction that asked, once another writer
// changed p after the transaction began.
func (s *onRequestTxnStore) refusal(ctx context.Context, p util.FullPath) error {
	txn := onRequestTxnOf(ctx)
	if txn == nil {
		return nil
	}
	if txn.aborted.Load() {
		return errAbortedTxn
	}
	s.commitMu.Lock()
	defer s.commitMu.Unlock()
	if s.versions[p] == txn.began[p] && !s.refuseWrite {
		return nil
	}
	txn.aborted.Store(true)
	s.conflicts.Add(1)
	return fmt.Errorf("%w: could not serialize access due to concurrent update of %s", filer.ErrTransactionConflict, p)
}

func (s *onRequestTxnStore) FindEntry(ctx context.Context, p util.FullPath) (*filer.Entry, error) {
	if txn := onRequestTxnOf(ctx); txn != nil && txn.aborted.Load() {
		return nil, errAbortedTxn
	}
	return s.versionedTxnStore.FindEntry(ctx, p)
}

func (s *onRequestTxnStore) InsertEntry(ctx context.Context, entry *filer.Entry) error {
	if err := s.refusal(ctx, entry.FullPath); err != nil {
		return err
	}
	return s.versionedTxnStore.InsertEntry(ctx, entry)
}

func (s *onRequestTxnStore) UpdateEntry(ctx context.Context, entry *filer.Entry) error {
	return s.InsertEntry(ctx, entry)
}

func (s *onRequestTxnStore) DeleteEntry(ctx context.Context, p util.FullPath) error {
	if err := s.refusal(ctx, p); err != nil {
		return err
	}
	return s.versionedTxnStore.DeleteEntry(ctx, p)
}

// twoFilersOnRequest builds two filer servers on one onRequestTxnStore holding
// /ckpt/run.
func twoFilersOnRequest(t *testing.T) (a, b *FilerServer, store *onRequestTxnStore, queue *captureQueue) {
	t.Helper()
	store = &onRequestTxnStore{versionedTxnStore: newVersionedTxnStore()}
	store.entries["/ckpt/run"] = newDirectoryEntry("/ckpt/run", 110)
	queue = &captureQueue{}
	swapNotificationQueue(t, queue)
	server := func() *FilerServer {
		return &FilerServer{filer: newRenameTestFiler(t, store), option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}
	}
	return server(), server(), store, queue
}

// conflictStores are the two ways a store decides between the filers: TiKV
// refuses the commit, PostgreSQL the write, and that only when asked.
var conflictStores = []struct {
	name   string
	filers func(t *testing.T) (a, b *FilerServer, store *versionedTxnStore, queue *captureQueue)
}{
	{"store refusing the commit", twoFilersOnOneStore},
	{"store refusing the write on request", func(t *testing.T) (*FilerServer, *FilerServer, *versionedTxnStore, *captureQueue) {
		a, b, store, queue := twoFilersOnRequest(t)
		return a, b, store.versionedTxnStore, queue
	}},
}

func ifEntryEqual(entry *filer.Entry) *filer_pb.WriteCondition_Clause {
	return &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: entry.ToProtoEntry()}
}

// putOfF is a PUT of /ckpt/run/f as one ObjectTransaction that holds only
// while condition does, as the S3 gateway sends a conditional PutObject.
func putOfF(requestId string, condition *filer_pb.WriteCondition_Clause, chunk string) *filer_pb.ObjectTransactionRequest {
	return &filer_pb.ObjectTransactionRequest{
		LockKey:   "/ckpt/run/f",
		RequestId: requestId,
		Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{condition}},
		Mutations: []*filer_pb.ObjectMutation{{
			Type:      filer_pb.ObjectMutation_PUT,
			Directory: "/ckpt/run",
			Entry: &filer_pb.Entry{
				Name:       "f",
				Attributes: &filer_pb.FuseAttributes{Mtime: 1700000100, FileMode: 0644, FileSize: 4},
				Chunks:     []*filer_pb.FileChunk{written(chunk, 2)},
			},
		}},
	}
}

// checkRefusedCondition: resp is the answer to a request whose own condition
// failed, which leaves failed_mutation unset.
func checkRefusedCondition(t *testing.T, resp *filer_pb.ObjectTransactionResponse, err error) {
	t.Helper()
	if err != nil || resp == nil {
		t.Fatalf("ObjectTransaction: %v (%v), want a failed condition", err, resp)
	}
	if resp.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED || resp.Error != "precondition failed" || resp.FailedMutation != nil {
		t.Fatalf("ObjectTransaction answered %v %q (failed mutation %v), want the request's condition failed", resp.ErrorCode, resp.Error, resp.FailedMutation)
	}
}

func checkApplied(t *testing.T, resp *filer_pb.ObjectTransactionResponse, err error) {
	t.Helper()
	if err != nil || resp == nil || resp.Error != "" || resp.ErrorCode != filer_pb.FilerError_OK {
		t.Fatalf("ObjectTransaction: %v (%v), want it applied", err, resp)
	}
}

// Two conditional PUTs of one object through two filers: the second to commit
// fails its condition instead of overwriting the first, wherever the first
// lands between the second's lookups.
func TestConditionalPutsThroughTwoFilersLetOneThrough(t *testing.T) {
	for _, stores := range conflictStores {
		for _, tc := range []struct {
			name      string
			exists    bool
			nth       int32 // the lookup of f by the first filer after which the other PUT commits
			conflicts int32 // writes or commits the store refuses
		}{
			{"over an entry, after the check before the transaction", true, 1, 0},
			{"over an entry, after the lookup in the transaction", true, 2, 1},
			{"of a new entry, after the check before the transaction", false, 1, 0},
			{"of a new entry, after the lookup in the transaction", false, 2, 0},
			{"of a new entry, after the read for an expired entry", false, 3, 1},
			{"of a new entry, after the write's own lookup", false, 4, 1},
		} {
			t.Run(stores.name+"/"+tc.name, func(t *testing.T) {
				a, b, store, queue := stores.filers(t)
				condition := &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}
				var deleted []string
				if tc.exists {
					base := fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
					store.entries["/ckpt/run/f"] = base
					condition = ifEntryEqual(base)
					deleted = []string{storedChunk}
				}
				var bResp *filer_pb.ObjectTransactionResponse
				var bErr error
				meanwhile(store, "/ckpt/run/f", tc.nth, func() {
					bResp, bErr = b.ObjectTransaction(context.Background(), putOfF("b", condition, otherChunk))
				})

				aResp, aErr := a.ObjectTransaction(context.Background(), putOfF("a", condition, updatedChunk))

				checkApplied(t, bResp, bErr)
				checkRefusedCondition(t, aResp, aErr)
				if conflicts := store.conflicts.Load(); conflicts != tc.conflicts {
					t.Fatalf("the store refused %d writes or commits, want %d", conflicts, tc.conflicts)
				}
				checkChunk(t, store.txnRenameStore, "/ckpt/run/f", otherChunk)
				checkDeletions(t, a.filer)
				checkDeletions(t, b.filer, deleted...)
				checkEvents(t, queue, "/ckpt/run/f")
				checkNoStampInFlight(t, a, b)
			})
		}
	}
}

// A conditional PUT whose condition still holds over the other filer's PUT is
// stored over it: the transaction checks the request's condition again, not
// whether the entry changed.
func TestConditionalPutHoldsWhileItsConditionHolds(t *testing.T) {
	for _, stores := range conflictStores {
		t.Run(stores.name, func(t *testing.T) {
			a, b, store, queue := stores.filers(t)
			store.entries["/ckpt/run/f"] = fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
			exists := &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_EXISTS}
			var bResp *filer_pb.ObjectTransactionResponse
			var bErr error
			meanwhile(store, "/ckpt/run/f", 2, func() {
				bResp, bErr = b.ObjectTransaction(context.Background(), putOfF("b", exists, otherChunk))
			})

			aResp, aErr := a.ObjectTransaction(context.Background(), putOfF("a", exists, updatedChunk))

			checkApplied(t, bResp, bErr)
			checkApplied(t, aResp, aErr)
			if conflicts := store.conflicts.Load(); conflicts != 1 {
				t.Fatalf("the store refused %d writes or commits, want 1", conflicts)
			}
			checkChunk(t, store.txnRenameStore, "/ckpt/run/f", updatedChunk)
			checkDeletions(t, a.filer, otherChunk)
			checkDeletions(t, b.filer, storedChunk)
			checkEvents(t, queue, "/ckpt/run/f", "/ckpt/run/f")
			checkNoStampInFlight(t, a, b)
		})
	}
}

// A condition the transaction refused is the request's outcome, replayed to a
// retry of the request as a failed check before the transaction would be.
func TestConditionRefusedInTheTransactionIsReplayed(t *testing.T) {
	for _, stores := range conflictStores {
		t.Run(stores.name, func(t *testing.T) {
			a, b, store, _ := stores.filers(t)
			base := fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
			store.entries["/ckpt/run/f"] = base
			var bResp *filer_pb.ObjectTransactionResponse
			var bErr error
			meanwhile(store, "/ckpt/run/f", 2, func() {
				bResp, bErr = b.ObjectTransaction(context.Background(), putOfF("b", ifEntryEqual(base), otherChunk))
			})
			resp, err := a.ObjectTransaction(context.Background(), putOfF("a", ifEntryEqual(base), updatedChunk))
			checkApplied(t, bResp, bErr)
			checkRefusedCondition(t, resp, err)

			// the condition would hold now
			store.afterFind = nil
			store.mu.Lock()
			store.entries["/ckpt/run/f"] = base
			store.mu.Unlock()
			resp, err = a.ObjectTransaction(context.Background(), putOfF("a", ifEntryEqual(base), updatedChunk))

			checkRefusedCondition(t, resp, err)
			checkChunk(t, store.txnRenameStore, "/ckpt/run/f", storedChunk)
		})
	}
}

// A PUT that commits nothing, because the store kept refusing it, answers an
// error that decides nothing: it sends no event, deletes no chunks, and a retry
// of the request runs it again.
func TestConditionalPutWithoutACommitIsNotRecorded(t *testing.T) {
	for _, tc := range []struct {
		name    string
		filers  func(t *testing.T) (*FilerServer, *versionedTxnStore, *captureQueue, func(refused bool))
		commits int
	}{
		{"commit refused every time", func(t *testing.T) (*FilerServer, *versionedTxnStore, *captureQueue, func(bool)) {
			a, _, store, queue := twoFilersOnOneStore(t)
			return a, store, queue, func(refused bool) {
				store.refuse = nil
				if refused {
					store.refuse = writeConflict
				}
			}
		}, entryUpdateAttempts},
		{"write refused every time", func(t *testing.T) (*FilerServer, *versionedTxnStore, *captureQueue, func(bool)) {
			a, _, store, queue := twoFilersOnRequest(t)
			return a, store.versionedTxnStore, queue, func(refused bool) { store.refuseWrite = refused }
		}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, store, queue, refuse := tc.filers(t)
			base := fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
			store.entries["/ckpt/run/f"] = base
			refuse(true)

			resp, err := a.ObjectTransaction(context.Background(), putOfF("a", ifEntryEqual(base), updatedChunk))

			if err == nil {
				t.Fatalf("ObjectTransaction answered %v, want an error", resp)
			}
			if commits := store.commitCount(); commits != tc.commits {
				t.Fatalf("%d commits tried, want %d", commits, tc.commits)
			}
			checkChunk(t, store.txnRenameStore, "/ckpt/run/f", storedChunk)
			checkDeletions(t, a.filer)
			checkEvents(t, queue)
			checkNoStampInFlight(t, a)

			refuse(false)
			resp, err = a.ObjectTransaction(context.Background(), putOfF("a", ifEntryEqual(base), updatedChunk))

			checkApplied(t, resp, err)
			checkChunk(t, store.txnRenameStore, "/ckpt/run/f", updatedChunk)
		})
	}
}

// A PUT whose commit has an unknown outcome may have been stored, so it fails
// its mutation and a retry of the request replays that rather than writing the
// PUT again over whatever replaced it since.
func TestConditionalPutWhoseCommitIsUnknownIsReplayed(t *testing.T) {
	a, _, store, queue := twoFilersOnOneStore(t)
	base := fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
	store.entries["/ckpt/run/f"] = base
	store.refuse = func(int) error { return errors.New("commit result undetermined") }
	put := func() (*filer_pb.ObjectTransactionResponse, error) {
		return a.ObjectTransaction(context.Background(), putOfF("a", &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_EXISTS}, updatedChunk))
	}

	resp, err := put()

	if err != nil || resp.Error == "" || resp.FailedMutation == nil || *resp.FailedMutation != 0 {
		t.Fatalf("ObjectTransaction: %v %v, want mutation 0 failed", err, resp)
	}
	checkDeletions(t, a.filer)
	checkEvents(t, queue)
	checkNoStampInFlight(t, a)

	store.refuse = nil
	replayed, err := put()

	if err != nil || replayed.Error != resp.Error || replayed.FailedMutation == nil || *replayed.FailedMutation != 0 {
		t.Fatalf("retry: %v %v, want the recorded failure %q", err, replayed, resp.Error)
	}
	if commits := store.commitCount(); commits != 1 {
		t.Fatalf("%d commits tried, want only the first", commits)
	}
	checkChunk(t, store.txnRenameStore, "/ckpt/run/f", storedChunk)
}

// A PUT that cannot be stored fails its mutation, as before the transaction:
// an object over a directory is answered with EXISTING_IS_DIRECTORY on
// mutation 0, which the S3 gateway retries as a prefix object.
func TestConditionalPutOverADirectoryFailsTheMutation(t *testing.T) {
	for _, stores := range conflictStores {
		t.Run(stores.name, func(t *testing.T) {
			a, _, store, queue := stores.filers(t)
			dir := newDirectoryEntry("/ckpt/run/f", 120)
			store.entries["/ckpt/run/f"] = dir

			resp, err := a.ObjectTransaction(context.Background(), putOfF("a", ifEntryEqual(dir), updatedChunk))

			if err != nil || resp.ErrorCode != filer_pb.FilerError_EXISTING_IS_DIRECTORY || resp.FailedMutation == nil || *resp.FailedMutation != 0 {
				t.Fatalf("ObjectTransaction: %v %v, want EXISTING_IS_DIRECTORY on mutation 0", err, resp)
			}
			if !storedEntry(t, store, "/ckpt/run/f").IsDirectory() {
				t.Fatal("the directory was written over")
			}
			checkEvents(t, queue)
			checkNoStampInFlight(t, a)
		})
	}
}

// Only a single PUT of lock_key under the request's condition runs in a store
// transaction; every other transaction is applied as before.
func TestObjectTransactionsOtherThanAConditionalPutOpenNoStoreTransaction(t *testing.T) {
	put := func(name string) *filer_pb.ObjectMutation {
		return &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PUT, Directory: "/ckpt/run", Entry: &filer_pb.Entry{
			Name:       name,
			Attributes: &filer_pb.FuseAttributes{Mtime: 1700000100, FileMode: 0644, FileSize: 4},
			Chunks:     []*filer_pb.FileChunk{written(updatedChunk, 2)},
		}}
	}
	notExists := &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}}}
	exists := &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_EXISTS}}}
	for _, tc := range []struct {
		name         string
		req          *filer_pb.ObjectTransactionRequest
		transactions int
	}{
		{"conditional PUT of lock_key", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/f", Condition: notExists, Mutations: []*filer_pb.ObjectMutation{put("f")}}, 1},
		{"condition_key naming lock_key", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/f", ConditionKey: "/ckpt/run/f", Condition: notExists, Mutations: []*filer_pb.ObjectMutation{put("f")}}, 1},
		{"unconditional PUT", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/f", Mutations: []*filer_pb.ObjectMutation{put("f")}}, 0},
		{"condition on another entry", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/f", ConditionKey: "/ckpt/run", Condition: exists, Mutations: []*filer_pb.ObjectMutation{put("f")}}, 0},
		{"condition with an alternative key", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/f", ConditionAltKey: "/ckpt/run/f.versions", Condition: notExists, Mutations: []*filer_pb.ObjectMutation{put("f")}}, 0},
		{"PUT of another entry", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/g", Condition: notExists, Mutations: []*filer_pb.ObjectMutation{put("f")}}, 0},
		{"two PUTs", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/f", Condition: notExists, Mutations: []*filer_pb.ObjectMutation{put("f"), put("g")}}, 0},
		{"PUT under its own condition", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/f", Condition: notExists, Mutations: []*filer_pb.ObjectMutation{
			func() *filer_pb.ObjectMutation { m := put("f"); m.Condition = notExists; return m }(),
		}}, 0},
		{"conditional DELETE", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/f", Condition: notExists, Mutations: []*filer_pb.ObjectMutation{
			{Type: filer_pb.ObjectMutation_DELETE, Directory: "/ckpt/run", Name: "f"},
		}}, 0},
		{"conditional DELETE carrying an entry", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/f", Condition: notExists, Mutations: []*filer_pb.ObjectMutation{
			{Type: filer_pb.ObjectMutation_DELETE, Directory: "/ckpt/run", Name: "f", Entry: put("f").Entry},
		}}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, _, store, _ := twoFilersOnOneStore(t)

			resp, err := a.ObjectTransaction(context.Background(), tc.req)

			checkApplied(t, resp, err)
			if transactions := store.commitCount(); transactions != tc.transactions {
				t.Fatalf("%d store transactions committed, want %d", transactions, tc.transactions)
			}
		})
	}
}

// A store that refuses conflicts only on request keeps the other writes out of
// its transactions: a routed conditional create asks for nothing.
func TestOnlyAConditionalPutAsksTheStoreToRefuseConflicts(t *testing.T) {
	a, _, store, _ := twoFilersOnRequest(t)

	create, err := a.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{
		Directory: "/ckpt/run",
		Entry:     &filer_pb.Entry{Name: "g", Attributes: &filer_pb.FuseAttributes{Mtime: 1700000100, FileMode: 0644}},
		Condition: ifNotExists(),
	})
	if err != nil || create.Error != "" {
		t.Fatalf("CreateEntry: %v %v", err, create)
	}
	if asked, commits := store.asked.Load(), store.commitCount(); asked != 0 || commits != 0 {
		t.Fatalf("the create began %d transactions that asked and committed %d, want none", asked, commits)
	}

	resp, err := a.ObjectTransaction(context.Background(), putOfF("a", &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}, updatedChunk))

	checkApplied(t, resp, err)
	if asked, commits := store.asked.Load(), store.commitCount(); asked != 1 || commits != 1 {
		t.Fatalf("the PUT began %d transactions that asked and committed %d, want 1 and 1", asked, commits)
	}
	checkChunk(t, store.txnRenameStore, "/ckpt/run/f", updatedChunk)
}

// A PUT whose new parent another filer made meanwhile runs again once the store
// refuses its own, and keeps the other filer's directory.
func TestConditionalPutRunsAgainWhenItsParentIsRefused(t *testing.T) {
	for _, stores := range conflictStores {
		t.Run(stores.name, func(t *testing.T) {
			a, b, store, queue := stores.filers(t)
			// the third lookup of x is the one CreateEntry makes right before
			// it stores x as the new entry's parent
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
			req := putOfF("a", &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}, updatedChunk)
			req.LockKey, req.Mutations[0].Directory = "/ckpt/run/x/f", "/ckpt/run/x"

			resp, err := a.ObjectTransaction(context.Background(), req)

			checkApplied(t, resp, err)
			if conflicts := store.conflicts.Load(); conflicts != 1 {
				t.Fatalf("the store refused %d writes or commits, want the first attempt's", conflicts)
			}
			if inode := storedEntry(t, store, "/ckpt/run/x").Inode; inode != 120 {
				t.Fatalf("x has inode %d, want 120 as the other filer made it", inode)
			}
			checkChunk(t, store.txnRenameStore, "/ckpt/run/x/f", updatedChunk)
			checkEvents(t, queue, "/ckpt/run/x", "/ckpt/run/x/f")
			checkNoStampInFlight(t, a, b)
		})
	}
}

// A PUT under a remote mount stats the remote before its transaction, never
// inside it, where it would hold the transaction open.
func TestConditionalPutStatsTheRemoteOnlyBeforeTheTransaction(t *testing.T) {
	for _, tc := range []struct {
		directory string
		stats     int32
	}{
		{"/data/m", 1},
		{"/data/m/newdir", 2},
	} {
		t.Run(tc.directory, func(t *testing.T) {
			server, base, client := remoteMountServer(t, nil)
			req := putOfF("a", &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}, updatedChunk)
			req.LockKey, req.Mutations[0].Directory = tc.directory+"/f", tc.directory

			resp, err := server.ObjectTransaction(context.Background(), req)

			checkApplied(t, resp, err)
			if inTxn := client.statsInTxn.Load(); inTxn != 0 {
				t.Fatalf("%d remote stats inside the transaction, want none", inTxn)
			}
			if stats := client.stats.Load(); stats != tc.stats {
				t.Fatalf("%d remote stats, want %d", stats, tc.stats)
			}
			if _, err := base.FindEntry(context.Background(), util.FullPath(tc.directory).Child("f")); err != nil {
				t.Fatalf("the stored entry: %v", err)
			}
		})
	}
}

// A long chunk list is held to the request's condition alone: unlike a create
// the filer folds, a PUT keeps none of the stored entry's manifests.
func TestLongConditionalPutIsHeldToItsConditionAlone(t *testing.T) {
	for _, stores := range conflictStores {
		t.Run(stores.name, func(t *testing.T) {
			a, _, store, queue := stores.filers(t)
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
			req := putOfF("a", &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_EXTENDED_NOT_EQUAL, ExtKey: "hold", ExtValue: "on"}, updatedChunk)
			req.Mutations[0].Entry.Chunks = nil
			for i := 0; i < filer.SmallChunkManifestBatch; i++ {
				req.Mutations[0].Entry.Chunks = append(req.Mutations[0].Entry.Chunks, &filer_pb.FileChunk{FileId: fmt.Sprintf("6,%x", 0x1000+i), Offset: int64(i) << 20, Size: 1 << 20, ModifiedTsNs: 2})
			}

			resp, err := a.ObjectTransaction(context.Background(), req)

			checkApplied(t, resp, err)
			if chunks := len(storedEntry(t, store, "/ckpt/run/f").GetChunks()); chunks != filer.SmallChunkManifestBatch {
				t.Fatalf("f has %d chunks, want the PUT's %d", chunks, filer.SmallChunkManifestBatch)
			}
			checkDeletions(t, a.filer, otherChunk)
			checkEvents(t, queue, "/ckpt/run/f")
			checkNoStampInFlight(t, a)
		})
	}
}
