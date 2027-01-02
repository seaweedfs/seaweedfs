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

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// Two filers can both take themselves for the owner of an object's lock_key
// while their rings disagree, and both pass a conditional write's check, or
// read the entry a patch merges into, under their own path lock. These tests
// commit the other filer's write between this filer's lookup and its own.

// onRequestTxnStore is versionedTxnStore the way PostgreSQL runs a transaction
// at REPEATABLE READ, and only for one that asks: such a transaction fails its
// write of a path another writer changed after it began, at the write, and
// every call after that. Of two that both wrote a path before either
// committed, the second to commit fails at the commit; PostgreSQL has the
// second to write wait for the first and fails it at the write instead. Other
// transactions refuse nothing.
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
	if txn := onRequestTxnOf(ctx); txn != nil {
		for _, p := range written {
			if s.versions[p] != txn.began[p] {
				clear(txnWrites(ctx))
				s.conflicts.Add(1)
				return fmt.Errorf("%w: could not serialize access due to concurrent update of %s", filer.ErrTransactionConflict, p)
			}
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

// A single PUT or DELETE of lock_key under the request's condition, or a single
// PATCH_EXTENDED of it, runs in a store transaction; every other transaction is
// applied as before.
func TestWhichObjectTransactionsRunInAStoreTransaction(t *testing.T) {
	put := func(name string) *filer_pb.ObjectMutation {
		return &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PUT, Directory: "/ckpt/run", Entry: &filer_pb.Entry{
			Name:       name,
			Attributes: &filer_pb.FuseAttributes{Mtime: 1700000100, FileMode: 0644, FileSize: 4},
			Chunks:     []*filer_pb.FileChunk{written(updatedChunk, 2)},
		}}
	}
	del := func(name string) *filer_pb.ObjectMutation {
		return &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_DELETE, Directory: "/ckpt/run", Name: name}
	}
	patch := func(name string) *filer_pb.ObjectMutation {
		return &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: "/ckpt/run", Name: name, SetExtended: map[string][]byte{"tag": []byte("a")}}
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
		{"conditional DELETE", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/f", Condition: notExists, Mutations: []*filer_pb.ObjectMutation{del("f")}}, 1},
		{"conditional DELETE carrying an entry", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/f", Condition: notExists, Mutations: []*filer_pb.ObjectMutation{
			{Type: filer_pb.ObjectMutation_DELETE, Directory: "/ckpt/run", Name: "f", Entry: put("f").Entry},
		}}, 1},
		{"unconditional DELETE", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/f", Mutations: []*filer_pb.ObjectMutation{del("f")}}, 0},
		{"DELETE of another entry", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/g", Condition: notExists, Mutations: []*filer_pb.ObjectMutation{del("f")}}, 0},
		{"DELETE under its own condition", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/f", Condition: notExists, Mutations: []*filer_pb.ObjectMutation{
			func() *filer_pb.ObjectMutation { m := del("f"); m.Condition = notExists; return m }(),
		}}, 1},
		{"DELETE under its own condition alone", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/f", Mutations: []*filer_pb.ObjectMutation{
			func() *filer_pb.ObjectMutation { m := del("f"); m.Condition = notExists; return m }(),
		}}, 0},
		{"DELETE under its own condition on another entry", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/f", Condition: notExists, Mutations: []*filer_pb.ObjectMutation{
			func() *filer_pb.ObjectMutation {
				m := del("f")
				m.Condition, m.ConditionKey = exists, "/ckpt/run"
				return m
			}(),
		}}, 0},
		{"DELETE removing its empty parent", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/f", Condition: notExists, Mutations: []*filer_pb.ObjectMutation{
			func() *filer_pb.ObjectMutation { m := del("f"); m.RemoveEmptyParent = true; return m }(),
		}}, 0},
		{"DELETE of a multipart upload", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/f", Condition: notExists, Mutations: []*filer_pb.ObjectMutation{
			func() *filer_pb.ObjectMutation {
				m := del("f")
				m.IsRecursive, m.MultipartParts = true, []string{"1.part"}
				return m
			}(),
		}}, 0},
		{"DELETE of a directory", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run", Condition: exists, Mutations: []*filer_pb.ObjectMutation{
			{Type: filer_pb.ObjectMutation_DELETE, Directory: "/ckpt", Name: "run"},
		}}, 0},
		{"DELETE with a condition with an alternative key", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/f", ConditionAltKey: "/ckpt/run/f.versions", Condition: notExists, Mutations: []*filer_pb.ObjectMutation{del("f")}}, 0},
		{"unconditional PATCH", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/f", Mutations: []*filer_pb.ObjectMutation{patch("f")}}, 1},
		{"conditional PATCH", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/f", Condition: notExists, Mutations: []*filer_pb.ObjectMutation{patch("f")}}, 1},
		{"PATCH with a condition on another entry", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/f", ConditionKey: "/ckpt/run", Condition: exists, Mutations: []*filer_pb.ObjectMutation{patch("f")}}, 0},
		{"PATCH of another entry", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/g", Mutations: []*filer_pb.ObjectMutation{patch("f")}}, 0},
		{"PATCH under its own condition", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/f", Mutations: []*filer_pb.ObjectMutation{
			func() *filer_pb.ObjectMutation { m := patch("f"); m.Condition = notExists; return m }(),
		}}, 1},
		{"PATCH under its own condition on another entry", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/f", Mutations: []*filer_pb.ObjectMutation{
			func() *filer_pb.ObjectMutation {
				m := patch("f")
				m.Condition, m.ConditionKey = exists, "/ckpt/run"
				return m
			}(),
		}}, 0},
		{"PATCH and DELETE", &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/run/f", Condition: notExists, Mutations: []*filer_pb.ObjectMutation{patch("f"), del("f")}}, 0},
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

// deleteOfF is a DELETE of /ckpt/run/f as one ObjectTransaction that holds only
// while condition does, as the S3 gateway sends a conditional DeleteObject.
func deleteOfF(requestId string, condition *filer_pb.WriteCondition_Clause) *filer_pb.ObjectTransactionRequest {
	return &filer_pb.ObjectTransactionRequest{
		LockKey:   "/ckpt/run/f",
		RequestId: requestId,
		Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{condition}},
		Mutations: []*filer_pb.ObjectMutation{{Type: filer_pb.ObjectMutation_DELETE, Directory: "/ckpt/run", Name: "f", IsDeleteData: true}},
	}
}

// patchOfF is a PATCH_EXTENDED of /ckpt/run/f setting key to value, as one
// ObjectTransaction that holds only while condition does when there is one, as
// the S3 gateway patches a bucket's configuration.
func patchOfF(requestId string, condition *filer_pb.WriteCondition_Clause, key, value string) *filer_pb.ObjectTransactionRequest {
	req := &filer_pb.ObjectTransactionRequest{
		LockKey:   "/ckpt/run/f",
		RequestId: requestId,
		Mutations: []*filer_pb.ObjectMutation{{
			Type:        filer_pb.ObjectMutation_PATCH_EXTENDED,
			Directory:   "/ckpt/run",
			Name:        "f",
			SetExtended: map[string][]byte{key: []byte(value)},
		}},
	}
	if condition != nil {
		req.Condition = &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{condition}}
	}
	return req
}

func ifExists() *filer_pb.WriteCondition_Clause {
	return &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_EXISTS}
}

// checkExtended compares the extended attributes stored on p.
func checkExtended(t *testing.T, store *versionedTxnStore, p string, want map[string]string) {
	t.Helper()
	got := map[string]string{}
	for k, v := range storedEntry(t, store, p).Extended {
		got[k] = string(v)
	}
	if !maps.Equal(got, want) {
		t.Fatalf("%s has extended attributes %v, want %v", p, got, want)
	}
}

// A conditional DELETE of an object through one filer while a conditional PUT
// of it commits through another: the DELETE fails its condition instead of
// deleting what the PUT wrote, wherever the PUT lands between its lookups.
func TestConditionalDeleteKeepsWhatAnotherFilerPutMeanwhile(t *testing.T) {
	for _, stores := range conflictStores {
		for _, tc := range []struct {
			name      string
			nth       int32 // the lookup of f by the deleting filer after which the PUT commits
			conflicts int32 // writes or commits the store refuses
		}{
			{"after the check before the transaction", 1, 0},
			{"after the lookup in the transaction", 2, 1},
			{"after the delete's own lookup", 3, 1},
		} {
			t.Run(stores.name+"/"+tc.name, func(t *testing.T) {
				a, b, store, queue := stores.filers(t)
				base := fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
				store.entries["/ckpt/run/f"] = base
				var bResp *filer_pb.ObjectTransactionResponse
				var bErr error
				meanwhile(store, "/ckpt/run/f", tc.nth, func() {
					bResp, bErr = b.ObjectTransaction(context.Background(), putOfF("b", ifEntryEqual(base), otherChunk))
				})

				aResp, aErr := a.ObjectTransaction(context.Background(), deleteOfF("a", ifEntryEqual(base)))

				checkApplied(t, bResp, bErr)
				checkRefusedCondition(t, aResp, aErr)
				if conflicts := store.conflicts.Load(); conflicts != tc.conflicts {
					t.Fatalf("the store refused %d writes or commits, want %d", conflicts, tc.conflicts)
				}
				checkChunk(t, store.txnRenameStore, "/ckpt/run/f", otherChunk)
				checkDeletions(t, a.filer)
				checkDeletions(t, b.filer, storedChunk)
				checkEvents(t, queue, "/ckpt/run/f")
				checkNoStampInFlight(t, a, b)
			})
		}
	}
}

// A DELETE with a condition of its own beside the request's, as the S3 gateway
// deletes a null version under Object Lock: what another filer commits meanwhile
// is kept, and the answer tells which of the two conditions failed.
func TestDeleteUnderItsOwnConditionKeepsWhatAnotherFilerPutMeanwhile(t *testing.T) {
	notHeld := &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_EXTENDED_NOT_EQUAL, ExtKey: "hold", ExtValue: "ON"}
	for _, stores := range conflictStores {
		for _, held := range []bool{false, true} {
			for nth := int32(1); nth <= 3; nth++ {
				t.Run(fmt.Sprintf("%s/held=%v/after lookup %d", stores.name, held, nth), func(t *testing.T) {
					a, b, store, queue := stores.filers(t)
					base := fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
					store.entries["/ckpt/run/f"] = base
					put := putOfF("b", ifEntryEqual(base), otherChunk)
					if held {
						put.Mutations[0].Entry.Extended = map[string][]byte{"hold": []byte("ON")}
					}
					var bResp *filer_pb.ObjectTransactionResponse
					var bErr error
					meanwhile(store, "/ckpt/run/f", nth, func() {
						bResp, bErr = b.ObjectTransaction(context.Background(), put)
					})
					req := deleteOfF("a", notHeld)
					req.Mutations[0].Condition = &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{ifEntryEqual(base)}}

					aResp, aErr := a.ObjectTransaction(context.Background(), req)

					checkApplied(t, bResp, bErr)
					if held {
						checkRefusedCondition(t, aResp, aErr)
					} else if aErr != nil || aResp.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED || aResp.FailedMutation == nil {
						t.Fatalf("ObjectTransaction: %v (%v), want the delete's own condition failed", aErr, aResp)
					}
					checkChunk(t, store.txnRenameStore, "/ckpt/run/f", otherChunk)
					checkDeletions(t, a.filer)
					checkEvents(t, queue, "/ckpt/run/f")
					checkNoStampInFlight(t, a, b)
				})
			}
		}
	}
}

// Two conditional DELETEs of one object through two filers: one deletes it, the
// other fails its condition, as it does when it comes second on one filer.
func TestConditionalObjectDeletesThroughTwoFilersLetOneThrough(t *testing.T) {
	for _, stores := range conflictStores {
		for _, tc := range []struct {
			nth       int32 // the lookup of f by a after which b deletes it
			conflicts int32
		}{
			{1, 0}, // before a's transaction
			{2, 0}, // after a's transaction read f; the delete's own lookup misses it
			{3, 1}, // after the delete's own lookup
		} {
			t.Run(fmt.Sprintf("%s/after lookup %d", stores.name, tc.nth), func(t *testing.T) {
				a, b, store, queue := stores.filers(t)
				base := fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
				store.entries["/ckpt/run/f"] = base
				var bResp *filer_pb.ObjectTransactionResponse
				var bErr error
				meanwhile(store, "/ckpt/run/f", tc.nth, func() {
					bResp, bErr = b.ObjectTransaction(context.Background(), deleteOfF("b", ifEntryEqual(base)))
				})

				aResp, aErr := a.ObjectTransaction(context.Background(), deleteOfF("a", ifEntryEqual(base)))

				checkApplied(t, bResp, bErr)
				checkRefusedCondition(t, aResp, aErr)
				if conflicts := store.conflicts.Load(); conflicts != tc.conflicts {
					t.Fatalf("the store refused %d writes or commits, want %d", conflicts, tc.conflicts)
				}
				checkNotStored(t, store, "/ckpt/run/f")
				checkEvents(t, queue, "/ckpt/run/f")
				checkDeletions(t, a.filer)
				checkDeletions(t, b.filer, storedChunk)
				checkNoStampInFlight(t, a, b)
			})
		}
	}
}

// A DELETE held to a condition that holds on nothing as well, when another
// filer deleted the file meanwhile, finds nothing left to delete: it answers
// as applied and announces no second delete.
func TestConditionalObjectDeleteOfAFileDeletedMeanwhileAnnouncesNothing(t *testing.T) {
	unmodified := &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_UNMODIFIED_SINCE, UnixTime: 1800000000}
	for _, stores := range conflictStores {
		for _, tc := range []struct {
			nth       int32 // the lookup of f by a after which b deletes it
			conflicts int32
		}{{1, 0}, {2, 0}, {3, 1}} {
			t.Run(fmt.Sprintf("%s/after lookup %d", stores.name, tc.nth), func(t *testing.T) {
				a, b, store, queue := stores.filers(t)
				store.entries["/ckpt/run/f"] = fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
				var bResp *filer_pb.ObjectTransactionResponse
				var bErr error
				meanwhile(store, "/ckpt/run/f", tc.nth, func() {
					bResp, bErr = b.ObjectTransaction(context.Background(), deleteOfF("b", unmodified))
				})

				aResp, aErr := a.ObjectTransaction(context.Background(), deleteOfF("a", unmodified))

				checkApplied(t, bResp, bErr)
				checkApplied(t, aResp, aErr)
				if conflicts := store.conflicts.Load(); conflicts != tc.conflicts {
					t.Fatalf("the store refused %d writes or commits, want %d", conflicts, tc.conflicts)
				}
				checkNotStored(t, store, "/ckpt/run/f")
				checkEvents(t, queue, "/ckpt/run/f")
				checkDeletions(t, a.filer)
				checkDeletions(t, b.filer, storedChunk)
			})
		}
	}
}

// A DELETE held to a condition that holds on nothing as well, of a file whose
// S3 expiry ran out after the check, removes the expired file and announces
// its deletion, as outside a store transaction.
func TestConditionalObjectDeleteOfAFileExpiredMeanwhileRemovesIt(t *testing.T) {
	unmodified := &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_UNMODIFIED_SINCE, UnixTime: 1800000000}
	for _, stores := range conflictStores {
		t.Run(stores.name, func(t *testing.T) {
			a, _, store, queue := stores.filers(t)
			store.entries["/ckpt/run/f"] = fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
			meanwhile(store, "/ckpt/run/f", 1, func() {
				expired := fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
				expired.TtlSec = 1
				expired.Extended = map[string][]byte{s3_constants.SeaweedFSExpiresS3: []byte("true")}
				if err := store.InsertEntry(context.Background(), expired); err != nil {
					t.Error(err)
				}
			})

			resp, err := a.ObjectTransaction(context.Background(), deleteOfF("a", unmodified))

			checkApplied(t, resp, err)
			checkNotStored(t, store, "/ckpt/run/f")
			checkEvents(t, queue, "/ckpt/run/f")
			checkDeletions(t, a.filer)
			checkNoStampInFlight(t, a)
		})
	}
}

// Two patches of one entry through two filers, each setting a key of its own:
// the second to commit is merged into what the first stored instead of
// reverting it, or fails its condition when that no longer holds.
func TestPatchesThroughTwoFilersMergeOrFailTheirCondition(t *testing.T) {
	for _, stores := range conflictStores {
		for _, tc := range []struct {
			name      string
			condition func(base *filer.Entry) *filer_pb.WriteCondition_Clause
			nth       int32 // the lookup of f by a after which b's patch commits
			conflicts int32
			merged    bool
		}{
			{"without a condition", func(*filer.Entry) *filer_pb.WriteCondition_Clause { return nil }, 1, 1, true},
			{"while f exists, after the check", func(*filer.Entry) *filer_pb.WriteCondition_Clause { return ifExists() }, 1, 0, true},
			{"while f exists, after the lookup in the transaction", func(*filer.Entry) *filer_pb.WriteCondition_Clause { return ifExists() }, 2, 1, true},
			{"while f is unchanged, after the check", ifEntryEqual, 1, 0, false},
			{"while f is unchanged, after the lookup in the transaction", ifEntryEqual, 2, 1, false},
		} {
			t.Run(stores.name+"/"+tc.name, func(t *testing.T) {
				a, b, store, queue := stores.filers(t)
				base := fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
				store.entries["/ckpt/run/f"] = base
				condition := tc.condition(base)
				var bResp *filer_pb.ObjectTransactionResponse
				var bErr error
				meanwhile(store, "/ckpt/run/f", tc.nth, func() {
					bResp, bErr = b.ObjectTransaction(context.Background(), patchOfF("b", condition, "b", "2"))
				})

				aResp, aErr := a.ObjectTransaction(context.Background(), patchOfF("a", condition, "a", "1"))

				checkApplied(t, bResp, bErr)
				events := []string{"/ckpt/run/f"}
				if tc.merged {
					checkApplied(t, aResp, aErr)
					checkExtended(t, store, "/ckpt/run/f", map[string]string{"a": "1", "b": "2"})
					events = append(events, "/ckpt/run/f")
				} else {
					checkRefusedCondition(t, aResp, aErr)
					checkExtended(t, store, "/ckpt/run/f", map[string]string{"b": "2"})
				}
				if conflicts := store.conflicts.Load(); conflicts != tc.conflicts {
					t.Fatalf("the store refused %d writes or commits, want %d", conflicts, tc.conflicts)
				}
				checkChunk(t, store.txnRenameStore, "/ckpt/run/f", storedChunk)
				checkEvents(t, queue, events...)
				checkDeletions(t, a.filer)
				checkDeletions(t, b.filer)
				checkNoStampInFlight(t, a, b)
			})
		}
	}
}

// xattrCreateOfF sets key on /ckpt/run/f while f is inode 101 and has no such
// attribute, as a mount sends XATTR_CREATE.
func xattrCreateOfF(requestId, key, value string) *filer_pb.ObjectTransactionRequest {
	req := patchOfF(requestId, &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_INODE, Inode: 101}, key, value)
	req.Mutations[0].Condition = &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
		{Kind: filer_pb.WriteCondition_IF_EXTENDED_NOT_EXISTS, ExtKey: key},
	}}
	return req
}

// An attribute created through one filer while another filer writes the file
// keeps the chunks of that write.
func TestAttributeCreateKeepsWhatAnotherFilerWroteMeanwhile(t *testing.T) {
	for _, stores := range conflictStores {
		for _, nth := range []int32{1, 2, 3} {
			t.Run(fmt.Sprintf("%s/after lookup %d", stores.name, nth), func(t *testing.T) {
				a, b, store, _ := stores.filers(t)
				store.entries["/ckpt/run/f"] = fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
				want := storedChunk
				meanwhile(store, "/ckpt/run/f", nth, func() {
					want = otherChunk
					written := fileEntryWithChunk("/ckpt/run/f", 101, otherChunk)
					if err := store.InsertEntry(context.Background(), written); err != nil {
						t.Error(err)
					}
				})

				resp, err := a.ObjectTransaction(context.Background(), xattrCreateOfF("a", "k", "a"))

				checkApplied(t, resp, err)
				checkChunk(t, store.txnRenameStore, "/ckpt/run/f", want)
				checkExtended(t, store, "/ckpt/run/f", map[string]string{"k": "a"})
				checkNoStampInFlight(t, a, b)
			})
		}
	}
}

// Two creates of one attribute through two filers: the second fails the
// condition of its mutation, not the one on the file.
func TestAttributeCreatesThroughTwoFilersLetOneThrough(t *testing.T) {
	for _, stores := range conflictStores {
		for _, nth := range []int32{1, 2} {
			t.Run(fmt.Sprintf("%s/after lookup %d", stores.name, nth), func(t *testing.T) {
				a, b, store, queue := stores.filers(t)
				store.entries["/ckpt/run/f"] = fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
				var bResp *filer_pb.ObjectTransactionResponse
				var bErr error
				meanwhile(store, "/ckpt/run/f", nth, func() {
					bResp, bErr = b.ObjectTransaction(context.Background(), xattrCreateOfF("b", "k", "b"))
				})

				aResp, aErr := a.ObjectTransaction(context.Background(), xattrCreateOfF("a", "k", "a"))

				checkApplied(t, bResp, bErr)
				if aErr != nil || aResp.GetErrorCode() != filer_pb.FilerError_PRECONDITION_FAILED || aResp.FailedMutation == nil || aResp.GetFailedMutation() != 0 {
					t.Fatalf("ObjectTransaction: %v (%v), want the condition of mutation 0 failed", aErr, aResp)
				}
				checkExtended(t, store, "/ckpt/run/f", map[string]string{"k": "b"})
				checkEvents(t, queue, "/ckpt/run/f")
				checkNoStampInFlight(t, a, b)
			})
		}
	}
}

// A patch of nothing there patches nothing, as outside a store transaction:
// no entry is made and nothing is announced.
func TestObjectPatchOfNothingThereIsNothingToPatch(t *testing.T) {
	for _, stores := range conflictStores {
		for _, condition := range []*filer_pb.WriteCondition_Clause{nil, {Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}} {
			t.Run(fmt.Sprintf("%s/%v", stores.name, condition.GetKind()), func(t *testing.T) {
				a, _, store, queue := stores.filers(t)

				resp, err := a.ObjectTransaction(context.Background(), patchOfF("a", condition, "tag", "a"))

				checkApplied(t, resp, err)
				if commits := store.commitCount(); commits != 1 {
					t.Fatalf("%d store transactions committed, want 1", commits)
				}
				checkNotStored(t, store, "/ckpt/run/f")
				checkEvents(t, queue)
				checkNoStampInFlight(t, a)
			})
		}
	}
}

// A patch whose entry another filer deleted after the patch read it runs
// again, finds nothing to patch and announces nothing: the patch its refused
// attempt made is not the one stored.
func TestObjectPatchOfAnEntryDeletedMeanwhileAnnouncesNothing(t *testing.T) {
	for _, stores := range conflictStores {
		t.Run(stores.name, func(t *testing.T) {
			a, b, store, queue := stores.filers(t)
			store.entries["/ckpt/run/f"] = fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
			meanwhile(store, "/ckpt/run/f", 1, func() {
				if resp, err := b.ObjectTransaction(context.Background(), deleteOfF("b", ifExists())); err != nil || resp.Error != "" {
					t.Errorf("b's delete: %v %v", err, resp)
				}
			})

			resp, err := a.ObjectTransaction(context.Background(), patchOfF("a", nil, "tag", "a"))

			checkApplied(t, resp, err)
			if conflicts := store.conflicts.Load(); conflicts != 1 {
				t.Fatalf("the store refused %d writes or commits, want 1", conflicts)
			}
			checkNotStored(t, store, "/ckpt/run/f")
			checkEvents(t, queue, "/ckpt/run/f")
			if event := queue.snapshot()[0].notification; event.OldEntry == nil || event.NewEntry != nil {
				t.Fatalf("the event is %v, want b's delete", event)
			}
			checkNoStampInFlight(t, a, b)
		})
	}
}

// Conditional PUTs, DELETEs and patches of one object race through two
// filers, each held to the entry all of them read: one of them goes through.
func TestConditionalObjectWritesRacingThroughTwoFilersLetOneThrough(t *testing.T) {
	for _, stores := range conflictStores {
		for round := 0; round < 10; round++ {
			t.Run(fmt.Sprintf("%s/%d", stores.name, round), func(t *testing.T) {
				a, b, store, queue := stores.filers(t)
				base := fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
				store.entries["/ckpt/run/f"] = base
				store.findDelay = time.Millisecond // lets the racers' checks and writes interleave
				var won atomic.Int32
				var wg sync.WaitGroup
				for racer := 0; racer < 6; racer++ {
					wg.Add(1)
					go func(racer int, server *FilerServer) {
						defer wg.Done()
						id := fmt.Sprint(racer)
						req := patchOfF(id, ifEntryEqual(base), "racer", id)
						switch racer % 3 {
						case 0:
							req = putOfF(id, ifEntryEqual(base), otherChunk)
						case 1:
							req = deleteOfF(id, ifEntryEqual(base))
						}
						resp, err := server.ObjectTransaction(context.Background(), req)
						switch {
						case err == nil && resp.Error == "":
							won.Add(1)
						case err == nil && resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED && resp.FailedMutation == nil:
						default:
							t.Errorf("racer %d: %v %v", racer, err, resp)
						}
					}(racer, []*FilerServer{a, b}[racer%2])
				}
				wg.Wait()
				if n := won.Load(); n != 1 {
					t.Fatalf("%d writes went through, want 1", n)
				}
				checkEvents(t, queue, "/ckpt/run/f")
				checkNoStampInFlight(t, a, b)
			})
		}
	}
}

// A DELETE or patch whose commit has an unknown outcome may have been stored,
// so it fails its mutation and a retry of the request replays that; one the
// store refused every time stored nothing and answers an error that a retry
// runs again.
func TestObjectDeleteOrPatchWithoutACommit(t *testing.T) {
	for _, write := range []struct {
		name    string
		req     func() *filer_pb.ObjectTransactionRequest
		applied func(t *testing.T, store *versionedTxnStore) bool
		events  int
	}{
		{"DELETE", func() *filer_pb.ObjectTransactionRequest { return deleteOfF("a", ifExists()) }, func(t *testing.T, store *versionedTxnStore) bool {
			store.mu.Lock()
			defer store.mu.Unlock()
			_, stored := store.entries["/ckpt/run/f"]
			return !stored
		}, 1},
		{"PATCH", func() *filer_pb.ObjectTransactionRequest { return patchOfF("a", nil, "tag", "a") }, func(t *testing.T, store *versionedTxnStore) bool {
			return string(storedEntry(t, store, "/ckpt/run/f").Extended["tag"]) == "a"
		}, 1},
	} {
		t.Run(write.name+"/outcome unknown", func(t *testing.T) {
			a, _, store, queue := twoFilersOnOneStore(t)
			store.entries["/ckpt/run/f"] = fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
			store.refuse = func(int) error { return errors.New("commit result undetermined") }

			resp, err := a.ObjectTransaction(context.Background(), write.req())

			if err != nil || resp.Error == "" || resp.FailedMutation == nil || *resp.FailedMutation != 0 {
				t.Fatalf("ObjectTransaction: %v %v, want mutation 0 failed", err, resp)
			}
			checkDeletions(t, a.filer)
			checkEvents(t, queue)
			checkNoStampInFlight(t, a)

			store.refuse = nil
			replayed, err := a.ObjectTransaction(context.Background(), write.req())

			if err != nil || replayed.Error != resp.Error || replayed.FailedMutation == nil || *replayed.FailedMutation != 0 {
				t.Fatalf("retry: %v %v, want the recorded failure %q", err, replayed, resp.Error)
			}
			if commits := store.commitCount(); commits != 1 {
				t.Fatalf("%d commits tried, want only the first", commits)
			}
			if write.applied(t, store) {
				t.Fatal("the retry applied the request again")
			}
		})
		for _, refusal := range []struct {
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
			t.Run(write.name+"/"+refusal.name, func(t *testing.T) {
				a, store, queue, refuse := refusal.filers(t)
				store.entries["/ckpt/run/f"] = fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
				refuse(true)

				resp, err := a.ObjectTransaction(context.Background(), write.req())

				if err == nil {
					t.Fatalf("ObjectTransaction answered %v, want an error", resp)
				}
				if commits := store.commitCount(); commits != refusal.commits {
					t.Fatalf("%d commits tried, want %d", commits, refusal.commits)
				}
				if write.applied(t, store) {
					t.Fatal("the request was applied")
				}
				checkDeletions(t, a.filer)
				checkEvents(t, queue)
				checkNoStampInFlight(t, a)

				refuse(false)
				resp, err = a.ObjectTransaction(context.Background(), write.req())

				checkApplied(t, resp, err)
				if !write.applied(t, store) {
					t.Fatal("the retry was not applied")
				}
				if events := len(queue.snapshot()); events != write.events {
					t.Fatalf("%d events, want %d", events, write.events)
				}
			})
		}
	}
}

// A directory or a remote-backed file that took the place of the file a DELETE
// checked decides nothing: the request answers an error, and run again it
// deletes what is there outside a store transaction, as a DELETE of it does.
func TestConditionalObjectDeleteOfAFileADirectoryReplacedRunsAgain(t *testing.T) {
	for _, tc := range []struct {
		name  string
		entry *filer_pb.Entry
	}{
		{"a directory", &filer_pb.Entry{Name: "f", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: 1700000100, FileMode: uint32(os.ModeDir | 0755)}}},
		{"a remote-backed file", &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{Mtime: 1700000100, FileMode: 0644, FileSize: 10},
			RemoteEntry: &filer_pb.RemoteEntry{StorageName: "r1", RemoteSize: 10, RemoteMtime: 1700000000}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b, store, _ := twoFilersOnOneStore(t)
			store.entries["/ckpt/run/f"] = fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
			meanwhile(store, "/ckpt/run/f", 1, func() {
				if resp, err := b.ObjectTransaction(context.Background(), deleteOfF("b", ifExists())); err != nil || resp.Error != "" {
					t.Errorf("b's delete: %v %v", err, resp)
				}
				if resp, err := b.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{Directory: "/ckpt/run", Entry: tc.entry}); err != nil || resp.Error != "" {
					t.Errorf("b's create: %v %v", err, resp)
				}
			})

			resp, err := a.ObjectTransaction(context.Background(), deleteOfF("a", ifExists()))

			if err == nil {
				t.Fatalf("ObjectTransaction answered %v, want an error", resp)
			}
			if stored := storedEntry(t, store, "/ckpt/run/f"); stored.IsDirectory() != tc.entry.IsDirectory || (stored.Remote == nil) != (tc.entry.RemoteEntry == nil) {
				t.Fatalf("f is %+v, not what b made", stored)
			}
			checkDeletions(t, a.filer)
			commits := store.commitCount()

			store.afterFind = nil
			resp, err = a.ObjectTransaction(context.Background(), deleteOfF("a", ifExists()))

			checkApplied(t, resp, err)
			checkNotStored(t, store, "/ckpt/run/f")
			if more := store.commitCount() - commits; more != 0 {
				t.Fatalf("%d more store transactions, want none", more)
			}
		})
	}
}

// A DELETE or patch under a remote mount keeps its path: the delete deletes the
// remote object, which a refused commit would not bring back, and the patch's
// lookup imports a remote entry the store does not hold yet. So does a DELETE
// of a remote-backed file outside a mount, which deletes the remote object once
// a mount covers it again. So does a DELETE of a local file under a mount, one
// not on the remote yet: the delete notes the path for lazy remote reads to
// skip, which a refused commit would not take back.
func TestObjectDeleteOrPatchUnderARemoteMountKeepsItsPath(t *testing.T) {
	for _, tc := range []struct {
		name  string
		m     *filer_pb.ObjectMutation
		call  string
		local bool
	}{
		{"DELETE", &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_DELETE, Directory: "/data/m", Name: "obj.csv", IsDeleteData: true}, "delete origin/m/obj.csv", false},
		{"PATCH", &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: "/data/m", Name: "obj.csv", SetExtended: map[string][]byte{"tag": []byte("a")}}, "", false},
		{"DELETE of a remote-backed file outside a mount", &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_DELETE, Directory: "/data", Name: "obj.csv", IsDeleteData: true}, "", false},
		{"DELETE of a local file under a mount", &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_DELETE, Directory: "/data/m", Name: "new.csv", IsDeleteData: true}, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, base, client := remoteMountServer(t, nil)
			p := util.NewFullPath(tc.m.Directory, tc.m.Name)
			entry := remoteOnlyRenameEntry(string(p), 170)
			if tc.local {
				entry = fileEntryWithChunk(string(p), 170, storedChunk)
			}
			base.entries[string(p)] = entry

			resp, err := server.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
				LockKey:   string(p),
				Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{ifExists()}},
				Mutations: []*filer_pb.ObjectMutation{tc.m},
			})

			checkApplied(t, resp, err)
			if commits := client.store.commitCount(); commits != 0 {
				t.Fatalf("%d store transactions, want none", commits)
			}
			if tc.call != "" && !slices.Contains(client.recorded(), tc.call) {
				t.Fatalf("remote calls %v, want %q", client.recorded(), tc.call)
			}
			if tc.local {
				base.mu.Lock()
				_, stored := base.entries[string(p)]
				base.mu.Unlock()
				if stored {
					t.Fatalf("%s is still stored", p)
				}
				if slices.Contains(client.recorded(), "delete origin/m/new.csv") {
					t.Fatalf("remote calls %v, want no remote delete", client.recorded())
				}
			}
		})
	}
}

// keepingDeleteOf is a DELETE of entry that keeps its remote object, as one
// ObjectTransaction that holds only while entry is still what is stored, as
// remote.cache and remote.meta.sync send.
func keepingDeleteOf(entry *filer.Entry) *filer_pb.ObjectTransactionRequest {
	dir, name := entry.FullPath.DirAndName()
	return &filer_pb.ObjectTransactionRequest{
		LockKey:   string(entry.FullPath),
		Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{ifEntryEqual(entry)}},
		Mutations: []*filer_pb.ObjectMutation{{Type: filer_pb.ObjectMutation_DELETE, Directory: dir, Name: name, IsDeleteData: true, KeepRemoteObject: true}},
	}
}

// statRecordingRemoteClient records its stats among the calls.
type statRecordingRemoteClient struct {
	*renameRemoteClient
}

func (c statRecordingRemoteClient) StatFile(loc *remote_pb.RemoteStorageLocation) (*filer_pb.RemoteEntry, error) {
	c.record("stat " + loc.Bucket + loc.Path)
	return c.renameRemoteClient.StatFile(loc)
}

// twoFilersOnARemoteMount are two filers on one store, both with /data/m
// mounted on r1 through client.
func twoFilersOnARemoteMount(t *testing.T, filers func(t *testing.T) (a, b *FilerServer, store *versionedTxnStore, queue *captureQueue)) (a, b *FilerServer, store *versionedTxnStore, queue *captureQueue, client *renameRemoteClient) {
	t.Helper()
	a, b, store, queue = filers(t)
	client = &renameRemoteClient{}
	mountTestRemote(t, a.filer, store.renameTestStore, statRecordingRemoteClient{client})
	mountTestRemote(t, b.filer, store.renameTestStore, statRecordingRemoteClient{client})
	return a, b, store, queue, client
}

// A DELETE that keeps the remote object calls no remote, so under a remote
// mount, or of a remote-backed file, it runs in a store transaction like any
// other conditional DELETE, and its event still tells filer.remote.sync to
// leave the remote object alone.
func TestObjectDeleteKeepingTheRemoteObjectRunsInAStoreTransaction(t *testing.T) {
	cached := func(p string) *filer.Entry {
		entry := fileEntryWithChunk(p, 101, storedChunk)
		entry.Remote = &filer_pb.RemoteEntry{StorageName: "r1", RemoteSize: 4, RemoteMtime: 1700000000}
		return entry
	}
	for _, tc := range []struct {
		name      string
		entry     *filer.Entry
		deletions []string
	}{
		{"a cached file under a mount", cached("/data/m/f"), []string{storedChunk}},
		{"a remote-only file under a mount", remoteOnlyRenameEntry("/data/m/f", 101), nil},
		{"a local file under a mount", fileEntryWithChunk("/data/m/f", 101, storedChunk), []string{storedChunk}},
		{"a remote-backed file outside a mount", cached("/ckpt/run/f"), []string{storedChunk}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, _, store, queue, client := twoFilersOnARemoteMount(t, twoFilersOnOneStore)
			store.entries[string(tc.entry.FullPath)] = tc.entry

			resp, err := a.ObjectTransaction(context.Background(), keepingDeleteOf(tc.entry))

			checkApplied(t, resp, err)
			if commits := store.commitCount(); commits != 1 {
				t.Fatalf("%d store transactions committed, want 1", commits)
			}
			checkNotStored(t, store, string(tc.entry.FullPath))
			checkDeletions(t, a.filer, tc.deletions...)
			checkEvents(t, queue, string(tc.entry.FullPath))
			if old := queue.snapshot()[0].notification.GetOldEntry(); !filer.IsMetadataOnlyDelete(old) {
				t.Fatalf("the delete event's entry %v is not marked metadata-only", old)
			}
			if calls := client.recorded(); len(calls) != 0 {
				t.Fatalf("remote calls %v, want none", calls)
			}
			checkNoStampInFlight(t, a)
		})
	}
}

// A conditional DELETE keeping the remote object of a cached file under a
// remote mount through one filer while a plain write of the file commits
// through another: the DELETE fails its condition instead of deleting what was
// written, wherever the write lands between its lookups. A file the other filer
// deletes meanwhile, keeping the remote object too, is not looked for on the
// remote inside the transaction.
func TestConditionalDeleteKeepingTheRemoteObjectKeepsWhatAnotherFilerWroteMeanwhile(t *testing.T) {
	for _, stores := range conflictStores {
		for _, tc := range []struct {
			name      string
			nth       int32 // the lookup of f by the deleting filer after which the other filer's write commits
			deletes   bool  // the other filer deletes f instead of writing it
			conflicts int32 // writes or commits the store refuses
		}{
			{"write after the check before the transaction", 1, false, 0},
			{"write after the lookup in the transaction", 2, false, 1},
			{"write after the delete's own lookup", 3, false, 1},
			{"delete after the lookup in the transaction", 2, true, 0},
		} {
			t.Run(stores.name+"/"+tc.name, func(t *testing.T) {
				a, b, store, queue, client := twoFilersOnARemoteMount(t, stores.filers)
				cached := fileEntryWithChunk("/data/m/f", 101, storedChunk)
				cached.Remote = &filer_pb.RemoteEntry{StorageName: "r1", RemoteSize: 4, RemoteMtime: 1700000000}
				store.entries["/data/m/f"] = cached
				meanwhile(store, "/data/m/f", tc.nth, func() {
					if tc.deletes {
						resp, err := b.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: "/data/m", Name: "f", IsDeleteData: true, KeepRemoteObject: true})
						if err != nil || resp.Error != "" {
							t.Errorf("b's delete: %v %v", err, resp)
						}
						return
					}
					resp, err := b.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{Directory: "/data/m", Entry: &filer_pb.Entry{
						Name:       "f",
						Attributes: &filer_pb.FuseAttributes{Mtime: 1700000100, FileMode: 0644, FileSize: 4},
						Chunks:     []*filer_pb.FileChunk{written(otherChunk, 2)},
					}})
					if err != nil || resp.Error != "" {
						t.Errorf("b's write: %v %v", err, resp)
					}
				})

				resp, err := a.ObjectTransaction(context.Background(), keepingDeleteOf(cached))

				checkRefusedCondition(t, resp, err)
				if conflicts := store.conflicts.Load(); conflicts != tc.conflicts {
					t.Fatalf("the store refused %d writes or commits, want %d", conflicts, tc.conflicts)
				}
				if tc.deletes {
					checkNotStored(t, store, "/data/m/f")
				} else {
					checkChunk(t, store.txnRenameStore, "/data/m/f", otherChunk)
				}
				checkDeletions(t, a.filer)
				checkEvents(t, queue, "/data/m/f")
				if calls := client.recorded(); len(calls) != 0 {
					t.Fatalf("remote calls %v, want none", calls)
				}
				checkNoStampInFlight(t, a, b)
			})
		}
	}
}

// A DELETE or patch in a store transaction is announced as one applied outside
// it: the same events, the same chunks deleted, the same entries left.
func TestObjectDeleteOrPatchInTransactionIsAnnouncedAsBefore(t *testing.T) {
	hardLinked := func(t *testing.T, store *txnRenameStore) {
		store.entries["/dir"] = newDirectoryEntry("/dir", 100)
		hardLinkedTarget(t, store.renameTestStore, 2)
	}
	plain := func(t *testing.T, store *txnRenameStore) {
		entry := fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
		entry.Extended = map[string][]byte{"keep": []byte("1"), "drop": []byte("2")}
		entry.Content = []byte("old")
		store.entries["/ckpt/run/f"] = entry
	}
	deleteOf := func(dir, name string, edit func(*filer_pb.ObjectTransactionRequest)) *filer_pb.ObjectTransactionRequest {
		req := &filer_pb.ObjectTransactionRequest{
			LockKey:   string(util.NewFullPath(dir, name)),
			Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{ifExists()}},
			Mutations: []*filer_pb.ObjectMutation{{Type: filer_pb.ObjectMutation_DELETE, Directory: dir, Name: name, IsDeleteData: true}},
		}
		if edit != nil {
			edit(req)
		}
		return req
	}
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, store *txnRenameStore)
		req   *filer_pb.ObjectTransactionRequest
	}{
		{"DELETE with its data", plain, deleteOf("/ckpt/run", "f", nil)},
		{"DELETE of the metadata", plain, deleteOf("/ckpt/run", "f", func(req *filer_pb.ObjectTransactionRequest) {
			req.Mutations[0].IsDeleteData = false
		})},
		{"DELETE keeping the remote object, from another cluster", plain, deleteOf("/ckpt/run", "f", func(req *filer_pb.ObjectTransactionRequest) {
			req.Mutations[0].KeepRemoteObject = true
			req.IsFromOtherCluster, req.Signatures = true, []int32{42}
		})},
		{"DELETE of one name of a hard-linked file", hardLinked, deleteOf("/dir", "dst.txt", nil)},
		{"PATCH", plain, &filer_pb.ObjectTransactionRequest{
			LockKey:    "/ckpt/run/f",
			Signatures: []int32{42},
			Mutations: []*filer_pb.ObjectMutation{{
				Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: "/ckpt/run", Name: "f",
				SetExtended: map[string][]byte{"new": []byte("3")}, DeleteExtended: []string{"drop"}, SetContent: true, Content: []byte("content"),
			}},
		}},
		{"PATCH of an expired S3 object", func(t *testing.T, store *txnRenameStore) {
			entry := fileEntryWithChunk("/ckpt/run/f", 101, storedChunk)
			entry.TtlSec = 1
			entry.Extended = map[string][]byte{s3_constants.SeaweedFSExpiresS3: []byte("true")}
			store.entries["/ckpt/run/f"] = entry
		}, &filer_pb.ObjectTransactionRequest{
			LockKey: "/ckpt/run/f",
			Mutations: []*filer_pb.ObjectMutation{{
				Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: "/ckpt/run", Name: "f",
				SetExtended: map[string][]byte{"new": []byte("3")},
			}},
		}},
		{"PATCH of a directory, as of a bucket's configuration", func(t *testing.T, store *txnRenameStore) {
			bucket := newDirectoryEntry("/ckpt/run/b", 120)
			bucket.Extended = map[string][]byte{"versioning": []byte("Enabled")}
			store.entries["/ckpt/run/b"] = bucket
		}, &filer_pb.ObjectTransactionRequest{
			LockKey:   "/ckpt/run/b",
			Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{ifExists()}},
			Mutations: []*filer_pb.ObjectMutation{{
				Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: "/ckpt/run", Name: "b",
				SetExtended: map[string][]byte{"policy": []byte("{}")}, SetContent: true, Content: []byte("tags"),
			}},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			type outcome struct {
				resp      *filer_pb.ObjectTransactionResponse
				events    []capturedEvent
				deletions []string
				entries   map[string]*filer.Entry
				commits   int
			}
			queue := &captureQueue{}
			swapNotificationQueue(t, queue)
			apply := func(refusing bool) outcome {
				store := newTxnRenameStore()
				store.entries["/ckpt/run"] = newDirectoryEntry("/ckpt/run", 110)
				tc.setup(t, store)
				var filerStore filer.FilerStore = store
				if refusing {
					filerStore = conflictRefusingStore{store}
				}
				server := &FilerServer{filer: newRenameTestFiler(t, filerStore), option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}
				resp, err := server.ObjectTransaction(context.Background(), proto.Clone(tc.req).(*filer_pb.ObjectTransactionRequest))
				checkApplied(t, resp, err)
				checkNoStampInFlight(t, server)
				events := queue.snapshot()
				queue.mu.Lock()
				queue.events = nil
				queue.mu.Unlock()
				for _, event := range events {
					for _, entry := range []*filer_pb.Entry{event.notification.GetOldEntry(), event.notification.GetNewEntry()} {
						if entry != nil {
							entry.CommitTsNs = 0
						}
					}
				}
				store.mu.Lock()
				entries := maps.Clone(store.entries)
				store.mu.Unlock()
				return outcome{resp, events, queuedDeletions(server.filer), entries, store.commitCount()}
			}

			before, inTransaction := apply(false), apply(true)

			removals := 0
			if tc.name == "PATCH of an expired S3 object" {
				removals = 1 // the object goes in a transaction of its own
			}
			if before.commits != removals || inTransaction.commits != removals+1 {
				t.Fatalf("%d and %d store transactions, want %d and one more", before.commits, inTransaction.commits, removals)
			}
			if before.resp.LogTsNs == 0 || inTransaction.resp.LogTsNs == 0 {
				t.Fatalf("answered with log stamps %d and %d, want both set", before.resp.LogTsNs, inTransaction.resp.LogTsNs)
			}
			if len(before.events) != len(inTransaction.events) {
				t.Fatalf("%d events, want %d as before", len(inTransaction.events), len(before.events))
			}
			for i := range before.events {
				if before.events[i].key != inTransaction.events[i].key || !proto.Equal(before.events[i].notification, inTransaction.events[i].notification) {
					t.Fatalf("event %d is %v, want %v as before", i, inTransaction.events[i].notification, before.events[i].notification)
				}
			}
			if !slices.Equal(before.deletions, inTransaction.deletions) {
				t.Fatalf("chunks deleted %v, want %v as before", inTransaction.deletions, before.deletions)
			}
			if !maps.EqualFunc(before.entries, inTransaction.entries, func(x, y *filer.Entry) bool {
				x, y = x.ShallowClone(), y.ShallowClone()
				x.CommitTsNs, y.CommitTsNs = 0, 0
				return proto.Equal(x.ToProtoEntry(), y.ToProtoEntry())
			}) {
				t.Fatalf("entries %v, want %v as before", inTransaction.entries, before.entries)
			}
		})
	}
}
