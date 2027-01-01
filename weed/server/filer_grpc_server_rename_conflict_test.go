package weed_server

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// txnRenameStore keeps a transaction's writes to itself until the commit, the
// way TiKV does: no reader sees them before, a rolled back transaction leaves
// nothing behind, and refuse can turn a commit down the way an optimistic
// store does when another writer committed one of its keys meanwhile.
type txnRenameStore struct {
	*renameTestStore
	refuse  func(commit int) error // commit counts from 1; nil lets every commit through
	commits int
	begun   atomic.Int32 // transactions begun
	// refuseInsert can turn an insert down, as YDB does for a statement of a
	// transaction that another writer has overtaken
	refuseInsert func(p util.FullPath) error
	// and these a lookup and a listing
	refuseFind func(ctx context.Context, p util.FullPath) error
	refuseList func(ctx context.Context, dir util.FullPath) error

	afterWrite func() // optional: runs after each insert, update or delete in a transaction
}

type txnRenameWrites map[util.FullPath]*filer.Entry // nil: deleted

type txnRenameKey struct{}

// newTxnRenameStore starts with the directory /ckpt.
func newTxnRenameStore() *txnRenameStore {
	store := &txnRenameStore{renameTestStore: newRenameTestStore()}
	store.entries["/ckpt"] = newDirectoryEntry("/ckpt", 100)
	return store
}

// IsolatesTransactions declares what the store does, as the TiKV store does.
func (s *txnRenameStore) IsolatesTransactions() bool { return true }

func txnWrites(ctx context.Context) txnRenameWrites {
	writes, _ := ctx.Value(txnRenameKey{}).(txnRenameWrites)
	return writes
}

func (s *txnRenameStore) write(writes txnRenameWrites, p util.FullPath, entry *filer.Entry) {
	writes[p] = entry
	if s.afterWrite != nil {
		s.afterWrite()
	}
}

func (s *txnRenameStore) BeginTransaction(ctx context.Context) (context.Context, error) {
	s.begun.Add(1)
	return context.WithValue(ctx, txnRenameKey{}, txnRenameWrites{}), nil
}

func (s *txnRenameStore) CommitTransaction(ctx context.Context) error {
	writes := txnWrites(ctx)
	if writes == nil {
		return nil
	}
	s.mu.Lock()
	s.commits++
	commit := s.commits
	s.mu.Unlock()
	if s.refuse != nil {
		if err := s.refuse(commit); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for p, entry := range writes {
		if entry == nil {
			delete(s.entries, string(p))
		} else {
			s.entries[string(p)] = entry
		}
	}
	clear(writes)
	return nil
}

func (s *txnRenameStore) RollbackTransaction(ctx context.Context) error {
	clear(txnWrites(ctx))
	return nil
}

func (s *txnRenameStore) commitCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.commits
}

func (s *txnRenameStore) InsertEntry(ctx context.Context, entry *filer.Entry) error {
	if s.refuseInsert != nil {
		if err := s.refuseInsert(entry.FullPath); err != nil {
			return err
		}
	}
	if writes := txnWrites(ctx); writes != nil {
		s.write(writes, entry.FullPath, entry.ShallowClone())
		return nil
	}
	return s.renameTestStore.InsertEntry(ctx, entry)
}

func (s *txnRenameStore) UpdateEntry(ctx context.Context, entry *filer.Entry) error {
	return s.InsertEntry(ctx, entry)
}

func (s *txnRenameStore) DeleteEntry(ctx context.Context, p util.FullPath) error {
	if writes := txnWrites(ctx); writes != nil {
		s.write(writes, p, nil)
		return nil
	}
	return s.renameTestStore.DeleteEntry(ctx, p)
}

func (s *txnRenameStore) FindEntry(ctx context.Context, p util.FullPath) (*filer.Entry, error) {
	if s.refuseFind != nil {
		if err := s.refuseFind(ctx, p); err != nil {
			return nil, err
		}
	}
	if entry, found := txnWrites(ctx)[p]; found {
		if entry == nil {
			return nil, filer_pb.ErrNotFound
		}
		return entry.ShallowClone(), nil
	}
	return s.renameTestStore.FindEntry(ctx, p)
}

func (s *txnRenameStore) ListDirectoryEntries(ctx context.Context, dirPath util.FullPath, startFileName string, includeStartFile bool, limit int64, eachEntryFunc filer.ListEachEntryFunc) (string, error) {
	return s.ListDirectoryPrefixedEntries(ctx, dirPath, startFileName, includeStartFile, limit, "", eachEntryFunc)
}

// ListDirectoryPrefixedEntries lists what the transaction sees: the store as
// committed, with the transaction's own writes over it.
func (s *txnRenameStore) ListDirectoryPrefixedEntries(ctx context.Context, dirPath util.FullPath, startFileName string, includeStartFile bool, limit int64, prefix string, eachEntryFunc filer.ListEachEntryFunc) (string, error) {
	if s.refuseList != nil {
		if err := s.refuseList(ctx, dirPath); err != nil {
			return "", err
		}
	}
	visible := map[util.FullPath]*filer.Entry{}
	s.mu.Lock()
	for p, entry := range s.entries {
		visible[util.FullPath(p)] = entry
	}
	s.mu.Unlock()
	if s.afterList != nil {
		s.afterList(dirPath)
	}
	for p, entry := range txnWrites(ctx) {
		if entry == nil {
			delete(visible, p)
		} else {
			visible[p] = entry
		}
	}
	var names []string
	children := map[string]*filer.Entry{}
	for p, entry := range visible {
		if parent, name := p.DirAndName(); parent == string(dirPath) && p != dirPath && strings.HasPrefix(name, prefix) {
			names = append(names, name)
			children[name] = entry
		}
	}
	sort.Strings(names)
	lastFileName, count := "", int64(0)
	for _, name := range names {
		if startFileName != "" && (name < startFileName || name == startFileName && !includeStartFile) {
			continue
		}
		lastFileName = name
		more, err := eachEntryFunc(children[name].ShallowClone())
		if err != nil || !more {
			return lastFileName, err
		}
		if count++; limit > 0 && count >= limit {
			break
		}
	}
	return lastFileName, nil
}

// commitStampedStream records each response with the number of commits the
// store had made when it was sent.
type commitStampedStream struct {
	grpc.ServerStream
	store *txnRenameStore
	sent  []*filer_pb.StreamRenameEntryResponse
	at    []int
}

func (s *commitStampedStream) Context() context.Context { return context.Background() }
func (s *commitStampedStream) Send(resp *filer_pb.StreamRenameEntryResponse) error {
	s.sent = append(s.sent, resp)
	s.at = append(s.at, s.store.commitCount())
	return nil
}

func writeConflict(commit int) error {
	return fmt.Errorf("%w: write conflict { start_ts:%d conflict_ts:%d reason:Optimistic }", filer.ErrTransactionConflict, commit, commit+27)
}

// flushedWhileRenaming refuses the first commit the way TiKV does when a
// writer commits the file being renamed after the rename's transaction began,
// and stores what that writer wrote: weed mount publishing the file the
// application is renaming over its target (safetensors, torch.save).
func flushedWhileRenaming(store *txnRenameStore, p string, flushed *filer.Entry) {
	store.refuse = func(commit int) error {
		if commit > 1 {
			return nil
		}
		store.mu.Lock()
		store.entries[p] = flushed
		store.mu.Unlock()
		return writeConflict(commit)
	}
}

func chunkIds(entry *filer.Entry) []string {
	var ids []string
	for _, chunk := range entry.GetChunks() {
		ids = append(ids, chunk.GetFileIdString())
	}
	return ids
}

func checkRenamedFile(t *testing.T, store *txnRenameStore, src, dst string, wantChunk string) {
	t.Helper()
	if _, err := store.renameTestStore.FindEntry(context.Background(), util.FullPath(src)); !errors.Is(err, filer_pb.ErrNotFound) {
		t.Fatalf("%s after the rename: %v, want gone", src, err)
	}
	moved, err := store.renameTestStore.FindEntry(context.Background(), util.FullPath(dst))
	if err != nil {
		t.Fatalf("%s after the rename: %v", dst, err)
	}
	if ids := chunkIds(moved); len(ids) != 1 || ids[0] != wantChunk {
		t.Fatalf("%s chunks = %v, want [%s]: the rename must move what the concurrent writer stored", dst, ids, wantChunk)
	}
}

// A writer that commits the file while the rename's transaction runs makes
// TiKV refuse the rename's commit. The rename runs again, moves what the
// writer stored, and its client hears of it once, after the commit.
func TestStreamRenameRunsAgainAfterConcurrentWrite(t *testing.T) {
	store := newTxnRenameStore()
	store.entries["/ckpt/.tmpTdjXVI"] = fileEntryWithChunk("/ckpt/.tmpTdjXVI", 101, "1,0a01")
	flushedWhileRenaming(store, "/ckpt/.tmpTdjXVI", fileEntryWithChunk("/ckpt/.tmpTdjXVI", 101, "2,0b02"))
	queue := &captureQueue{}
	swapNotificationQueue(t, queue)
	server := &FilerServer{filer: newRenameTestFiler(t, store), entryLockTable: util.NewLockTable[util.FullPath]()}
	stream := &commitStampedStream{store: store}

	if err := server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
		OldDirectory: "/ckpt", OldName: ".tmpTdjXVI", NewDirectory: "/ckpt", NewName: "ema.safetensors.tmp",
	}, stream); err != nil {
		t.Fatalf("StreamRenameEntry: %v, want the rename to run again after the conflict", err)
	}

	if got := store.commitCount(); got != 2 {
		t.Fatalf("commits = %d, want 2", got)
	}
	checkRenamedFile(t, store, "/ckpt/.tmpTdjXVI", "/ckpt/ema.safetensors.tmp", "2,0b02")
	if len(stream.sent) != 2 {
		t.Fatalf("client got %d responses, want the committed run's 2", len(stream.sent))
	}
	for i, commits := range stream.at {
		if commits != 2 {
			t.Fatalf("response %d went out after %d commits, want only after the rename committed", i, commits)
		}
	}
	if ids := stream.sent[0].EventNotification.GetNewEntry().GetChunks(); len(ids) != 1 || ids[0].GetFileIdString() != "2,0b02" {
		t.Fatalf("client's new entry chunks = %v, want the concurrent writer's", ids)
	}
	if events := queue.snapshot(); len(events) != 1 || events[0].notification.GetNewEntry().GetName() != "ema.safetensors.tmp" {
		t.Fatalf("metadata events = %+v, want the one committed rename", events)
	}
}

func TestAtomicRenameRunsAgainAfterConcurrentWrite(t *testing.T) {
	store := newTxnRenameStore()
	store.entries["/ckpt/.tmpTdjXVI"] = fileEntryWithChunk("/ckpt/.tmpTdjXVI", 101, "1,0a01")
	flushedWhileRenaming(store, "/ckpt/.tmpTdjXVI", fileEntryWithChunk("/ckpt/.tmpTdjXVI", 101, "2,0b02"))
	queue := &captureQueue{}
	swapNotificationQueue(t, queue)
	server := &FilerServer{filer: newRenameTestFiler(t, store), entryLockTable: util.NewLockTable[util.FullPath]()}

	if _, err := server.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: "/ckpt", OldName: ".tmpTdjXVI", NewDirectory: "/ckpt", NewName: "ema.safetensors.tmp",
	}); err != nil {
		t.Fatalf("AtomicRenameEntry: %v, want the rename to run again after the conflict", err)
	}
	if got := store.commitCount(); got != 2 {
		t.Fatalf("commits = %d, want 2", got)
	}
	checkRenamedFile(t, store, "/ckpt/.tmpTdjXVI", "/ckpt/ema.safetensors.tmp", "2,0b02")
	if events := queue.snapshot(); len(events) != 1 {
		t.Fatalf("metadata events = %d, want the one committed rename", len(events))
	}
}

// weed mount saves the times of a directory a second after a file was made in
// it. One below a directory being renamed, a checkpoint just written, makes
// TiKV refuse the rename's commit like a write to a renamed file does: the
// rename runs again, and its client hears of it once, after the commit.
func TestRenameOfDirectoryRunsAgainAfterConcurrentWrite(t *testing.T) {
	for _, streamed := range []bool{true, false} {
		t.Run(map[bool]string{true: "stream", false: "atomic"}[streamed], func(t *testing.T) {
			store := newTxnRenameStore()
			store.entries["/ckpt/tmp"] = newDirectoryEntry("/ckpt/tmp", 101)
			store.entries["/ckpt/tmp/model"] = newDirectoryEntry("/ckpt/tmp/model", 102)
			store.entries["/ckpt/tmp/model/w0"] = fileEntryWithChunk("/ckpt/tmp/model/w0", 103, "1,0a01")
			saved := newDirectoryEntry("/ckpt/tmp/model", 102)
			saved.Mtime = saved.Mtime.Add(time.Minute)
			flushedWhileRenaming(store, "/ckpt/tmp/model", saved)
			queue := &captureQueue{}
			swapNotificationQueue(t, queue)
			server := &FilerServer{filer: newRenameTestFiler(t, store), entryLockTable: util.NewLockTable[util.FullPath]()}
			stream := &commitStampedStream{store: store}

			var err error
			if streamed {
				err = server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
					OldDirectory: "/ckpt", OldName: "tmp", NewDirectory: "/ckpt", NewName: "step-1",
				}, stream)
			} else {
				_, err = server.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{
					OldDirectory: "/ckpt", OldName: "tmp", NewDirectory: "/ckpt", NewName: "step-1",
				})
			}
			if err != nil {
				t.Fatalf("rename: %v, want it to run again after the conflict", err)
			}
			if got := store.commitCount(); got != 2 {
				t.Fatalf("commits = %d, want 2", got)
			}
			checkRenamedFile(t, store, "/ckpt/tmp/model/w0", "/ckpt/step-1/model/w0", "1,0a01")
			moved, err := store.renameTestStore.FindEntry(context.Background(), "/ckpt/step-1/model")
			if err != nil || !moved.Mtime.Equal(saved.Mtime) {
				t.Fatalf("/ckpt/step-1/model = %+v, %v, want the times saved meanwhile", moved, err)
			}
			if events := queue.snapshot(); len(events) != 3 {
				t.Fatalf("metadata events = %d, want one for each of the 3 entries moved", len(events))
			}
			if !streamed {
				return
			}
			if len(stream.sent) != 6 {
				t.Fatalf("client got %d responses, want the committed run's 6", len(stream.sent))
			}
			for i, commits := range stream.at {
				if commits != 2 {
					t.Fatalf("response %d went out after %d commits, want only after the rename committed", i, commits)
				}
			}
		})
	}
}

// The same conflict reported by a statement inside the transaction, not by its
// commit: the rename runs again as well, wherever the statement is.
func TestRenameRunsAgainAfterAStatementRefusedForAConflict(t *testing.T) {
	// refuseOnce turns down the first call, at p and in a transaction, for which
	// when holds
	refuseOnce := func(refused *bool, p util.FullPath, when func(ctx context.Context) bool) func(context.Context, util.FullPath) error {
		return func(ctx context.Context, at util.FullPath) error {
			if *refused || at != p || txnWrites(ctx) == nil || when != nil && !when(ctx) {
				return nil
			}
			*refused = true
			return writeConflict(1)
		}
	}
	// the old directory is listed once to move what is in it, and again to
	// delete it
	moved := func(ctx context.Context) bool {
		entry, found := txnWrites(ctx)["/ckpt/tmp/w0"]
		return found && entry == nil
	}
	for _, tc := range []struct {
		name       string
		keepTarget bool // the rename must not replace a target
		refuse     func(store *txnRenameStore, refused *bool)
	}{
		{name: "insert", refuse: func(store *txnRenameStore, refused *bool) {
			insert := refuseOnce(refused, "/ckpt/step-1/w0", nil)
			store.refuseInsert = func(p util.FullPath) error {
				// refuseInsert is only asked inside the rename's transaction
				return insert(context.WithValue(context.Background(), txnRenameKey{}, txnRenameWrites{}), p)
			}
		}},
		{name: "lookup of the source", refuse: func(store *txnRenameStore, refused *bool) {
			store.refuseFind = refuseOnce(refused, "/ckpt/tmp", nil)
		}},
		{name: "lookup of the target", keepTarget: true, refuse: func(store *txnRenameStore, refused *bool) {
			store.refuseFind = refuseOnce(refused, "/ckpt/step-1", nil)
		}},
		{name: "listing of the old directory", refuse: func(store *txnRenameStore, refused *bool) {
			store.refuseList = refuseOnce(refused, "/ckpt/tmp", moved)
		}},
	} {
		for _, streamed := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, stream %v", tc.name, streamed), func(t *testing.T) {
				store := newTxnRenameStore()
				store.entries["/ckpt/tmp"] = newDirectoryEntry("/ckpt/tmp", 101)
				store.entries["/ckpt/tmp/w0"] = fileEntryWithChunk("/ckpt/tmp/w0", 102, "1,0a01")
				refused := false
				tc.refuse(store, &refused)
				queue := &captureQueue{}
				swapNotificationQueue(t, queue)
				server := &FilerServer{filer: newRenameTestFiler(t, store), entryLockTable: util.NewLockTable[util.FullPath]()}
				stream := &commitStampedStream{store: store}

				var err error
				if streamed {
					err = server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
						OldDirectory: "/ckpt", OldName: "tmp", NewDirectory: "/ckpt", NewName: "step-1", FailIfTargetExists: tc.keepTarget,
					}, stream)
				} else {
					_, err = server.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{
						OldDirectory: "/ckpt", OldName: "tmp", NewDirectory: "/ckpt", NewName: "step-1", FailIfTargetExists: tc.keepTarget,
					})
				}
				if err != nil {
					t.Fatalf("rename: %v, want it to run again after the conflict", err)
				}
				if !refused || store.begun.Load() != 2 {
					t.Fatalf("refused %v, transactions = %d, want 2", refused, store.begun.Load())
				}
				store.refuseFind, store.refuseList = nil, nil
				checkRenamedFile(t, store, "/ckpt/tmp/w0", "/ckpt/step-1/w0", "1,0a01")
				if events := queue.snapshot(); len(events) != 2 {
					t.Fatalf("metadata events = %d, want one for each of the 2 entries moved", len(events))
				}
				if streamed && len(stream.sent) != 4 {
					t.Fatalf("client got %d responses, want the committed run's 4", len(stream.sent))
				}
			})
		}
	}
}

// The store of a hard link reads the new name before it writes it, the third
// lookup of that name in a rename.
func TestRenameOfHardLinkRunsAgainAfterALookupRefusedForAConflict(t *testing.T) {
	store := newTxnRenameStore()
	file := fileEntryWithChunk("/ckpt/w0", 102, "1,0a01")
	file.HardLinkId, file.HardLinkCounter = filer.HardLinkId("hl-conflict-01"), 1
	blob, err := file.EncodeAttributesAndChunks()
	if err != nil {
		t.Fatal(err)
	}
	store.kv = map[string][]byte{string(file.HardLinkId): blob}
	store.entries["/ckpt/w0"] = file
	lookups := 0
	store.refuseFind = func(_ context.Context, p util.FullPath) error {
		if p != "/ckpt/w1" {
			return nil
		}
		if lookups++; lookups == 3 {
			return writeConflict(1)
		}
		return nil
	}
	swapNotificationQueue(t, &captureQueue{})
	server := &FilerServer{filer: newRenameTestFiler(t, store), entryLockTable: util.NewLockTable[util.FullPath]()}

	if _, err := server.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: "/ckpt", OldName: "w0", NewDirectory: "/ckpt", NewName: "w1",
	}); err != nil {
		t.Fatalf("rename: %v, want it to run again after the conflict", err)
	}
	if got := store.begun.Load(); got != 2 {
		t.Fatalf("transactions = %d, want 2", got)
	}
}

// waitedForStream notes when its client got a response without entries while
// the store committed, and after the rename's own.
type waitedForStream struct {
	commitStampedStream
	own        int
	committing chan struct{}
	heard      chan struct{}
}

func closeOnce(c chan struct{}) {
	select {
	case <-c:
	default:
		close(c)
	}
}

func (s *waitedForStream) Send(resp *filer_pb.StreamRenameEntryResponse) error {
	switch {
	case resp.EventNotification.GetOldEntry() != nil:
		s.own++
	case s.own == 0 && s.store.commitCount() == 1:
		closeOnce(s.committing)
	case s.own == 4:
		closeOnce(s.heard)
	}
	return s.commitStampedStream.Send(resp)
}

// slowQueue takes an event only once the client heard from the rename again.
type slowQueue struct {
	captureQueue
	heard chan struct{}
}

func (q *slowQueue) SendMessage(key string, message proto.Message) error {
	select {
	case <-q.heard:
	case <-time.After(10 * time.Second):
		return errors.New("the client heard nothing while the rename finished")
	}
	return q.captureQueue.SendMessage(key, message)
}

// A client gives a rename up that it hears nothing from. One that holds its
// responses, waits on its store, or takes long to finish, sends some without
// entries, which move nothing there.
func TestStreamRenameKeepsItsClientWaiting(t *testing.T) {
	defer func(d time.Duration) { renameKeepAlive = d }(renameKeepAlive)
	renameKeepAlive = time.Millisecond
	store := newTxnRenameStore()
	store.entries["/ckpt/tmp"] = newDirectoryEntry("/ckpt/tmp", 101)
	store.entries["/ckpt/tmp/w0"] = fileEntryWithChunk("/ckpt/tmp/w0", 102, "1,0a01")
	committing, heard := make(chan struct{}), make(chan struct{})
	store.refuse = func(int) error {
		select {
		case <-committing:
			return nil
		case <-time.After(10 * time.Second):
			return errors.New("the client heard nothing while the store committed")
		}
	}
	queue := &slowQueue{heard: heard}
	swapNotificationQueue(t, queue)
	server := &FilerServer{filer: newRenameTestFiler(t, store), entryLockTable: util.NewLockTable[util.FullPath]()}
	stream := &waitedForStream{commitStampedStream: commitStampedStream{store: store}, committing: committing, heard: heard}

	if err := server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
		OldDirectory: "/ckpt", OldName: "tmp", NewDirectory: "/ckpt", NewName: "step-1",
	}, stream); err != nil {
		t.Fatalf("StreamRenameEntry: %v", err)
	}
	for i, resp := range stream.sent {
		event := resp.EventNotification
		if event == nil {
			t.Fatalf("response %d has no event: older mounts read it unchecked", i)
		}
		if event.OldEntry != nil && stream.at[i] == 0 {
			t.Fatalf("response %d has entries before the commit: %+v", i, event)
		}
	}
	if stream.own != 4 {
		t.Fatalf("client got %d responses of the rename, want 4", stream.own)
	}
	if events := queue.snapshot(); len(events) != 2 {
		t.Fatalf("metadata events = %d, want 2: the client hears from the rename while it finishes", len(events))
	}
}

// slowLookupStore answers its first lookup only once the client heard from
// the rename.
type slowLookupStore struct {
	*txnRenameStore
	looked bool
	heard  chan struct{}
}

func (s *slowLookupStore) FindEntry(ctx context.Context, p util.FullPath) (*filer.Entry, error) {
	if !s.looked {
		s.looked = true
		select {
		case <-s.heard:
		case <-time.After(10 * time.Second):
			return nil, errors.New("the client heard nothing while the source was looked up")
		}
	}
	return s.txnRenameStore.FindEntry(ctx, p)
}

// heardStream notes when its client got a response without entries.
type heardStream struct {
	commitStampedStream
	heard chan struct{}
}

func (s *heardStream) Send(resp *filer_pb.StreamRenameEntryResponse) error {
	if resp.EventNotification.GetOldEntry() == nil && resp.EventNotification.GetNewEntry() == nil {
		closeOnce(s.heard)
	}
	return s.commitStampedStream.Send(resp)
}

// The source is looked up before the rename's path locks, and may take as
// long as any other store read.
func TestStreamRenameKeepsItsClientWaitingForTheSource(t *testing.T) {
	defer func(d time.Duration) { renameKeepAlive = d }(renameKeepAlive)
	renameKeepAlive = time.Millisecond
	txnStore := newTxnRenameStore()
	txnStore.entries["/ckpt/tmp"] = newDirectoryEntry("/ckpt/tmp", 101)
	heard := make(chan struct{})
	store := &slowLookupStore{txnRenameStore: txnStore, heard: heard}
	server := &FilerServer{filer: newRenameTestFiler(t, store), entryLockTable: util.NewLockTable[util.FullPath]()}
	stream := &heardStream{commitStampedStream: commitStampedStream{store: txnStore}, heard: heard}

	if err := server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
		OldDirectory: "/ckpt", OldName: "tmp", NewDirectory: "/ckpt", NewName: "step-1",
	}, stream); err != nil {
		t.Fatalf("StreamRenameEntry: %v", err)
	}
	if _, err := txnStore.FindEntry(context.Background(), "/ckpt/step-1"); err != nil {
		t.Fatalf("renamed directory: %v", err)
	}
}

// A rename the store refuses for good must not reach the client: weed mount
// applies each response as it arrives, and would hold the file under a name
// the filer never gave it.
func TestStreamRenameRefusedCommitSendsNothing(t *testing.T) {
	unavailable := func(int) error { return errors.New("region is unavailable") }
	for _, tc := range []struct {
		name        string
		source      string
		refuse      func(commit int) error
		wantCommits int
	}{
		{"other error", ".tmpA", unavailable, 1},
		{"conflicts every time", ".tmpA", writeConflict, renameAttempts},
		{"directory, other error", "tmp", unavailable, 1},
		{"directory, conflicts every time", "tmp", writeConflict, renameAttempts},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newTxnRenameStore()
			store.entries["/ckpt/.tmpA"] = fileEntryWithChunk("/ckpt/.tmpA", 101, "1,0a01")
			store.entries["/ckpt/tmp"] = newDirectoryEntry("/ckpt/tmp", 102)
			store.entries["/ckpt/tmp/w0"] = fileEntryWithChunk("/ckpt/tmp/w0", 103, "2,0b02")
			store.refuse = tc.refuse
			queue := &captureQueue{}
			swapNotificationQueue(t, queue)
			server := &FilerServer{filer: newRenameTestFiler(t, store), entryLockTable: util.NewLockTable[util.FullPath]()}
			stream := &commitStampedStream{store: store}

			err := server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
				OldDirectory: "/ckpt", OldName: tc.source, NewDirectory: "/ckpt", NewName: "ema.safetensors",
			}, stream)
			if err == nil || !strings.Contains(err.Error(), "move commit error, attempt ") {
				t.Fatalf("StreamRenameEntry = %v, want the commit error", err)
			}
			if got := store.commitCount(); got != tc.wantCommits {
				t.Fatalf("commits = %d, want %d", got, tc.wantCommits)
			}
			if len(stream.sent) != 0 {
				t.Fatalf("client got %d responses for a rename that did not happen", len(stream.sent))
			}
			if events := queue.snapshot(); len(events) != 0 {
				t.Fatalf("metadata events = %d for a rename that did not happen", len(events))
			}
			if _, err := store.renameTestStore.FindEntry(context.Background(), util.FullPath("/ckpt").Child(tc.source)); err != nil {
				t.Fatalf("source after the refused rename: %v", err)
			}
			if _, err := store.renameTestStore.FindEntry(context.Background(), "/ckpt/ema.safetensors"); !errors.Is(err, filer_pb.ErrNotFound) {
				t.Fatalf("target after the refused rename: %v, want absent", err)
			}
		})
	}
}

// A file with a remote object is not run again, nor is a directory that holds
// one: the move may have copied or deleted that object, outside the store's
// transaction.
func TestStreamRenameOfRemoteFileIsNotRunAgain(t *testing.T) {
	for _, source := range []string{"r.bin", "dir"} {
		t.Run(source, func(t *testing.T) {
			store := newTxnRenameStore()
			store.entries["/ckpt/dir"] = newDirectoryEntry("/ckpt/dir", 101)
			for i, p := range []string{"/ckpt/r.bin", "/ckpt/dir/r.bin"} {
				remote := fileEntryWithChunk(p, uint64(102+i), "1,0a01")
				remote.Remote = &filer_pb.RemoteEntry{StorageName: "s3", RemoteSize: 10, RemoteMtime: 1}
				store.entries[p] = remote
			}
			store.refuse = writeConflict
			swapNotificationQueue(t, &captureQueue{})
			server := &FilerServer{filer: newRenameTestFiler(t, store), entryLockTable: util.NewLockTable[util.FullPath]()}
			stream := &commitStampedStream{store: store}

			err := server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
				OldDirectory: "/ckpt", OldName: source, NewDirectory: "/ckpt", NewName: "s.bin",
			}, stream)
			if err == nil || !strings.Contains(err.Error(), "move commit error, attempt ") {
				t.Fatalf("StreamRenameEntry = %v, want the commit error", err)
			}
			if got := store.commitCount(); got != 1 {
				t.Fatalf("commits = %d, want 1: a remote file's rename is not run again", got)
			}
			if len(stream.sent) != 0 {
				t.Fatalf("client got %d responses for a rename that did not happen", len(stream.sent))
			}
		})
	}
}

// A store that does not declare isolating transactions keeps the responses
// going out as the entry moves, as before: one without transactions, where
// each write shows at once, and one that hands back a transaction context but
// does not say that its writes go through it.
func TestStreamRenameWithoutIsolatingTransactionsStreamsLive(t *testing.T) {
	for _, tc := range []struct {
		name     string
		strictTx bool
	}{
		{"no transactions", false},
		{"transactions not declared isolating", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newRenameTestStore()
			store.strictTx = tc.strictTx
			store.entries["/ckpt"] = newDirectoryEntry("/ckpt", 100)
			store.entries["/ckpt/.tmpL"] = fileEntryWithChunk("/ckpt/.tmpL", 101, "1,0a01")
			swapNotificationQueue(t, &captureQueue{})
			server := &FilerServer{filer: newRenameTestFiler(t, store), entryLockTable: util.NewLockTable[util.FullPath]()}
			stream := &renameLiveStream{store: store}

			if err := server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
				OldDirectory: "/ckpt", OldName: ".tmpL", NewDirectory: "/ckpt", NewName: "l.bin",
			}, stream); err != nil {
				t.Fatalf("StreamRenameEntry: %v", err)
			}
			if len(stream.sourceAt) != 2 || !stream.sourceAt[0] {
				t.Fatalf("responses saw the source as %v, want the first sent while the move was still under way", stream.sourceAt)
			}
		})
	}
}

// renameLiveStream records, for each response, whether the source entry was
// still in the store when it was sent.
type renameLiveStream struct {
	grpc.ServerStream
	store    *renameTestStore
	sourceAt []bool
}

func (s *renameLiveStream) Context() context.Context { return context.Background() }
func (s *renameLiveStream) Send(resp *filer_pb.StreamRenameEntryResponse) error {
	_, err := s.store.FindEntry(context.Background(), "/ckpt/.tmpL")
	s.sourceAt = append(s.sourceAt, err == nil)
	return nil
}

// A path-specific store's writes bypass the default store's transaction. A
// rename that writes there is not run again, also when only what is below the
// renamed directory goes there; one that stays in the default store is, as
// without the path-specific store.
func TestRenameWithPathSpecificStore(t *testing.T) {
	for _, tc := range []struct {
		name, source, newDir, newName string
		wantCommits                   int
	}{
		{"into it", ".tmpP", "/ckpt/archive", "p.bin", 1},
		{"elsewhere", ".tmpP", "/ckpt", "p.bin", 2},
		{"directory above it", "tmp", "/ckpt", "archive", 1},
		{"directory elsewhere", "tmp", "/ckpt", "step-1", 2},
	} {
		for _, stream := range []bool{true, false} {
			t.Run(tc.name+map[bool]string{true: "/stream", false: "/atomic"}[stream], func(t *testing.T) {
				store := newTxnRenameStore()
				store.entries["/ckpt/.tmpP"] = fileEntryWithChunk("/ckpt/.tmpP", 101, "1,0a01")
				store.entries["/ckpt/tmp"] = newDirectoryEntry("/ckpt/tmp", 102)
				store.entries["/ckpt/tmp/w0"] = fileEntryWithChunk("/ckpt/tmp/w0", 103, "3,0c03")
				if tc.wantCommits == 1 {
					store.refuse = writeConflict
				} else {
					flushedWhileRenaming(store, "/ckpt/.tmpP", fileEntryWithChunk("/ckpt/.tmpP", 101, "2,0b02"))
				}
				swapNotificationQueue(t, &captureQueue{})
				f := newRenameTestFiler(t, store)
				f.Store.(*filer.FilerStoreWrapper).AddPathSpecificStore("/ckpt/archive/", "archive", newRenameTestStore())
				server := &FilerServer{filer: f, entryLockTable: util.NewLockTable[util.FullPath]()}

				responses := &commitStampedStream{store: store}
				var err error
				if stream {
					err = server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
						OldDirectory: "/ckpt", OldName: tc.source, NewDirectory: tc.newDir, NewName: tc.newName,
					}, responses)
				} else {
					_, err = server.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{
						OldDirectory: "/ckpt", OldName: tc.source, NewDirectory: tc.newDir, NewName: tc.newName,
					})
				}
				if tc.wantCommits == 1 && (err == nil || !strings.Contains(err.Error(), "move commit error, attempt ")) {
					t.Fatalf("rename = %v, want the commit error", err)
				} else if tc.wantCommits == 2 && err != nil {
					t.Fatalf("rename = %v, want it run again after the conflict", err)
				}
				if got := store.commitCount(); got != tc.wantCommits {
					t.Fatalf("commits = %d, want %d", got, tc.wantCommits)
				}
				if tc.wantCommits == 2 && stream {
					for i, commits := range responses.at {
						if commits != 2 {
							t.Fatalf("response %d went out after %d commits, want only after the rename committed", i, commits)
						}
					}
				}
			})
		}
	}
}

// A path-specific store deletes at once. It keeps a renamed file until the
// default store has committed the new name, and a refused commit brings back
// what the rename replaced.
func TestRenameOutOfPathSpecificStore(t *testing.T) {
	for _, tc := range []struct {
		oldDir, oldName, newName string
		moved                    map[util.FullPath]util.FullPath
	}{
		{"/ckpt/archive", "old", "target", map[util.FullPath]util.FullPath{"/ckpt/archive/old": "/ckpt/target"}},
		{"/ckpt", "archive", "step-1", map[util.FullPath]util.FullPath{
			"/ckpt/archive": "/ckpt/step-1", "/ckpt/archive/old": "/ckpt/step-1/old",
			"/ckpt/archive/dir": "/ckpt/step-1/dir", "/ckpt/archive/dir/w0": "/ckpt/step-1/dir/w0",
		}},
	} {
		for _, stream := range []bool{true, false} {
			for _, refused := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/stream=%v/refused=%v", tc.oldName, stream, refused), func(t *testing.T) {
					store := newTxnRenameStore()
					store.entries["/ckpt/target"] = fileEntryWithChunk("/ckpt/target", 101, "1,0a01")
					store.entries["/ckpt/archive"] = newDirectoryEntry("/ckpt/archive", 102)
					if refused {
						store.refuse = writeConflict
					}
					archive := newRenameTestStore() // its paths start below its root
					archive.entries["/old"] = fileEntryWithChunk("/old", 103, "2,0b02")
					archive.entries["/dir"] = newDirectoryEntry("/dir", 104)
					archive.entries["/dir/w0"] = fileEntryWithChunk("/dir/w0", 105, "3,0c03")
					swapNotificationQueue(t, &captureQueue{})
					f := newRenameTestFiler(t, store)
					f.Store.(*filer.FilerStoreWrapper).AddPathSpecificStore("/ckpt/archive/", "archive", archive)
					server := &FilerServer{filer: f, entryLockTable: util.NewLockTable[util.FullPath]()}

					responses := &commitStampedStream{store: store}
					var err error
					if stream {
						err = server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
							OldDirectory: tc.oldDir, OldName: tc.oldName, NewDirectory: "/ckpt", NewName: tc.newName,
						}, responses)
					} else {
						_, err = server.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{
							OldDirectory: tc.oldDir, OldName: tc.oldName, NewDirectory: "/ckpt", NewName: tc.newName,
						})
					}
					if (err != nil) != refused {
						t.Fatalf("rename = %v", err)
					}
					if refused && len(responses.at) > 0 {
						t.Errorf("%d responses of a refused rename", len(responses.at))
					}
					inode := func(p util.FullPath) uint64 {
						entry, err := f.FindEntry(context.Background(), p)
						if err != nil && err != filer_pb.ErrNotFound {
							t.Fatal(err)
						}
						if entry == nil {
							return 0
						}
						return entry.Attr.Inode
					}
					for from, to := range tc.moved {
						if refused && (inode(from) == 0 || to != "/ckpt/target" && inode(to) != 0) {
							t.Errorf("refused: %s has inode %d, %s has %d", from, inode(from), to, inode(to))
						} else if !refused && (inode(from) != 0 || inode(to) == 0) {
							t.Errorf("%s has inode %d, %s has %d", from, inode(from), to, inode(to))
						}
					}
					if replaced := !refused && tc.newName == "target"; (inode("/ckpt/target") != 101) != replaced {
						t.Errorf("the target has inode %d", inode("/ckpt/target"))
					}
				})
			}
		}
	}
}

// kvTxnStore rolls its key-value records back too. One that does not isolate
// has transactions and says nothing of it, as FoundationDB's store does.
type kvTxnStore struct {
	*txnRenameStore
	isolates  bool
	kvBefore  map[string][]byte
	commitErr error // of a commit that took effect
}

func (s *kvTxnStore) IsolatesTransactions() bool { return s.isolates }

func (s *kvTxnStore) BeginTransaction(ctx context.Context) (context.Context, error) {
	s.mu.Lock()
	s.kvBefore = maps.Clone(s.kv)
	s.mu.Unlock()
	return s.txnRenameStore.BeginTransaction(ctx)
}

func (s *kvTxnStore) CommitTransaction(ctx context.Context) error {
	if err := s.txnRenameStore.CommitTransaction(ctx); err != nil {
		return err
	}
	return s.commitErr
}

func (s *kvTxnStore) RollbackTransaction(ctx context.Context) error {
	s.mu.Lock()
	s.kv = s.kvBefore
	s.mu.Unlock()
	return s.txnRenameStore.RollbackTransaction(ctx)
}

// A rename that fails leaves both stores as they were: the default store rolls
// back, and what was done in the path-specific one is undone.
func TestFailedRenameWithPathSpecificStore(t *testing.T) {
	refused := errors.New("store unavailable")
	for _, isolates := range []bool{true, false} {
		for _, tc := range []struct {
			name, oldPath, newPath string
			refuse                 func(store, archive *txnRenameStore)
		}{
			{"commit/within", "/ckpt/archive/a", "/ckpt/archive/new", nil},
			{"commit/within onto a file", "/ckpt/archive/a", "/ckpt/archive/b", nil},
			{"commit/within onto another name", "/ckpt/archive/a", "/ckpt/archive/link", nil},
			{"commit/another name within", "/ckpt/archive/link", "/ckpt/archive/new", nil},
			{"commit/into it", "/ckpt/file", "/ckpt/archive/new", nil},
			{"commit/into it onto a file", "/ckpt/file", "/ckpt/archive/b", nil},
			{"commit/out of it", "/ckpt/archive/a", "/ckpt/new", nil},
			{"commit/out of it onto a file", "/ckpt/archive/a", "/ckpt/file", nil},
			{"commit/directory into it", "/ckpt/dir", "/ckpt/archive/new", nil},
			{"commit/directory out of it", "/ckpt/archive/dir", "/ckpt/new", nil},
			{"commit/directory above it", "/ckpt", "/new", nil},
			{"insert/within onto a file", "/ckpt/archive/a", "/ckpt/archive/b", func(_, archive *txnRenameStore) {
				archive.refuseInsert = func(util.FullPath) error {
					archive.refuseInsert = nil
					return refused
				}
			}},
			{"insert/directory into it", "/ckpt/dir", "/ckpt/archive/new", func(_, archive *txnRenameStore) {
				archive.refuseInsert = func(p util.FullPath) error {
					if p == "/new/y" {
						return refused
					}
					return nil
				}
			}},
		} {
			t.Run(fmt.Sprintf("isolates=%v/%s", isolates, tc.name), func(t *testing.T) {
				ctx := context.Background()
				store, archive := newTxnRenameStore(), newTxnRenameStore()
				store.kv = map[string][]byte{}
				queue := &captureQueue{}
				swapNotificationQueue(t, queue)
				f := newRenameTestFiler(t, &kvTxnStore{txnRenameStore: store, isolates: isolates})
				filer.CountLinksForTesting(f)
				f.Store.AddPathSpecificStore("/ckpt/archive/", "archive", archive)
				link := fileEntryWithChunk("/ckpt/archive/link", 109, "7,0a07")
				link.HardLinkId, link.HardLinkCounter = filer.HardLinkId("hl-rename-failed-1"), 1
				otherName := link.ShallowClone()
				otherName.FullPath, otherName.HardLinkCounter = "/ckpt/link", 2
				for _, entry := range []*filer.Entry{
					newDirectoryEntry("/ckpt/archive", 101), fileEntryWithChunk("/ckpt/file", 102, "1,0a01"),
					newDirectoryEntry("/ckpt/dir", 103), fileEntryWithChunk("/ckpt/dir/x", 104, "2,0a02"), fileEntryWithChunk("/ckpt/dir/y", 105, "3,0a03"),
					fileEntryWithChunk("/ckpt/archive/a", 106, "4,0a04"), fileEntryWithChunk("/ckpt/archive/b", 107, "5,0a05"),
					newDirectoryEntry("/ckpt/archive/dir", 108), fileEntryWithChunk("/ckpt/archive/dir/z", 110, "6,0a06"),
					link, otherName,
				} {
					if err := f.Store.InsertEntry(ctx, entry); err != nil {
						t.Fatal(err)
					}
				}
				inodes := func() map[string]string {
					all := map[string]string{}
					for name, s := range map[string]*txnRenameStore{"default": store, "archive": archive} {
						s.mu.Lock()
						for p, entry := range s.entries {
							all[name+p] = fmt.Sprintf("%d %x %v", entry.Inode, entry.HardLinkId, filer_pb.FileIdsString(entry.GetChunks()))
						}
						for key, value := range s.kv {
							if key == string(filer.LinkNamesKey(link.HardLinkId)) {
								all["names"] = fmt.Sprint(value)
							}
						}
						s.mu.Unlock()
					}
					return all
				}
				before := inodes()
				if before["names"] == "" {
					t.Fatal("the names of the hard link are not counted")
				}
				if tc.refuse != nil {
					tc.refuse(store, archive)
				} else {
					store.refuse = func(int) error { return refused }
				}
				server := &FilerServer{filer: f, entryLockTable: util.NewLockTable[util.FullPath]()}

				if err := renameFile(server, util.FullPath(tc.oldPath), util.FullPath(tc.newPath)); !errors.Is(err, refused) {
					t.Fatalf("rename = %v, want the refusal", err)
				}
				if after := inodes(); !maps.Equal(after, before) {
					t.Errorf("after the failed rename: %v\nwant %v", after, before)
				}
				if events := queue.snapshot(); len(events) != 0 {
					t.Errorf("%d events of a rename that failed", len(events))
				}
				if got := queuedDeletions(f); len(got) != 0 {
					t.Errorf("queued chunk deletions = %v", got)
				}
			})
		}
	}
}

// The commit of a rename can take effect and its answer be lost: the new name is
// the only one then.
func TestRenameIntoPathSpecificStoreWhoseCommitAnswerIsLost(t *testing.T) {
	ctx := context.Background()
	lost := errors.New("connection lost")
	store := &kvTxnStore{txnRenameStore: newTxnRenameStore(), isolates: true, commitErr: lost}
	store.entries["/ckpt/archive"] = newDirectoryEntry("/ckpt/archive", 101)
	store.entries["/ckpt/file"] = fileEntryWithChunk("/ckpt/file", 102, "1,0a01")
	swapNotificationQueue(t, &captureQueue{})
	f := newRenameTestFiler(t, store)
	f.Store.AddPathSpecificStore("/ckpt/archive/", "archive", newTxnRenameStore())
	server := &FilerServer{filer: f, entryLockTable: util.NewLockTable[util.FullPath]()}

	if err := renameFile(server, "/ckpt/file", "/ckpt/archive/new"); !errors.Is(err, lost) {
		t.Fatalf("rename = %v, want the commit's error", err)
	}
	if _, err := f.Store.FindEntry(ctx, "/ckpt/file"); !errors.Is(err, filer_pb.ErrNotFound) {
		t.Fatalf("old name: %v, want it gone with the commit", err)
	}
	if _, err := f.Store.FindEntry(ctx, "/ckpt/archive/new"); err != nil {
		t.Fatalf("new name: %v", err)
	}
}

// A hard link renamed out of a path-specific store that keeps the old name
// counts both names: deleting the others leaves the file to the old name.
func TestRenameOutOfPathSpecificStoreCountsTheNameLeft(t *testing.T) {
	ctx := context.Background()
	store := newTxnRenameStore()
	store.entries["/ckpt/archive"] = newDirectoryEntry("/ckpt/archive", 102)
	id := filer.HardLinkId("hl-rename-left-01")
	shared := fileEntryWithChunk("/ckpt/other", 103, "2,0b02")
	shared.HardLinkId, shared.HardLinkCounter = id, 2
	blob, err := shared.EncodeAttributesAndChunks()
	if err != nil {
		t.Fatal(err)
	}
	store.kv = map[string][]byte{string(id): blob}
	store.entries["/ckpt/other"] = shared
	archive := newRenameTestStore()
	old := fileEntryWithChunk("/old", 103, "2,0b02")
	old.HardLinkId, old.HardLinkCounter = id, 2
	archive.entries["/old"] = old
	archive.deleteErr = errors.New("archive store unavailable")
	swapNotificationQueue(t, &captureQueue{})
	f := newRenameTestFiler(t, store)
	filer.CountLinksForTesting(f)
	f.Store.(*filer.FilerStoreWrapper).AddPathSpecificStore("/ckpt/archive/", "archive", archive)
	server := &FilerServer{filer: f, entryLockTable: util.NewLockTable[util.FullPath]()}

	if _, err := server.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: "/ckpt/archive", OldName: "old", NewDirectory: "/ckpt", NewName: "moved",
	}); err != nil {
		t.Fatalf("rename: %v", err)
	}
	if _, err := archive.FindEntry(ctx, "/old"); err != nil {
		t.Fatalf("old name: %v", err)
	}
	for _, p := range []util.FullPath{"/ckpt/moved", "/ckpt/other"} {
		if err := f.DeleteEntryMetaAndData(ctx, p, false, false, true, false, nil, time.Time{}); err != nil {
			t.Fatalf("delete %s: %v", p, err)
		}
	}
	if _, found := store.kv[string(id)]; !found {
		t.Fatal("hard link record deleted while /ckpt/archive/old still names the file")
	}
	if got := queuedDeletions(f); len(got) != 0 {
		t.Fatalf("queued chunk deletions = %v, want none", got)
	}
}

// canceledRenameStream stands for a client that went away before the rename
// sent anything.
type canceledRenameStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *canceledRenameStream) Context() context.Context { return s.ctx }
func (s *canceledRenameStream) Send(*filer_pb.StreamRenameEntryResponse) error {
	return s.ctx.Err()
}

// A rename that a transaction covers is rolled back when its client goes away
// before the first response, not committed unseen.
func TestStreamRenameWhoseClientCanceledIsRolledBack(t *testing.T) {
	for after := range 3 {
		t.Run(fmt.Sprintf("client gone after %d writes", after), func(t *testing.T) {
			store := newTxnRenameStore()
			store.entries["/ckpt/.tmpC"] = fileEntryWithChunk("/ckpt/.tmpC", 101, "1,0a01")
			queue := &captureQueue{}
			swapNotificationQueue(t, queue)
			server := &FilerServer{filer: newRenameTestFiler(t, store), entryLockTable: util.NewLockTable[util.FullPath]()}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if after == 0 {
				cancel()
			}
			writes := 0
			store.afterWrite = func() {
				if writes++; writes == after {
					cancel()
				}
			}

			err := server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
				OldDirectory: "/ckpt", OldName: ".tmpC", NewDirectory: "/ckpt", NewName: "c.bin",
			}, &canceledRenameStream{ctx: ctx})
			if err == nil {
				t.Fatal("StreamRenameEntry = nil, want the cancellation")
			}
			if ctx.Err() == nil {
				t.Fatalf("the client is still there after %d writes", writes)
			}
			if got := store.commitCount(); got != 0 {
				t.Fatalf("commits = %d, want the canceled rename rolled back", got)
			}
			if got := queue.snapshot(); len(got) != 0 {
				t.Fatalf("events of the canceled rename: %v", got)
			}
			if _, err := store.renameTestStore.FindEntry(context.Background(), "/ckpt/.tmpC"); err != nil {
				t.Fatalf("source after the canceled rename: %v", err)
			}
		})
	}
}

// A directory rename whose scoped token expires before its responses are
// sent is rolled back.
func TestStreamRenameWhoseTokenExpiredIsRolledBack(t *testing.T) {
	store := newRenameTestStore()
	fs, scope := newScopeRetentionServer(t, store)
	txn := &txnRenameStore{renameTestStore: store}
	fs.filer = newRenameTestFiler(t, txn)
	store.entries["/"] = newDirectoryEntry("/", 1)
	store.entries[aliceWS] = newDirectoryEntry(aliceWS, 2)
	store.entries[aliceWS+"/dir"] = newDirectoryEntry(aliceWS+"/dir", 3)
	store.entries[aliceWS+"/dir/f"] = fileEntryWithChunk(aliceWS+"/dir/f", 4, "1,0a01")
	swapNotificationQueue(t, &captureQueue{})
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(
		"authorization", "Bearer "+scopedToken("rename-expiry", time.Hour, []string{aliceWS}, nil),
	))
	raw := &scopedWormRenameStream{ctx: ctx, req: &filer_pb.StreamRenameEntryRequest{
		OldDirectory: aliceWS, OldName: "dir", NewDirectory: aliceWS, NewName: "moved",
	}}

	err := scope.stream(nil, raw, &grpc.StreamServerInfo{
		FullMethod: filer_pb.SeaweedFiler_StreamRenameEntry_FullMethodName,
	}, func(_ any, stream grpc.ServerStream) error {
		req := &filer_pb.StreamRenameEntryRequest{}
		if err := stream.RecvMsg(req); err != nil {
			return err
		}
		authority := stream.Context().Value(scopeWriteAuthorityKey{}).(*scopeWriteAuthority)
		authority.sc.exp = time.Now().Add(-authority.sc.leeway - time.Second)
		return fs.StreamRenameEntry(req, &grpc.GenericServerStream[filer_pb.StreamRenameEntryRequest, filer_pb.StreamRenameEntryResponse]{ServerStream: stream})
	})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("StreamRenameEntry = %v, want Unauthenticated", err)
	}
	if got := txn.commitCount(); got != 0 {
		t.Fatalf("commits = %d, want the rename rolled back", got)
	}
	if _, err := store.FindEntry(context.Background(), util.FullPath(aliceWS+"/dir/f")); err != nil {
		t.Fatalf("source after the refused rename: %v", err)
	}
}

// unreadRenameStream stands for a client that stopped reading: Send waits
// until the test lets it go.
type unreadRenameStream struct {
	grpc.ServerStream
	release chan struct{}
}

func (s *unreadRenameStream) Context() context.Context { return context.Background() }
func (s *unreadRenameStream) Send(*filer_pb.StreamRenameEntryResponse) error {
	<-s.release
	return nil
}

// A committed rename finishes (events, chunk deletions) before its held
// responses go out, so a client that stops reading cannot hold that up.
func TestStreamRenameFinishesBeforeTheClientReads(t *testing.T) {
	store := newTxnRenameStore()
	store.entries["/ckpt/.tmpB"] = fileEntryWithChunk("/ckpt/.tmpB", 101, "1,0a01")
	store.entries["/ckpt/b.bin"] = fileEntryWithChunk("/ckpt/b.bin", 102, "2,0b02")
	queue := &captureQueue{}
	swapNotificationQueue(t, queue)
	f := newRenameTestFiler(t, store)
	server := &FilerServer{filer: f, entryLockTable: util.NewLockTable[util.FullPath]()}
	stream := &unreadRenameStream{release: make(chan struct{})}
	done := make(chan error, 1)
	go func() {
		done <- server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
			OldDirectory: "/ckpt", OldName: ".tmpB", NewDirectory: "/ckpt", NewName: "b.bin",
		}, stream)
	}()
	defer func() {
		close(stream.release)
		if err := <-done; err != nil {
			t.Errorf("StreamRenameEntry: %v", err)
		}
	}()

	for deadline := time.Now().Add(10 * time.Second); len(queue.snapshot()) < 2 && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
	}
	if events := queue.snapshot(); len(events) != 2 {
		t.Fatalf("metadata events = %d while the client does not read, want the target's delete and the rename", len(events))
	}
	if got := queuedDeletions(f); len(got) != 1 || got[0] != "2,0b02" {
		t.Fatalf("queued chunk deletions = %v while the client does not read, want the replaced file's 2,0b02", got)
	}
}
