package filer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// The path in a non-empty-folder failure is the client's, so the marker has to
// lead the message for a caller reading it off the wire to trust it.
func TestNonEmptyFolderClassification(t *testing.T) {
	err := fmt.Errorf("%w: %s", ErrNonEmptyFolder, "/buckets/b/photos")
	if !IsNonEmptyFolderError(err) {
		t.Errorf("expected the sentinel to be recognized: %v", err)
	}
	if !errors.Is(DeleteEntryError(err.Error()), ErrNonEmptyFolder) {
		t.Errorf("expected the wire text to classify: %v", err)
	}

	// an entry named after the marker cannot forge one: every other delete
	// failure the filer builds leads with its own wrapper
	spoofed := "delete file /buckets/b/" + MsgFailDelNonEmptyFolder + ": filer store delete: disk full"
	if errors.Is(DeleteEntryError(spoofed), ErrNonEmptyFolder) {
		t.Errorf("expected no forgery from the entry name: %v", spoofed)
	}
	if IsNonEmptyFolderError(errors.New(spoofed)) {
		t.Errorf("expected no forgery from the entry name: %v", spoofed)
	}
}

func TestKeepRemoteObjectMarkerOnlyLivesOnDeleteEvents(t *testing.T) {
	store := newStubFilerStore()
	f := newTestFiler(t, store, NewFilerRemoteStorage())
	ctx := context.Background()
	planted := func() map[string][]byte {
		return map[string][]byte{ExtKeepRemoteObjectKey: []byte("true"), ExtReplacedByRenameKey: []byte("true"), ExtEmptyFolderDeleteKey: []byte("true"), ExtEndedMountKey: nil, "Seaweed-Other": []byte("kept")}
	}
	dir := &Entry{FullPath: "/buckets/b/dir", Attr: Attr{Mode: os.ModeDir | 0755}}
	file := &Entry{FullPath: "/buckets/b/dir/obj.bin", Attr: Attr{Mode: 0644}, Extended: planted()}
	require.NoError(t, f.CreateEntry(ctx, dir, nil, false, false, nil, true, 255))
	require.NoError(t, f.CreateEntry(ctx, file, nil, false, false, nil, true, 255))
	updated := file.ShallowClone()
	updated.Extended = planted()
	require.NoError(t, f.UpdateEntry(ctx, file, updated, false))

	stored := store.entries[string(file.FullPath)]
	require.NotContains(t, stored.Extended, ExtKeepRemoteObjectKey, "a client must not be able to store the marker")
	require.NotContains(t, stored.Extended, ExtReplacedByRenameKey, "nor this one, peers would keep the file when it is deleted")
	require.NotContains(t, stored.Extended, ExtEmptyFolderDeleteKey)
	require.NotContains(t, stored.Extended, ExtEndedMountKey)
	require.Contains(t, stored.Extended, "Seaweed-Other")

	ordinaryCtx, ordinary := WithMetadataEventSink(ctx)
	require.NoError(t, f.DeleteEntryMetaAndData(ordinaryCtx, file.FullPath, false, false, false, false, nil, time.Time{}))
	require.False(t, IsMetadataOnlyDelete(ordinary.Last().EventNotification.OldEntry))

	require.NoError(t, f.CreateEntry(ctx, &Entry{FullPath: file.FullPath, Attr: Attr{Mode: 0644}}, nil, false, false, nil, true, 255))
	keepCtx, keep := WithMetadataEventSink(WithKeepRemoteObject(ctx))
	require.NoError(t, f.DeleteEntryMetaAndData(keepCtx, dir.FullPath, true, false, false, false, nil, time.Time{}))
	require.Equal(t, "dir", keep.Last().EventNotification.OldEntry.Name)
	require.True(t, IsMetadataOnlyDelete(keep.Last().EventNotification.OldEntry))
}

func TestFolderDeleteEventTellsIfTheFolderWasEmpty(t *testing.T) {
	f := newTestFiler(t, newStubFilerStore(), NewFilerRemoteStorage())
	for _, recursive := range []bool{false, true} {
		ctx, events := WithMetadataEventSink(context.Background())
		dir := &Entry{FullPath: "/buckets/b/dir", Attr: Attr{Mode: os.ModeDir | 0755}}
		require.NoError(t, f.CreateEntry(ctx, dir, nil, false, false, nil, true, 255))
		require.NoError(t, f.DeleteEntryMetaAndData(ctx, dir.FullPath, recursive, false, true, false, nil, time.Time{}))
		deleted := events.Last().EventNotification
		require.Nil(t, deleted.NewEntry)
		require.Equal(t, !recursive, IsEmptyFolderDelete(deleted.OldEntry))
	}
}

// A recursive delete that removes the last link to an inode must free the
// shared chunks: the record that owned them is gone, so nothing else will.
func TestDeleteFolderFreesLastHardLinkChunks(t *testing.T) {
	store := newStubFilerStore()
	f := newTestFiler(t, store, NewFilerRemoteStorage())
	ctx := context.Background()

	hardLinkId := NewHardLinkId()
	require.NoError(t, f.CreateEntry(ctx, &Entry{FullPath: "/d", Attr: Attr{Mode: os.ModeDir | 0755}}, nil, false, false, nil, true, 255))
	linkEntry := &Entry{
		FullPath:        "/d/a.txt",
		Attr:            Attr{Mode: 0644, Mtime: time.Now()},
		HardLinkId:      hardLinkId,
		HardLinkCounter: 1,
		Chunks:          []*filer_pb.FileChunk{{FileId: "3,01637037d6"}},
	}
	require.NoError(t, f.CreateEntry(ctx, linkEntry, nil, false, false, nil, true, 255))

	require.NoError(t, f.DeleteEntryMetaAndData(ctx, "/d", true, false, true, false, nil, time.Time{}))

	_, err := store.KvGet(ctx, hardLinkId)
	require.ErrorIs(t, err, ErrKvNotFound)
	require.Equal(t, 1, f.pendingDeletionCount())
}

// The same delete keeps the shared chunks while another link outside the
// folder still owns them.
func TestDeleteFolderKeepsSharedHardLinkChunks(t *testing.T) {
	store := newStubFilerStore()
	f := newTestFiler(t, store, NewFilerRemoteStorage())
	ctx := context.Background()

	hardLinkId := NewHardLinkId()
	for _, dir := range []string{"/d", "/keep"} {
		require.NoError(t, f.CreateEntry(ctx, &Entry{FullPath: util.FullPath(dir), Attr: Attr{Mode: os.ModeDir | 0755}}, nil, false, false, nil, true, 255))
	}
	for _, path := range []string{"/d/a.txt", "/keep/b.txt"} {
		require.NoError(t, f.CreateEntry(ctx, &Entry{
			FullPath:        util.FullPath(path),
			Attr:            Attr{Mode: 0644, Mtime: time.Now()},
			HardLinkId:      hardLinkId,
			HardLinkCounter: 2,
			Chunks:          []*filer_pb.FileChunk{{FileId: "3,01637037d6"}},
		}, nil, false, false, nil, true, 255))
	}

	require.NoError(t, f.DeleteEntryMetaAndData(ctx, "/d", true, false, true, false, nil, time.Time{}))

	_, err := store.KvGet(ctx, hardLinkId)
	require.NoError(t, err, "surviving link must keep the inode record")
	require.Equal(t, 0, f.pendingDeletionCount())
}

func TestDeleteEntryMetaAndData_IfNotModifiedAfterSubsecond(t *testing.T) {
	store := newStubFilerStore()
	f := newTestFiler(t, store, NewFilerRemoteStorage())
	ctx := context.Background()

	baseTime := time.Date(2026, 10, 26, 12, 0, 0, 500_000_000, time.UTC) // 12:00:00.500
	filePath := util.FullPath("/subsecond.txt")

	entry := &Entry{
		FullPath: filePath,
		Attr:     Attr{Mode: 0644, Mtime: baseTime},
	}
	require.NoError(t, f.CreateEntry(ctx, entry, nil, false, false, nil, true, 255))

	// Guard is 100ms before entry Mtime (within the same second)
	guardNs := baseTime.Add(-100 * time.Millisecond).UnixNano()
	require.NoError(t, f.DeleteEntryMetaAndData(ctx, filePath, false, false, false, false, nil, time.Unix(0, guardNs)))

	// Entry must NOT be deleted because entry's Mtime is newer than guardNs
	stored, err := f.FindEntry(ctx, filePath)
	require.NoError(t, err)
	require.NotNil(t, stored, "entry modified after guardNs must be preserved")

	// Guard is at or after entry Mtime
	olderGuardNs := baseTime.Add(100 * time.Millisecond).UnixNano()
	require.NoError(t, f.DeleteEntryMetaAndData(ctx, filePath, false, false, false, false, nil, time.Unix(0, olderGuardNs)))

	// Entry must be deleted now
	_, err = f.FindEntry(ctx, filePath)
	require.ErrorIs(t, err, filer_pb.ErrNotFound)

	// A guard equal to the entry's Mtime still deletes
	require.NoError(t, f.CreateEntry(ctx, entry, nil, false, false, nil, true, 255))
	require.NoError(t, f.DeleteEntryMetaAndData(ctx, filePath, false, false, false, false, nil, baseTime))
	_, err = f.FindEntry(ctx, filePath)
	require.ErrorIs(t, err, filer_pb.ErrNotFound)

	// An entry mtime beyond the UnixNano range compares as a time, not an int
	farFuture := &Entry{FullPath: filePath, Attr: Attr{Mode: 0644, Mtime: time.Date(3000, 1, 1, 0, 0, 0, 0, time.UTC)}}
	require.NoError(t, f.CreateEntry(ctx, farFuture, nil, false, false, nil, true, 255))
	require.NoError(t, f.DeleteEntryMetaAndData(ctx, filePath, false, false, false, false, nil, baseTime))
	stored, err = f.FindEntry(ctx, filePath)
	require.NoError(t, err)
	require.NotNil(t, stored, "entry past the UnixNano range must be preserved")

	// A whole-second cutoff beyond the UnixNano range still matches: the
	// unchanged year-3000 entry is at its guard's second, so it is deleted
	require.NoError(t, f.DeleteEntryMetaAndData(ctx, filePath, false, false, false, false, nil, time.Unix(farFuture.Attr.Mtime.Unix(), 999_999_999)))
	_, err = f.FindEntry(ctx, filePath)
	require.ErrorIs(t, err, filer_pb.ErrNotFound)
}

// partialDeleteStore removes the first removeCount children of a folder in
// DeleteFolderChildren and then fails, as a store does that deletes a folder in
// several transactions and loses one of them. Once it has failed, its listings
// answer listErr if that is set.
type partialDeleteStore struct {
	*stubFilerStore
	removeCount int
	afterRemove func()
	listErr     error
	failed      bool
}

func (s *partialDeleteStore) DeleteFolderChildren(_ context.Context, dirPath util.FullPath) error {
	s.mu.Lock()
	prefix := string(dirPath) + "/"
	var names []string
	for k := range s.entries {
		if strings.HasPrefix(k, prefix) {
			names = append(names, k)
		}
	}
	sort.Strings(names)
	n := s.removeCount
	if n > len(names) {
		n = len(names)
	}
	for _, k := range names[:n] {
		delete(s.entries, k)
	}
	s.failed = true
	s.mu.Unlock()
	if s.afterRemove != nil {
		s.afterRemove()
	}
	return errors.New("transaction conflict: write conflict")
}

func (s *partialDeleteStore) ListDirectoryEntries(ctx context.Context, dirPath util.FullPath, startFileName string, includeStartFile bool, limit int64, eachEntryFunc ListEachEntryFunc) (string, error) {
	s.mu.Lock()
	failed := s.failed
	s.mu.Unlock()
	if failed && s.listErr != nil {
		return "", s.listErr
	}
	return s.stubFilerStore.ListDirectoryEntries(ctx, dirPath, startFileName, includeStartFile, limit, eachEntryFunc)
}

func partialDeleteChunkId(i int) string { return fmt.Sprintf("%d,01637037d6", i+1) }

func partialDeleteChildPath(i int) util.FullPath {
	return util.FullPath(fmt.Sprintf("/d/f%02d", i))
}

// newPartialDeleteFiler stores /d with the given number of one-chunk children
// in a store that removes removeCount of them on a recursive delete and fails.
func newPartialDeleteFiler(t *testing.T, children, removeCount int) (*Filer, *partialDeleteStore) {
	t.Helper()
	stub := newStubFilerStore()
	store := &partialDeleteStore{stubFilerStore: stub, removeCount: removeCount}
	f := newTestFiler(t, stub, NewFilerRemoteStorage())
	f.Store = NewFilerStoreWrapper(store)
	ctx := context.Background()
	require.NoError(t, f.CreateEntry(ctx, &Entry{FullPath: "/d", Attr: Attr{Mode: os.ModeDir | 0755}}, nil, false, false, nil, true, 255))
	for i := 0; i < children; i++ {
		require.NoError(t, f.CreateEntry(ctx, &Entry{
			FullPath: partialDeleteChildPath(i),
			Attr:     Attr{Mode: 0644, Mtime: time.Now()},
			Chunks:   []*filer_pb.FileChunk{{FileId: partialDeleteChunkId(i)}},
		}, nil, false, false, nil, true, 255))
	}
	return f, store
}

// pendingDeletionIds returns the file ids queued for deletion.
func pendingDeletionIds(f *Filer) map[string]bool {
	f.deletionLedgerLock.Lock()
	defer f.deletionLedgerLock.Unlock()
	queued := map[string]bool{}
	for id := range f.pendingDeletions {
		queued[id] = true
	}
	return queued
}

// When the store fails half way through a recursive delete, the chunks of the
// children it already removed must still be queued: a retry lists only the
// children that are left. The chunks of a child that is still stored stay.
func TestRecursiveDeleteQueuesChunksOfChildrenRemovedBeforeStoreFailure(t *testing.T) {
	f, store := newPartialDeleteFiler(t, 10, 5)
	f.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/d/f01", Fsync: proto.Bool(true)})
	// f02 is written again by another client after the store dropped it
	store.afterRemove = func() {
		store.mu.Lock()
		defer store.mu.Unlock()
		store.entries[string(partialDeleteChildPath(2))] = &Entry{
			FullPath: partialDeleteChildPath(2),
			Attr:     Attr{Mode: 0644, Mtime: time.Now()},
			Chunks:   []*filer_pb.FileChunk{{FileId: "99,01637037d6"}},
		}
	}

	err := f.DeleteEntryMetaAndData(context.Background(), "/d", true, false, true, false, nil, time.Time{})
	require.ErrorContains(t, err, "write conflict", "the failure must still reach the caller")

	// f00, f01, f03 and f04 were removed; f02 is stored again; f05..f09 are
	// still stored for the retry
	require.Equal(t, map[string]bool{
		partialDeleteChunkId(0): true, partialDeleteChunkId(1): true,
		partialDeleteChunkId(3): true, partialDeleteChunkId(4): true,
	}, pendingDeletionIds(f))
	f.deletionLedgerLock.Lock()
	defer f.deletionLedgerLock.Unlock()
	require.Contains(t, f.fsyncDeletions, partialDeleteChunkId(1), "a child's own fsync rule still decides")
	require.NotContains(t, f.fsyncDeletions, partialDeleteChunkId(0))
}

// The cleanup reads only which names are left: a name linked into the folder
// meanwhile, whose record cannot be read at that moment, does not stop it.
func TestRecursiveDeleteFailureNeedsNoHardLinkRecord(t *testing.T) {
	f, store := newPartialDeleteFiler(t, 5, 3)
	linked := &Entry{
		FullPath:        partialDeleteChildPath(5),
		Attr:            Attr{Mode: 0644, Mtime: time.Now()},
		Chunks:          []*filer_pb.FileChunk{{FileId: "99,01637037d6"}},
		HardLinkId:      HardLinkId("link-f05-0123456789"),
		HardLinkCounter: 2,
	}
	record, err := linked.EncodeAttributesAndChunks()
	require.NoError(t, err)
	store.afterRemove = func() {
		store.mu.Lock()
		defer store.mu.Unlock()
		store.entries[string(linked.FullPath)] = linked
		store.kv[string(linked.HardLinkId)] = record
		store.kvGetErr = errors.New("region unavailable")
	}

	err = f.DeleteEntryMetaAndData(context.Background(), "/d", true, false, true, false, nil, time.Time{})
	require.ErrorContains(t, err, "write conflict")
	require.Equal(t, map[string]bool{
		partialDeleteChunkId(0): true, partialDeleteChunkId(1): true, partialDeleteChunkId(2): true,
	}, pendingDeletionIds(f))
}

// A failed recursive delete frees nothing when the folder cannot be listed
// afterwards, when the folder keeps its chunks, or when the delete runs in a
// store transaction whose rollback brings the children back.
func TestRecursiveDeleteFailureKeepsChunksItCannotProveFree(t *testing.T) {
	cases := map[string]func(t *testing.T, f *Filer, store *partialDeleteStore) context.Context{
		"listing fails": func(t *testing.T, f *Filer, store *partialDeleteStore) context.Context {
			store.listErr = errors.New("store unavailable")
			return context.Background()
		},
		"folder keeps chunks": func(t *testing.T, f *Filer, store *partialDeleteStore) context.Context {
			f.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/d", DisableChunkDeletion: true})
			return context.Background()
		},
		"store transaction": func(t *testing.T, f *Filer, store *partialDeleteStore) context.Context {
			return context.WithValue(context.Background(), storeTransactionKey{}, true)
		},
	}
	for name, setup := range cases {
		t.Run(name, func(t *testing.T) {
			f, store := newPartialDeleteFiler(t, 4, 2)
			ctx := setup(t, f, store)
			err := f.DeleteEntryMetaAndData(ctx, "/d", true, false, true, false, nil, time.Time{})
			require.Error(t, err)
			require.Empty(t, pendingDeletionIds(f))
		})
	}
}

// The cleanup reads the folder again to its last page: a child still stored
// past the first page keeps its chunks.
func TestRecursiveDeleteFailureListsEveryPage(t *testing.T) {
	children := PaginationSize + 10
	f, store := newPartialDeleteFiler(t, children, 5)
	err := f.DeleteEntryMetaAndData(context.Background(), "/d", true, false, true, false, nil, time.Time{})
	require.ErrorContains(t, err, "write conflict")

	removed := map[string]bool{}
	store.mu.Lock()
	for i := 0; i < children; i++ {
		if _, stored := store.entries[string(partialDeleteChildPath(i))]; !stored {
			removed[partialDeleteChunkId(i)] = true
		}
	}
	store.mu.Unlock()
	require.Len(t, removed, 5)
	require.Equal(t, removed, pendingDeletionIds(f))
}

// A page that ends on a name with bytes that are not UTF-8 is continued from
// the stored name, not from its replacement, which sorts before the rest of the
// page and would list it again.
func TestRecursiveDeletePagesPastNameNotUTF8(t *testing.T) {
	stub := newStubFilerStore()
	f := newTestFiler(t, stub, NewFilerRemoteStorage())
	ctx := context.Background()
	require.NoError(t, f.CreateEntry(ctx, &Entry{FullPath: "/d", Attr: Attr{Mode: os.ModeDir | 0755}}, nil, false, false, nil, true, 255))
	stub.mu.Lock()
	for i := 0; i < PaginationSize; i++ {
		name := fmt.Sprintf("a%04d", i)
		if i == PaginationSize-1 {
			name = "\xff"
		}
		p := util.FullPath("/d/" + name)
		stub.entries[string(p)] = &Entry{FullPath: p, Attr: Attr{Mode: 0644, Mtime: time.Now()}}
	}
	stub.mu.Unlock()

	done := make(chan error, 1)
	go func() {
		done <- f.DeleteEntryMetaAndData(ctx, "/d", true, false, true, false, nil, time.Time{})
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the recursive delete lists the same page again")
	}
}

// lookupStore counts the lookups of /d/f in and outside of transactions, and the
// transactions that have not ended.
type lookupStore struct {
	*versionedStore
	inside, outside, open int
}

func (s *lookupStore) IsolatesTransactions() bool { return true }

func (s *lookupStore) BeginTransaction(ctx context.Context) (context.Context, error) {
	s.open++
	return s.versionedStore.BeginTransaction(ctx)
}

func (s *lookupStore) CommitTransaction(ctx context.Context) error {
	s.open--
	return s.versionedStore.CommitTransaction(ctx)
}

func (s *lookupStore) RollbackTransaction(ctx context.Context) error {
	s.open--
	return s.versionedStore.RollbackTransaction(ctx)
}

func (s *lookupStore) FindEntry(ctx context.Context, p util.FullPath) (*Entry, error) {
	if p == "/d/f" && s.txn(ctx) != nil {
		s.inside++
	} else if p == "/d/f" {
		s.outside++
	}
	return s.versionedStore.FindEntry(ctx, p)
}

// On a store that refuses conflicting commits, a delete looks a file up once, in the
// transaction that deletes it. A folder is looked up once too, and what is not there again
// outside of it.
func TestDeleteLooksAFileUpOnce(t *testing.T) {
	file := &Entry{FullPath: "/d/f", Attr: Attr{Mode: 0644, Mtime: time.Unix(1700000000, 0)}}
	later := file.ShallowClone()
	later.Mtime = time.Unix(1700000100, 0)
	for _, tc := range []struct {
		name            string
		stored          *Entry
		inside, outside int
		left            bool
	}{
		{"a file", file, 1, 0, false},
		{"a file that is newer than the delete", later, 1, 0, true},
		{"a folder", &Entry{FullPath: "/d/f", Attr: Attr{Mode: os.ModeDir | 0755}}, 1, 0, false},
		{"nothing", nil, 1, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, _ := newTestFilerWithStubStore(t)
			store := &lookupStore{versionedStore: newVersionedStore()}
			f.Store = NewFilerStoreWrapper(store)
			if tc.stored != nil {
				require.NoError(t, f.Store.InsertEntry(context.Background(), tc.stored))
			}
			store.inside, store.outside = 0, 0

			err := f.DeleteEntryMetaAndData(context.Background(), "/d/f", false, false, true, false, nil, time.Unix(1700000050, 0))

			if tc.stored == nil {
				require.ErrorIs(t, err, filer_pb.ErrNotFound)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.left, store.getEntry("/d/f") != nil)
			require.Equal(t, []int{tc.inside, tc.outside, 0}, []int{store.inside, store.outside, store.open}, "lookups in the transaction, lookups outside, transactions left open")
		})
	}
}

// brokenFolderStore fails to list or to sweep one folder until it is mended,
// as a store does that loses its connection for a moment. Like a real store, it
// sweeps the children of a folder only, not what is below them.
type brokenFolderStore struct {
	*stubFilerStore
	noListing, noSweep util.FullPath
}

func (s *brokenFolderStore) ListDirectoryPrefixedEntries(ctx context.Context, dirPath util.FullPath, startFileName string, includeStartFile bool, limit int64, prefix string, eachEntryFunc ListEachEntryFunc) (string, error) {
	if dirPath == s.noListing {
		return "", errors.New("connection reset")
	}
	return s.stubFilerStore.ListDirectoryPrefixedEntries(ctx, dirPath, startFileName, includeStartFile, limit, prefix, eachEntryFunc)
}

func (s *brokenFolderStore) DeleteFolderChildren(_ context.Context, dirPath util.FullPath) error {
	if dirPath == s.noSweep {
		return errors.New("connection reset")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for p := range s.entries {
		if dir, _ := util.FullPath(p).DirAndName(); dir == string(dirPath) {
			delete(s.entries, p)
		}
	}
	return nil
}

// A folder that the store fails to empty keeps its entry, and so do the folders
// above it: whatever is left can still be listed, and the next delete takes it.
// Ignoring the errors of a recursive delete goes on with the other folders, but
// does not make a success of it.
func TestRecursiveDeleteKeepsTheWayToWhatIsLeft(t *testing.T) {
	files := []util.FullPath{"/d/a/f0", "/d/b/deep/down/f1", "/d/b/deep/f2", "/d/b/e/f3", "/d/b/f4", "/d/c/f5", "/d/f6", "/d/a0"}
	for _, tc := range []struct {
		name        string
		noListing   util.FullPath
		noSweep     util.FullPath
		ignoreError bool
		freed       []int
	}{
		{"a listing fails", "/d/b/deep", "", true, []int{0, 3, 5}},
		{"a sweep fails", "", "/d/b/deep", true, []int{0, 1, 3, 5}},
		{"two folders fail", "/d/b/deep", "/d/c", true, []int{0, 3}},
		{"an error stops the delete", "", "/d/b/deep", false, []int{0, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := newStubFilerStore()
			store := &brokenFolderStore{stubFilerStore: stub, noListing: tc.noListing, noSweep: tc.noSweep}
			f := newTestFiler(t, stub, NewFilerRemoteStorage())
			f.Store = NewFilerStoreWrapper(store)
			ctx := context.Background()
			for i, p := range files {
				require.NoError(t, f.CreateEntry(ctx, &Entry{
					FullPath: p,
					Attr:     Attr{Mode: 0644, Mtime: time.Now()},
					Chunks:   []*filer_pb.FileChunk{{FileId: partialDeleteChunkId(i)}},
				}, nil, false, false, nil, false, 255))
			}

			err := f.DeleteEntryMetaAndData(ctx, "/d", true, tc.ignoreError, true, false, nil, time.Time{})
			require.ErrorContains(t, err, "connection reset")
			for p := range stub.entries {
				for dir, _ := util.FullPath(p).DirAndName(); dir != "/"; dir, _ = util.FullPath(dir).DirAndName() {
					require.Contains(t, stub.entries, dir, "nothing leads to %s", p)
				}
			}
			freed := map[string]bool{}
			for i, p := range files {
				if stub.entries[string(p)] == nil {
					freed[partialDeleteChunkId(i)] = true
				}
			}
			for _, i := range tc.freed {
				require.Contains(t, freed, partialDeleteChunkId(i))
			}
			if tc.ignoreError { // else others may have been under way
				require.Len(t, freed, len(tc.freed))
			}
			require.Equal(t, freed, pendingDeletionIds(f), "the chunks of the files that are gone, and no others")
			for _, event := range announcedDeletes(t, f) {
				require.NotContains(t, []string{"/d/f6", "/d/a0"}, event.Directory+"/"+event.EventNotification.OldEntry.Name, "/d is not swept")
			}

			store.noListing, store.noSweep = "", ""
			require.NoError(t, f.DeleteEntryMetaAndData(ctx, "/d", true, tc.ignoreError, true, false, nil, time.Time{}))
			for p := range stub.entries {
				require.False(t, strings.HasPrefix(p, "/d"), "%s is left", p)
			}
			require.Len(t, pendingDeletionIds(f), len(files))
		})
	}
}

// busyStore counts the folders that are emptied at the same time. Each of them waits
// until there are enough.
type busyStore struct {
	*stubFilerStore
	now, most atomic.Int32
	enough    chan struct{}
	once      sync.Once
}

func (s *busyStore) DeleteFolderChildren(ctx context.Context, dirPath util.FullPath) error {
	n := s.now.Add(1)
	defer s.now.Add(-1)
	for most := s.most.Load(); n > most && !s.most.CompareAndSwap(most, n); most = s.most.Load() {
	}
	if n == foldersAtOnce {
		s.once.Do(func() { close(s.enough) })
	}
	select {
	case <-s.enough:
	case <-time.After(10 * time.Second):
	}
	return s.stubFilerStore.DeleteFolderChildren(ctx, dirPath)
}

// A recursive delete empties many folders at once, whether they are next to each other
// or below each other, but no more than foldersAtOnce. Each is announced as gone after
// all that is in it. In a store transaction they go one after the other.
func TestRecursiveDeleteEmptiesSeveralFoldersAtOnce(t *testing.T) {
	for _, inTransaction := range []bool{false, true} {
		for _, perFolder := range []int{2, 40} {
			t.Run(fmt.Sprintf("in a transaction %v, %d folders in each", inTransaction, perFolder), func(t *testing.T) {
				stub := newStubFilerStore()
				store := &busyStore{stubFilerStore: stub, enough: make(chan struct{})}
				f := newTestFiler(t, stub, NewFilerRemoteStorage())
				f.Store = NewFilerStoreWrapper(store)
				ctx := context.Background()
				folders := []util.FullPath{"/d"}
				for i := 0; len(folders) < 41; i++ {
					for n := range perFolder {
						folders = append(folders, folders[i].Child(fmt.Sprintf("s%d", n)))
					}
				}
				for _, folder := range folders {
					require.NoError(t, f.CreateEntry(ctx, &Entry{FullPath: folder.Child("f"), Attr: Attr{Mode: 0644, Mtime: time.Now()}}, nil, false, false, nil, false, 255))
				}
				want := int32(foldersAtOnce)
				if inTransaction {
					ctx, want = context.WithValue(ctx, storeTransactionKey{}, true), 1
					close(store.enough)
				}

				ctx, sink := WithMetadataEventSink(ctx)
				require.NoError(t, f.DeleteEntryMetaAndData(ctx, "/d", true, false, true, false, nil, time.Time{}))
				require.Equal(t, want, store.most.Load())
				require.Equal(t, "d", sink.Last().GetEventNotification().GetOldEntry().GetName(), "the event a client gets back")
				for p := range stub.entries {
					require.False(t, strings.HasPrefix(p, "/d"), "%s is left", p)
				}
				gone := map[string]bool{}
				for _, event := range announcedDeletes(t, f) {
					p := event.Directory + "/" + event.EventNotification.OldEntry.Name
					require.False(t, gone[event.Directory], "%s is announced after its folder", p)
					gone[p] = true
				}
				require.Len(t, gone, 2*len(folders))
			})
		}
	}
}

// An object with keys below it is a directory with chunks. A recursive delete of
// a folder above frees them too.
func TestRecursiveDeleteFreesObjectsWithKeysBelow(t *testing.T) {
	store := newStubFilerStore()
	f := newTestFiler(t, store, NewFilerRemoteStorage())
	require.NoError(t, f.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/d/keep", DisableChunkDeletion: true}))
	ctx := context.Background()
	for i, p := range []util.FullPath{"/d/a", "/d/a/b", "/d/a/b/c", "/d/keep", "/d/keep/f"} {
		require.NoError(t, f.CreateEntry(ctx, &Entry{
			FullPath: p,
			Attr:     Attr{Mode: 0644, Mtime: time.Now()},
			Chunks:   []*filer_pb.FileChunk{{FileId: partialDeleteChunkId(i)}},
		}, nil, false, false, nil, false, 255))
	}
	require.True(t, store.entries["/d/a"].IsDirectory())
	require.NotEmpty(t, store.entries["/d/a"].GetChunks())
	store.entries["/d/linked"] = &Entry{
		FullPath:   "/d/linked",
		Attr:       Attr{Mode: os.ModeDir | 0755},
		Chunks:     []*filer_pb.FileChunk{{FileId: partialDeleteChunkId(5)}},
		HardLinkId: HardLinkId("link-0123456789"),
	}

	require.NoError(t, f.DeleteEntryMetaAndData(ctx, "/d", true, false, true, false, nil, time.Time{}))
	require.Equal(t, map[string]bool{partialDeleteChunkId(0): true, partialDeleteChunkId(1): true, partialDeleteChunkId(2): true}, pendingDeletionIds(f))
}
