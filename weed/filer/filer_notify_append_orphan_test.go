package filer

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const appendTestLog = util.FullPath("/topics/.system/log/2026-11-05/10-00.00000001")

func newAppendTestFiler(store *stubFilerStore) *Filer {
	f := NewFiler(pb.ServerDiscovery{}, nil, "", "", "", "", "", 255, nil)
	f.Store = NewFilerStoreWrapper(store)
	return f
}

func queuedForDeletion(f *Filer, fid string) bool {
	f.deletionLedgerLock.Lock()
	defer f.deletionLedgerLock.Unlock()
	_, queued := f.pendingDeletions[fid]
	return queued
}

func TestCommitAppendedChunkReleasesChunkWhenCommitFails(t *testing.T) {
	store := newStubFilerStore()
	store.insertErr = errors.New("store unavailable")
	f := newAppendTestFiler(store)

	err := f.commitAppendedChunk(context.Background(), appendTestLog, &filer_pb.FileChunk{FileId: "7,0abc", Size: 5}, 0, 0)

	require.Error(t, err)
	assert.True(t, queuedForDeletion(f, "7,0abc"), "a chunk no entry references must be released")
}

func TestCommitAppendedChunkReleasesChunkWhenLookupFails(t *testing.T) {
	store := newStubFilerStore()
	store.findErrByPath = map[string]error{string(appendTestLog): errors.New("store unavailable")}
	f := newAppendTestFiler(store)

	err := f.commitAppendedChunk(context.Background(), appendTestLog, &filer_pb.FileChunk{FileId: "7,0abc", Size: 5}, 0, 0)

	require.Error(t, err)
	assert.True(t, queuedForDeletion(f, "7,0abc"), "a chunk no entry references must be released")
}

func TestCommitAppendedChunkKeepsChunkTheFailedCreateStored(t *testing.T) {
	store := newStubFilerStore()
	parent, _ := appendTestLog.DirAndName()
	store.findErrByPath = map[string]error{parent: errors.New("store unavailable")}
	f := newAppendTestFiler(store)

	err := f.commitAppendedChunk(context.Background(), appendTestLog, &filer_pb.FileChunk{FileId: "7,0abc", Size: 5}, 0, 0)

	require.NoError(t, err, "a stored piece must not be appended again by the flush retry")
	stored, findErr := store.FindEntry(context.Background(), appendTestLog)
	require.NoError(t, findErr, "the entry is stored before its parent folders are created")
	require.Len(t, stored.Chunks, 1)
	assert.False(t, queuedForDeletion(f, "7,0abc"), "a chunk the stored entry references must stay")
}

func TestCommitAppendedChunkAppendsAfterExistingChunks(t *testing.T) {
	store := newStubFilerStore()
	f := newAppendTestFiler(store)
	ctx := context.Background()

	uploaded := time.Now().Add(-time.Minute)
	require.NoError(t, f.commitAppendedChunk(ctx, appendTestLog, &filer_pb.FileChunk{FileId: "7,0abc", Size: 5, ModifiedTsNs: uploaded.UnixNano()}, 3600, 0))
	require.NoError(t, f.commitAppendedChunk(ctx, appendTestLog, &filer_pb.FileChunk{FileId: "7,0abd", Size: 3, ModifiedTsNs: time.Now().UnixNano()}, 7200, 0))

	stored, err := store.FindEntry(ctx, appendTestLog)
	require.NoError(t, err)
	require.Len(t, stored.Chunks, 2)
	assert.Equal(t, int32(3600), stored.TtlSec, "a later append keeps the file TTL")
	assert.True(t, stored.Crtime.Equal(uploaded), "the file TTL must not outlast its first chunk's")
	assert.Equal(t, int64(5), stored.Chunks[1].Offset)
	assert.False(t, queuedForDeletion(f, "7,0abc"))
	assert.False(t, queuedForDeletion(f, "7,0abd"))
}

func TestCommitAppendedChunkNamesTheWriter(t *testing.T) {
	const host = pb.ServerAddress("10.0.0.1:8888.18888")
	store := newStubFilerStore()
	f := NewFiler(pb.ServerDiscovery{}, nil, host, "", "", "", "", 255, nil)
	f.Store = NewFilerStoreWrapper(store)

	for _, fid := range []string{"7,0abc", "7,0abd"} {
		require.NoError(t, f.commitAppendedChunk(context.Background(), appendTestLog, &filer_pb.FileChunk{FileId: fid, Size: 5, ModifiedTsNs: time.Now().UnixNano()}, 0, 0))
		stored, err := store.FindEntry(context.Background(), appendTestLog)
		require.NoError(t, err)
		assert.Equal(t, string(host), string(stored.Extended[ExtLogWriterKey]))
		hostname, err := os.Hostname()
		require.NoError(t, err)
		assert.Equal(t, hostname+":8888", string(stored.Extended[ExtLogWriterHostKey]))
	}
}

func TestCommitAppendedChunkReleasesChunkWhenTheNewFileWouldExpire(t *testing.T) {
	store := newStubFilerStore()
	f := newAppendTestFiler(store)

	err := f.commitAppendedChunk(context.Background(), appendTestLog, &filer_pb.FileChunk{FileId: "7,0abc", Size: 5, ModifiedTsNs: time.Now().Add(-2 * time.Minute).UnixNano()}, 60, 0)

	require.Error(t, err, "the flush must retry a piece whose new file would be stored expired")
	_, findErr := store.FindEntry(context.Background(), appendTestLog)
	assert.ErrorIs(t, findErr, filer_pb.ErrNotFound)
	assert.True(t, queuedForDeletion(f, "7,0abc"), "a chunk no entry references must be released")
}

func TestCommitAppendedChunkWaitsForExpiryCleanup(t *testing.T) {
	store := newStubFilerStore()
	f := newAppendTestFiler(store)
	lock := f.EntryLockTable.AcquireLock("deleteExpiredEntry", appendTestLog, util.ExclusiveLock)
	done := make(chan error, 1)
	go func() {
		done <- f.commitAppendedChunk(context.Background(), appendTestLog, &filer_pb.FileChunk{FileId: "7,0abc", Size: 5, ModifiedTsNs: time.Now().UnixNano()}, 3600, 0)
	}()
	select {
	case err := <-done:
		t.Fatalf("append committed while expiry cleanup held the path: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	f.EntryLockTable.ReleaseLock(appendTestLog, lock)
	require.NoError(t, <-done)
	stored, err := store.FindEntry(context.Background(), appendTestLog)
	require.NoError(t, err)
	require.Len(t, stored.Chunks, 1)
}
