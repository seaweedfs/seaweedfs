package filer

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPromoteToPrefixObject covers a key written before the keys nested under it:
// the file becomes the directory they live in, and has to stay an object of its own.
func TestPromoteToPrefixObject(t *testing.T) {
	f, store := newTestFilerWithStubStore(t)
	ctx := context.Background()

	object := &Entry{
		FullPath: util.FullPath("/buckets/bkt/a/foo"),
		Attr: Attr{
			Mode:   0o644,
			Mime:   "text/plain",
			TtlSec: 3600,
		},
		Chunks:   []*filer_pb.FileChunk{{FileId: "1,01", Size: 4}},
		Extended: map[string][]byte{s3_constants.SeaweedFSExpiresS3: []byte("true")},
	}
	require.NoError(t, f.CreateEntry(ctx, object, nil, false, false, nil, false, f.MaxFilenameLength))

	nested := &Entry{FullPath: util.FullPath("/buckets/bkt/a/foo/bar"), Attr: Attr{Mode: 0o644}}
	require.NoError(t, f.CreateEntry(ctx, nested, nil, false, false, nil, false, f.MaxFilenameLength))

	promoted, err := store.FindEntry(ctx, object.FullPath)
	require.NoError(t, err)
	require.NotNil(t, promoted)

	assert.True(t, promoted.IsDirectory(), "the nested key needs a directory here")
	assert.Equal(t, object.Chunks, promoted.Chunks, "the object's data stays on it")
	assert.Contains(t, promoted.Extended, s3_constants.SeaweedFSPrefixObject)
	// Expiring the entry deletes the directory row on its own and strands the keys
	// under it, so the promotion gives up the lazy TTL.
	assert.Zero(t, promoted.Attr.TtlSec)
}

// TestPrefixObjectKeepsDirectoryAttributes covers an object landing on a
// directory that other keys nest under: the object's data replaces the object
// slot while the directory keeps its own mode and owner — but not fields a
// marker left behind, which belong to the object the marker held.
func TestPrefixObjectKeepsDirectoryAttributes(t *testing.T) {
	f, store := newTestFilerWithStubStore(t)
	ctx := context.Background()

	dirPath := util.FullPath("/buckets/bkt/a/foo")
	require.NoError(t, store.InsertEntry(ctx, &Entry{
		FullPath: dirPath,
		Attr: Attr{
			Mode:     os.ModeDir | 0o700,
			Uid:      1000,
			Gid:      1001,
			UserName: "dirowner",
		},
		Extended: map[string][]byte{s3_constants.SeaweedFSSSES3Key: []byte("stale")},
	}))

	marked := &Entry{
		FullPath: dirPath,
		Attr: Attr{
			Mode: os.ModeDir | 0o771,
			Uid:  filer_pb.OS_UID,
			Gid:  filer_pb.OS_GID,
		},
		Chunks:   []*filer_pb.FileChunk{{FileId: "1,02", Size: 3}},
		Extended: map[string][]byte{s3_constants.SeaweedFSPrefixObject: []byte("true")},
	}
	require.NoError(t, f.CreateEntry(ctx, marked, nil, false, false, nil, false, f.MaxFilenameLength))

	found, err := store.FindEntry(ctx, dirPath)
	require.NoError(t, err)
	require.NotNil(t, found)
	assert.Equal(t, os.ModeDir|0o700, found.Attr.Mode, "the directory keeps its own mode")
	assert.Equal(t, uint32(1000), found.Attr.Uid)
	assert.Equal(t, uint32(1001), found.Attr.Gid)
	assert.Equal(t, "dirowner", found.Attr.UserName)
	assert.NotContains(t, found.Extended, s3_constants.SeaweedFSSSES3Key,
		"the marker's encryption fields must not leak onto the plaintext object")
	assert.Equal(t, marked.Chunks, found.Chunks, "the object's data still lands")
}

// The object "dir" is not stored over the marker "dir/", which is another object. Over
// every other directory it is, and a replicated entry is stored as its source has it.
func TestPrefixObjectLeavesDirectoryMarker(t *testing.T) {
	mark := map[string][]byte{s3_constants.SeaweedFSPrefixObject: []byte("true")}
	for _, tc := range []struct {
		name       string
		existing   Entry
		replicated bool
		refused    bool
	}{
		{name: "empty marker", existing: Entry{Attr: Attr{Mime: s3_constants.FolderMimeType}}, refused: true},
		{name: "marker with a body", existing: Entry{Attr: Attr{Mime: "text/plain"}, Content: []byte("body")}, refused: true},
		{name: "replicated over a marker", existing: Entry{Attr: Attr{Mime: s3_constants.FolderMimeType}}, replicated: true},
		{name: "plain directory"},
		{name: "prefix object", existing: Entry{Attr: Attr{Mime: "text/plain"}, Extended: mark}},
		{name: "promoted file without a mark", existing: Entry{Attr: Attr{Mime: "text/plain"}, Chunks: []*filer_pb.FileChunk{{FileId: "1,03", Size: 3}}}},
		{name: "promoted inline file without a mark", existing: Entry{Attr: Attr{Mime: "text/plain", FileSize: 3}, Content: []byte("abc")}},
		{name: "data kept only remotely", existing: Entry{Attr: Attr{Mime: "text/plain"}, Remote: &filer_pb.RemoteEntry{RemoteSize: 3}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, store := newTestFilerWithStubStore(t)
			ctx := context.Background()
			existing := tc.existing
			existing.FullPath, existing.Mode = "/buckets/bkt/dir", os.ModeDir|0o755
			require.NoError(t, store.InsertEntry(ctx, &existing))
			object := &Entry{
				FullPath: existing.FullPath,
				Attr:     Attr{Mode: os.ModeDir | 0o771},
				Chunks:   []*filer_pb.FileChunk{{FileId: "1,02", Size: 3}},
				Extended: map[string][]byte{s3_constants.SeaweedFSPrefixObject: []byte("true")},
			}

			err := f.CreateEntry(ctx, object, nil, false, tc.replicated, nil, false, f.MaxFilenameLength)

			found, findErr := store.FindEntry(ctx, existing.FullPath)
			require.NoError(t, findErr)
			if tc.refused {
				require.ErrorIs(t, err, filer_pb.ErrExistingIsDirectory)
				assert.Equal(t, tc.existing.Mime, found.Mime)
				assert.Equal(t, tc.existing.Content, found.Content)
				assert.Empty(t, found.Chunks)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, object.Chunks, found.Chunks)
		})
	}
}

// TestExpiredDirectoryIsNotDeletedOnRead pins the other half: a TTL an older build
// left on a promoted directory must not take the keys under it with it.
func TestExpiredDirectoryIsNotDeletedOnRead(t *testing.T) {
	f, store := newTestFilerWithStubStore(t)
	ctx := context.Background()

	dirPath := util.FullPath("/buckets/bkt/a/foo")
	expired := time.Now().Add(-2 * time.Hour)
	require.NoError(t, store.InsertEntry(ctx, &Entry{
		FullPath: dirPath,
		Attr: Attr{
			Mode:   os.ModeDir | 0o755,
			Crtime: expired,
			Mtime:  expired,
			TtlSec: 60,
		},
		Extended: map[string][]byte{s3_constants.SeaweedFSExpiresS3: []byte("true")},
	}))
	nested := &Entry{FullPath: dirPath + "/bar", Attr: Attr{Mode: 0o644}}
	require.NoError(t, store.InsertEntry(ctx, nested))

	found, err := f.FindEntry(ctx, dirPath)
	require.NoError(t, err)
	require.NotNil(t, found, "deleting it here would leave the nested key unreachable")

	stillThere, err := store.FindEntry(ctx, nested.FullPath)
	require.NoError(t, err)
	require.NotNil(t, stillThere)
}

// TestExpiredFileIsDeletedOnRead pins the native cache-TTL path: regular
// entries become invisible and their metadata row is removed without a
// cache-specific transaction or reverse Volume index.
func TestExpiredFileIsDeletedOnRead(t *testing.T) {
	f, store := newTestFilerWithStubStore(t)
	ctx := context.Background()

	filePath := util.FullPath("/buckets/lmcache/expired")
	expired := time.Now().Add(-2 * time.Hour)
	require.NoError(t, store.InsertEntry(ctx, &Entry{
		FullPath: filePath,
		Attr: Attr{
			Mode:   0o644,
			Crtime: expired,
			Mtime:  expired,
			TtlSec: 60,
		},
		Chunks: []*filer_pb.FileChunk{{FileId: "7,01", Size: 4}},
	}))

	found, err := f.FindEntry(ctx, filePath)
	require.ErrorIs(t, err, filer_pb.ErrNotFound)
	require.Nil(t, found)

	_, err = store.FindEntry(ctx, filePath)
	require.ErrorIs(t, err, filer_pb.ErrNotFound,
		"native TTL lookup should remove the expired metadata row")
}

func TestListDirectoryEntriesContextCanceled(t *testing.T) {
	f, store := newTestFilerWithStubStore(t)
	ctx := context.Background()

	require.NoError(t, store.InsertEntry(ctx, &Entry{
		FullPath: util.FullPath("/dir/file1.txt"),
		Attr:     Attr{Mode: 0o644},
	}))

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()

	_, _, err := f.doListDirectoryEntries(canceledCtx, util.FullPath("/dir"), "", false, 10, "", func(entry *Entry) (bool, error) {
		return true, nil
	})
	require.Error(t, err)
	assert.ErrorContains(t, err, "context canceled")
}
