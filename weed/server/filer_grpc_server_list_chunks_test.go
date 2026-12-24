package weed_server

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/require"
)

func TestListEntriesChunksAsETag(t *testing.T) {
	store := newRenameTestStore()
	store.entries["/buckets/b"] = newDirectoryEntry("/buckets/b", 1)
	stored := newFileEntry("/buckets/b/file", 2)
	stored.Extended = map[string][]byte{"user.k": []byte("v")}
	stored.Chunks = []*filer_pb.FileChunk{
		{FileId: "3,0144b2c8a1", Offset: 0, Size: 4, ETag: "4vxxTEcn7pOV8yTNLn8zHw=="},
		{FileId: "3,0244b2c8a1", Offset: 4, Size: 2, ETag: "8nNXgQbVpRwCgHPkGWK9CQ=="},
	}
	store.entries["/buckets/b/file"] = stored
	fs := &FilerServer{filer: newRenameTestFiler(t, recursiveListStore{store}), option: &FilerOption{DirListingLimit: 1000}}

	list := func(chunksAsETag bool) *filer_pb.Entry {
		stream := &captureListStream{}
		require.NoError(t, fs.ListEntries(&filer_pb.ListEntriesRequest{Directory: "/buckets/b", ChunksAsEtag: chunksAsETag}, stream))
		require.Len(t, stream.responses, 1)
		return stream.responses[0].Entry
	}
	listRecursive := func(chunksAsETag bool) *filer_pb.Entry {
		stream := &captureRecursiveStream{}
		require.NoError(t, fs.ListEntriesRecursive(&filer_pb.ListEntriesRecursiveRequest{Directory: "/buckets/b", ChunksAsEtag: chunksAsETag}, stream))
		require.Len(t, stream.entries, 1)
		return stream.entries[0]
	}
	for name, list := range map[string]func(bool) *filer_pb.Entry{"directory": list, "recursive": listRecursive} {
		t.Run(name, func(t *testing.T) {
			entry := list(true)
			require.Empty(t, entry.Chunks)
			require.Equal(t, uint64(6), entry.Attributes.FileSize)
			require.Equal(t, filer.ETagChunks(stored.Chunks), string(entry.Extended[s3_constants.ExtETagKey]))
			require.Equal(t, "v", string(entry.Extended["user.k"]))

			require.Len(t, list(false).Chunks, 2, "chunks not asked to be left out")
			require.Len(t, stored.Chunks, 2)
			require.Equal(t, map[string][]byte{"user.k": []byte("v")}, stored.Extended, "the store's entry is left alone")
		})
	}
}
