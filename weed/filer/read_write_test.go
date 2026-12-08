package filer

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Rewriting identical inline content must not issue UpdateEntry: each one is a
// metadata event the local meta log persists to /topics/.system/log, and a
// client that rewrites the same config on a timer (e.g. the operator's 5-minute
// resync) keeps the volumes growing on an otherwise idle cluster.
func TestSaveInsideFilerSkipsIdenticalContent(t *testing.T) {
	ctx := context.Background()
	client := newFakeFilerConfClient()

	require.NoError(t, SaveInsideFiler(ctx, client, DirectoryEtcSeaweedFS, "a.json", []byte("v1")))
	require.Equal(t, 0, client.updateCalls)

	require.NoError(t, SaveInsideFiler(ctx, client, DirectoryEtcSeaweedFS, "a.json", []byte("v1")))
	assert.Equal(t, 0, client.updateCalls)

	require.NoError(t, SaveInsideFiler(ctx, client, DirectoryEtcSeaweedFS, "a.json", []byte("v2")))
	assert.Equal(t, 1, client.updateCalls)

	content, err := ReadInsideFiler(ctx, client, DirectoryEtcSeaweedFS, "a.json")
	require.NoError(t, err)
	assert.Equal(t, []byte("v2"), content)
}

// A legacy entry holding identical bytes but no Md5 still gets one write to
// stamp the hash that IF_ETAG_MATCH conditional writes key off; later
// identical writes skip.
func TestSaveInsideFilerStampsMd5OnLegacyEntry(t *testing.T) {
	ctx := context.Background()
	client := newFakeFilerConfClient()
	client.entries[client.key(DirectoryEtcSeaweedFS, "b.json")] = &filer_pb.Entry{
		Name:       "b.json",
		Content:    []byte("v1"),
		Attributes: &filer_pb.FuseAttributes{},
	}

	require.NoError(t, SaveInsideFiler(ctx, client, DirectoryEtcSeaweedFS, "b.json", []byte("v1")))
	assert.Equal(t, 1, client.updateCalls)

	require.NoError(t, SaveInsideFiler(ctx, client, DirectoryEtcSeaweedFS, "b.json", []byte("v1")))
	assert.Equal(t, 1, client.updateCalls)
}

// An entry a mount, WebDAV or SFTP wrote holds its bytes in chunks. Saving
// inline content over it must drop them: left beside the new content, they
// are an older version of the file that the filer's HTTP GET, SFTP and S3
// serve, while the filer itself loads the new content.
func TestSaveInsideFilerDropsChunks(t *testing.T) {
	ctx := context.Background()
	client := newFakeFilerConfClient()
	old := &filer_pb.FileChunk{FileId: "3,01637037d6", Size: 2 << 20}
	client.entries[client.key(DirectoryEtcSeaweedFS, "c.json")] = &filer_pb.Entry{
		Name:       "c.json",
		Chunks:     []*filer_pb.FileChunk{old},
		Attributes: &filer_pb.FuseAttributes{FileSize: 2 << 20},
	}

	require.NoError(t, SaveInsideFiler(ctx, client, DirectoryEtcSeaweedFS, "c.json", []byte("v2")))

	stored := client.entries[client.key(DirectoryEtcSeaweedFS, "c.json")]
	assert.Empty(t, stored.GetChunks())
	assert.Equal(t, []byte("v2"), stored.Content)
	assert.Equal(t, uint64(2), FileSize(stored))
}

// The same holds when the content is already the one being saved: an entry
// left with both by an earlier write is repaired, not skipped.
func TestSaveInsideFilerDropsChunksBesideIdenticalContent(t *testing.T) {
	ctx := context.Background()
	client := newFakeFilerConfClient()
	client.entries[client.key(DirectoryEtcSeaweedFS, "d.json")] = &filer_pb.Entry{
		Name:       "d.json",
		Content:    []byte("v1"),
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 2 << 20}},
		Attributes: &filer_pb.FuseAttributes{FileSize: 2 << 20, Md5: util.Md5([]byte("v1"))},
	}

	require.NoError(t, SaveInsideFiler(ctx, client, DirectoryEtcSeaweedFS, "d.json", []byte("v1")))

	assert.Equal(t, 1, client.updateCalls)
	stored := client.entries[client.key(DirectoryEtcSeaweedFS, "d.json")]
	assert.Empty(t, stored.GetChunks())
	assert.Equal(t, uint64(2), FileSize(stored))
}
