package filer

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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

// A file a mount, WebDAV or SFTP wrote holds its bytes only in chunks.
// ReadInsideFiler must not return it as empty: a caller that changes what it
// read and saves it back would replace the whole file with its own change.
func TestReadInsideFilerRefusesChunkOnlyEntry(t *testing.T) {
	ctx := context.Background()
	client := newFakeFilerConfClient()
	client.entries[client.key(DirectoryEtcSeaweedFS, "e.json")] = &filer_pb.Entry{
		Name:       "e.json",
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 2 << 20}},
		Attributes: &filer_pb.FuseAttributes{FileSize: 2 << 20},
	}

	_, err := ReadInsideFiler(ctx, client, DirectoryEtcSeaweedFS, "e.json")
	assert.ErrorIs(t, err, ErrDataInChunks)
}

// An entry an earlier save left with both content and chunks is read by its
// content, which is what the filer loads, and the next save drops the chunks.
func TestReadInsideFilerReadsContentBesideChunks(t *testing.T) {
	ctx := context.Background()
	client := newFakeFilerConfClient()
	client.entries[client.key(DirectoryEtcSeaweedFS, "f.json")] = &filer_pb.Entry{
		Name:       "f.json",
		Content:    []byte("v1"),
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 2 << 20}},
		Attributes: &filer_pb.FuseAttributes{FileSize: 2 << 20},
	}

	content, err := ReadInsideFiler(ctx, client, DirectoryEtcSeaweedFS, "f.json")
	require.NoError(t, err)
	assert.Equal(t, []byte("v1"), content)
}

// notOwnerFilerConfClient stands for a filer that sends conditional writes on to the
// owner of the file. A refusal comes back as an error then.
type notOwnerFilerConfClient struct{ *fakeFilerConfClient }

func (c notOwnerFilerConfClient) CreateEntry(ctx context.Context, in *filer_pb.CreateEntryRequest, opts ...grpc.CallOption) (*filer_pb.CreateEntryResponse, error) {
	resp, err := c.fakeFilerConfClient.CreateEntry(ctx, in, opts...)
	if resp.GetErrorCode() == filer_pb.FilerError_PRECONDITION_FAILED {
		return nil, status.Error(codes.FailedPrecondition, resp.Error)
	}
	return resp, err
}

func appendTo(line string) func(content []byte) ([]byte, error) {
	return func(content []byte) ([]byte, error) { return append(content, line...), nil }
}

// What another server saves between the read and the save of a change is not lost.
func TestUpdateInsideFilerKeepsOtherChanges(t *testing.T) {
	ctx := context.Background()
	for name, clientOf := range map[string]func(*fakeFilerConfClient) filer_pb.SeaweedFilerClient{
		"owner":     func(c *fakeFilerConfClient) filer_pb.SeaweedFilerClient { return c },
		"not owner": func(c *fakeFilerConfClient) filer_pb.SeaweedFilerClient { return notOwnerFilerConfClient{c} },
	} {
		t.Run(name, func(t *testing.T) {
			fake := newFakeFilerConfClient()
			client, key := clientOf(fake), fake.key(DirectoryEtcSeaweedFS, "a")
			update := func(line string) error {
				return UpdateInsideFiler(ctx, client, DirectoryEtcSeaweedFS, "a", appendTo(line))
			}

			fake.beforeWrite = func() { assert.NoError(t, update("their first\n")) }
			require.NoError(t, update("my first\n"))
			assert.Equal(t, "their first\nmy first\n", string(fake.entries[key].Content), "both create the file")

			fake.entries[key].Extended = map[string][]byte{"user.note": []byte("kept")}
			fake.beforeWrite = func() { assert.NoError(t, update("their second\n")) }
			require.NoError(t, update("my second\n"))
			assert.Equal(t, "their first\nmy first\ntheir second\nmy second\n", string(fake.entries[key].Content), "both change it")
			assert.Equal(t, map[string][]byte{"user.note": []byte("kept")}, fake.entries[key].Extended)

			fake.beforeWrite = func() { delete(fake.entries, key) }
			require.NoError(t, update("mine\n"))
			assert.Equal(t, "mine\n", string(fake.entries[key].Content), "the other one deletes it")
		})
	}
}

func TestUpdateInsideFilerWithNothingToSave(t *testing.T) {
	ctx := context.Background()
	client := newFakeFilerConfClient()
	key := client.key(DirectoryEtcSeaweedFS, "a")
	update := func(update func(content []byte) ([]byte, error)) error {
		return UpdateInsideFiler(ctx, client, DirectoryEtcSeaweedFS, "a", update)
	}
	refuse := func([]byte) ([]byte, error) { return []byte("v2"), errors.New("refused") }
	nothing := func([]byte) ([]byte, error) { return nil, nil }

	assert.EqualError(t, update(refuse), "refused")
	require.NoError(t, update(nothing))
	assert.Empty(t, client.entries)

	require.NoError(t, update(appendTo("v1")))
	client.beforeWrite = func() { t.Error("there is nothing to write") }
	assert.EqualError(t, update(refuse), "refused")
	require.NoError(t, update(nothing))
	require.NoError(t, update(appendTo("")))
	assert.Equal(t, "v1", string(client.entries[key].Content))

	client.entries[key] = &filer_pb.Entry{Name: "a", Chunks: []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 2 << 20}}}
	assert.ErrorIs(t, update(appendTo("v2")), ErrDataInChunks)
}

func TestUpdateInsideFilerGivesUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := newFakeFilerConfClient()
		attempts := 0
		err := UpdateInsideFiler(t.Context(), client, DirectoryEtcSeaweedFS, "a", func(content []byte) ([]byte, error) {
			attempts++
			client.beforeWrite = func() {
				client.entries[client.key(DirectoryEtcSeaweedFS, "a")] = &filer_pb.Entry{Name: "a", Content: fmt.Append(nil, attempts)}
			}
			return []byte("mine"), nil
		})
		assert.ErrorIs(t, err, filer_pb.ErrPreconditionFailed)
		assert.Equal(t, updateInsideFilerAttempts, attempts)
		assert.Equal(t, fmt.Sprint(attempts), string(client.entries[client.key(DirectoryEtcSeaweedFS, "a")].Content))
	})
}

// fakeFilerClient serves a fakeFilerConfClient as a filer_pb.FilerClient.
type fakeFilerClient struct{ *fakeFilerConfClient }

func (c fakeFilerClient) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(c.fakeFilerConfClient)
}
func (c fakeFilerClient) AdjustedUrl(location *filer_pb.Location) string { return location.Url }
func (c fakeFilerClient) GetDataCenter() string                          { return "" }

// Adding or removing a mount reads the mapping, changes it and saves it back. A mapping
// held only in chunks must be refused, not rewritten to hold only the new
// mount while its existing mounts are freed with the chunks.
func TestInsertMountMappingRefusesChunkOnlyMapping(t *testing.T) {
	client := newFakeFilerConfClient()
	key := client.key(DirectoryEtcRemote, REMOTE_STORAGE_MOUNT_FILE)
	chunk := &filer_pb.FileChunk{FileId: "3,01637037d6", Size: 120}
	client.entries[key] = &filer_pb.Entry{
		Name:       REMOTE_STORAGE_MOUNT_FILE,
		Chunks:     []*filer_pb.FileChunk{chunk},
		Attributes: &filer_pb.FuseAttributes{FileSize: 120},
	}

	err := InsertMountMapping(fakeFilerClient{client}, "/buckets/new", &remote_pb.RemoteStorageLocation{Name: "s3", Bucket: "b", Path: "/"})
	require.ErrorIs(t, err, ErrDataInChunks)
	_, err = DeleteMountMapping(fakeFilerClient{client}, "/buckets/old", &remote_pb.RemoteStorageLocation{Name: "s3", Bucket: "b", Path: "/"})
	require.ErrorIs(t, err, ErrDataInChunks)
	assert.Equal(t, 0, client.updateCalls)
	assert.Equal(t, []*filer_pb.FileChunk{chunk}, client.entries[key].GetChunks())
}

// Clearing a bucket's read-only flag reads filer.conf, changes it and saves
// it back. The filer enforces rules held only in chunks, so the read must
// refuse them rather than report the flag as not set.
func TestClearBucketReadOnlyRefusesChunkOnlyFilerConf(t *testing.T) {
	client := newFakeFilerConfClient()
	key := client.key(DirectoryEtcSeaweedFS, FilerConfName)
	chunk := &filer_pb.FileChunk{FileId: "3,01637037d6", Size: 2 << 20}
	client.entries[key] = &filer_pb.Entry{
		Name:       FilerConfName,
		Chunks:     []*filer_pb.FileChunk{chunk},
		Attributes: &filer_pb.FuseAttributes{FileSize: 2 << 20},
	}

	_, err := ClearBucketReadOnly(context.Background(), client, "/buckets", "a")
	require.ErrorIs(t, err, ErrDataInChunks)
	assert.Equal(t, 0, client.updateCalls)
	assert.Equal(t, []*filer_pb.FileChunk{chunk}, client.entries[key].GetChunks())
}
