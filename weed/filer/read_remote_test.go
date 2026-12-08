package filer

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/stretchr/testify/assert"
	"google.golang.org/protobuf/proto"
)

func TestMergeRemoteContentEncoding(t *testing.T) {
	merged := MergeRemoteContentEncoding(&filer_pb.RemoteEntry{RemoteContentEncoding: proto.String("zstd")}, nil)
	assert.Equal(t, []byte("zstd"), merged["Content-Encoding"])

	// existing keys are preserved, the encoding is overwritten from remote
	merged = MergeRemoteContentEncoding(&filer_pb.RemoteEntry{RemoteContentEncoding: proto.String("gzip")}, map[string][]byte{
		"Content-Encoding": []byte("zstd"),
		"x-amz-meta-foo":   []byte("bar"),
	})
	assert.Equal(t, []byte("gzip"), merged["Content-Encoding"])
	assert.Equal(t, []byte("bar"), merged["x-amz-meta-foo"])

	// an unreported encoding (S3 listings) leaves a locally set value alone
	local := map[string][]byte{"Content-Encoding": []byte("zstd")}
	merged = MergeRemoteContentEncoding(&filer_pb.RemoteEntry{}, local)
	assert.Equal(t, []byte("zstd"), merged["Content-Encoding"])

	// an authoritatively empty one removes it
	merged = MergeRemoteContentEncoding(&filer_pb.RemoteEntry{RemoteContentEncoding: proto.String("")}, local)
	assert.NotContains(t, merged, "Content-Encoding")

	assert.Nil(t, MergeRemoteContentEncoding(nil, nil))
	assert.Nil(t, MergeRemoteContentEncoding(&filer_pb.RemoteEntry{RemoteContentEncoding: proto.String("")}, nil))
}

// A cut keeps the remote size out of the file size even when the entry's
// mtime is older than the remote object's, until the remote object changes.
func TestFileSizeOfRemoteCutEntry(t *testing.T) {
	entry := &filer_pb.Entry{
		Attributes:  &filer_pb.FuseAttributes{Mtime: 1},
		RemoteEntry: &filer_pb.RemoteEntry{RemoteETag: "e1", RemoteMtime: 2, RemoteSize: 10},
	}
	assert.Equal(t, uint64(10), FileSize(entry))

	entry.MarkRemoteCut()
	assert.Equal(t, uint64(0), FileSize(entry))
	entry.Attributes.FileSize = 4
	assert.Equal(t, uint64(4), FileSize(entry))

	entry.RemoteEntry = &filer_pb.RemoteEntry{RemoteETag: "e2", RemoteMtime: 3, RemoteSize: 20}
	assert.Equal(t, uint64(20), FileSize(entry))
}
