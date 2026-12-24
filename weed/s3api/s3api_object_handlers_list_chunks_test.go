package s3api

import (
	"crypto/md5"
	"encoding/base64"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// A listing asks the filer to leave out the chunks it takes only a size and an
// ETag from. What it lists must be the same as with the chunks.
func TestListEntryIsTheSameWithoutChunks(t *testing.T) {
	sum := md5.Sum([]byte("object"))
	chunk := func(offset int64, data string) *filer_pb.FileChunk {
		chunkSum := md5.Sum([]byte(data))
		return &filer_pb.FileChunk{FileId: "3,0144b2c8a1", Offset: offset, Size: uint64(len(data)), ETag: base64.StdEncoding.EncodeToString(chunkSum[:])}
	}
	one := []*filer_pb.FileChunk{chunk(0, "abcd")}
	two := []*filer_pb.FileChunk{chunk(0, "abcd"), chunk(4, "ef")}

	for _, tc := range []struct {
		name       string
		entry      *filer_pb.Entry
		keepChunks bool
	}{
		{"object with an MD5", &filer_pb.Entry{Chunks: two, Attributes: &filer_pb.FuseAttributes{FileSize: 6, Md5: sum[:]}}, false},
		{"multipart object", &filer_pb.Entry{Chunks: two, Attributes: &filer_pb.FuseAttributes{},
			Extended: map[string][]byte{s3_constants.ExtETagKey: []byte("0cc175b9c0f1b6a831c399e269772661-2")}}, false},
		{"file of one chunk written through a mount", &filer_pb.Entry{Chunks: one, Attributes: &filer_pb.FuseAttributes{FileSize: 4}}, false},
		{"file of two chunks written through a mount", &filer_pb.Entry{Chunks: two, Attributes: &filer_pb.FuseAttributes{FileSize: 6},
			Extended: map[string][]byte{s3_constants.AmzStorageClass: []byte("STANDARD_IA")}}, false},
		{"file extended past its chunks", &filer_pb.Entry{Chunks: one, Attributes: &filer_pb.FuseAttributes{FileSize: 100}}, false},
		{"empty stored ETag", &filer_pb.Entry{Chunks: two, Attributes: &filer_pb.FuseAttributes{},
			Extended: map[string][]byte{s3_constants.ExtETagKey: {}}}, false},
		{"chunk without an ETag", &filer_pb.Entry{Chunks: []*filer_pb.FileChunk{{FileId: "3,0144b2c8a1", Size: 4}},
			Attributes: &filer_pb.FuseAttributes{FileSize: 4}}, true},
		{"empty file", &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}}, false},
		{"inline content", &filer_pb.Entry{Content: []byte("abcd"), Attributes: &filer_pb.FuseAttributes{FileSize: 4}}, false},
		{"cached remote object", &filer_pb.Entry{Chunks: one, Attributes: &filer_pb.FuseAttributes{FileSize: 4},
			RemoteEntry: &filer_pb.RemoteEntry{RemoteETag: "remote", RemoteSize: 4, LastLocalSyncTsNs: 1}}, true},
		{"remote object overwritten here", &filer_pb.Entry{Chunks: one, Attributes: &filer_pb.FuseAttributes{FileSize: 4},
			RemoteEntry: &filer_pb.RemoteEntry{RemoteETag: "remote", RemoteSize: 4}}, true},
		{"file promoted to a directory", &filer_pb.Entry{IsDirectory: true, Chunks: two, Attributes: &filer_pb.FuseAttributes{FileSize: 6}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.entry.Name = "key"
			s3a := &S3ApiServer{option: &S3ApiServerOption{BucketsPath: "/buckets"}}
			list := func(entry *filer_pb.Entry) ListEntry {
				return newListEntry(s3a, entry, "", "/buckets/b", "key", "/buckets/b/", true, false, false)
			}
			listed := proto.Clone(tc.entry).(*filer_pb.Entry)
			filer.ChunksToETag(listed)
			require.Equal(t, list(tc.entry), list(listed))
			require.Equal(t, tc.entry.IsPrefixObject(), listed.IsPrefixObject())
			if tc.keepChunks {
				require.True(t, proto.Equal(tc.entry, listed))
			} else {
				require.Empty(t, listed.Chunks)
			}
		})
	}
}
