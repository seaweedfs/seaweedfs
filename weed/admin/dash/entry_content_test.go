package dash

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/stretchr/testify/require"
)

// A file that is known to be too large is refused before any of it is read:
// there is no master to ask for the volumes of its chunks.
func TestMetadataFileThatIsTooLargeIsNotRead(t *testing.T) {
	const size = icebergPreviewMaxMetaBytes + 1
	s := newBucketTestAdmin(t, &bucketTestFiler{entries: map[string]*filer_pb.Entry{
		"/buckets/chunks": {Name: "chunks", Attributes: &filer_pb.FuseAttributes{FileSize: size},
			Chunks: []*filer_pb.FileChunk{{FileId: "1,01", Size: size}}},
	}})
	_, err := s.readFilerFileContent(t.Context(), "/buckets/chunks")
	require.ErrorContains(t, err, "file too large to load")
}
