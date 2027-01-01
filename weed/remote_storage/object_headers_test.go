package remote_storage

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

func TestToMetadataSkipsInvalidHeaderNames(t *testing.T) {
	metadata := ToMetadata(map[string][]byte{
		"X-Amz-Meta-Good":     []byte("yes"),
		"X-Amz-Meta-bad key":  []byte("space"),
		"X-Amz-Meta-bad\nkey": []byte("newline"),
	})
	require.Len(t, metadata, 1)
	require.Equal(t, "yes", *metadata["good"])
}

func TestToMetadataPrefersCanonicalKeyOnCaseCollision(t *testing.T) {
	for i := 0; i < 20; i++ {
		metadata := ToMetadata(map[string][]byte{
			"x-amz-meta-project": []byte("legacy"),
			"X-Amz-Meta-Project": []byte("canonical"),
			"X-Amz-Meta-project": []byte("mixed"),
		})
		require.Len(t, metadata, 1)
		require.Equal(t, "canonical", *metadata["project"])
	}
}

func TestToMetadataLeavesOutTheExtractRequest(t *testing.T) {
	for _, key := range []string{
		s3_constants.AmzMetaSnowballAutoExtract,
		"x-amz-meta-snowball-auto-extract",
		"X-Amz-Meta-snowball-Auto-extract",
	} {
		metadata := ToMetadata(map[string][]byte{
			key:                  []byte("true"),
			"X-Amz-Meta-Project": []byte("alpha"),
		})
		require.Len(t, metadata, 1, key)
		require.Equal(t, "alpha", *metadata["project"])
	}
}
