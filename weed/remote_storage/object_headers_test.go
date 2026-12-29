package remote_storage

import (
	"testing"

	"github.com/stretchr/testify/require"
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
