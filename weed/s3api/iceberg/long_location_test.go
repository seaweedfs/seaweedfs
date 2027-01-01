package iceberg

import (
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/require"
)

// A table that is stored under a longer path than new ones can have is read.
func TestStoredLocationCanBeLongerThanAKey(t *testing.T) {
	table := "ns/" + strings.Repeat("t", s3_constants.MaxS3ObjectKeyLength)
	got, err := metadataLocationPath("bucket", "s3://bucket/"+table+"/metadata/v1.metadata.json")
	require.NoError(t, err)
	require.Equal(t, table, got)
}
