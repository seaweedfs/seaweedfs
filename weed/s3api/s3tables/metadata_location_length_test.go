package s3tables

import (
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/require"
)

func TestMetadataLocationIsNoLongerThanAKey(t *testing.T) {
	longest := "s3://bucket/ns/" + strings.Repeat("t", s3_constants.MaxS3ObjectKeyLength-3)
	_, err := validateMetadataLocationShape(longest, "bucket")
	require.NoError(t, err)
	_, err = validateMetadataLocationShape(longest+"t", "bucket")
	require.Error(t, err)
}
