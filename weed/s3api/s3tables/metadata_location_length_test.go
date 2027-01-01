package s3tables

import (
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/require"
)

func TestNewMetadataLocationIsNoLongerThanAKey(t *testing.T) {
	const file = "/metadata/v1.metadata.json"
	longest := "s3://bucket/ns/" + strings.Repeat("t", s3_constants.MaxS3ObjectKeyLength-len("ns/"+file))
	require.NoError(t, ValidateMetadataLocation(FormatIceberg, longest+file, "bucket", "ns"))
	require.Error(t, ValidateMetadataLocation(FormatIceberg, longest+"t"+file, "bucket", "ns"))

	// a table that is already at a longer location stays there, and moves to no other
	stored := &tableMetadataInternal{MetadataLocation: longest + "t" + file}
	shared := func(string) (bool, error) { return false, nil }
	update := func(location string) error {
		return validateUpdatedMetadataLocation(location, "bucket", "ns", "/buckets/bucket/ns/name", stored, shared)
	}
	require.NoError(t, update(longest+"t/metadata/v2.metadata.json"))
	require.Error(t, update(longest+"u/metadata/v2.metadata.json"))

	// also when another record's directory overlaps with its own
	shared = func(string) (bool, error) { return true, nil }
	require.NoError(t, update(longest+"t/metadata/v2.metadata.json"))
	stored.MetadataLocation = longest + file
	require.NoError(t, update(longest+"/metadata/v10.metadata.json"))
}
