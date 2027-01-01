package lance

import (
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/require"
)

func TestLocationIsNoLongerThanAKey(t *testing.T) {
	longest := "s3://bucket/ns/" + strings.Repeat("t", s3_constants.MaxS3ObjectKeyLength-3)
	require.NoError(t, confineLocation("bucket", longest))
	require.Error(t, confineLocation("bucket", longest+"t"))
}
