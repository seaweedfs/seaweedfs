package s3tables

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// A table bucket also has settings of the S3 API. The policy of the catalog is
// written next to the ones that are there by then.
func TestTableBucketPolicyKeepsTheSettingsMadeMeanwhile(t *testing.T) {
	fs, m := startEmptyBucket(t)
	fs.BeforeUpdate = func() {
		bucket := proto.Clone(fs.Get(TablesPath, renameTestBucket)).(*filer_pb.Entry)
		bucket.Extended["s3-bucket-policy"] = []byte("{}")
		bucket.Content = []byte("tags")
		bucket.Quota = 7
		_, err := fs.Client.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: TablesPath, Entry: bucket})
		require.NoError(t, err)
	}
	policy := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3tables:GetTableBucket","Resource":"*"}]}`

	code, resp := runHandler(t, m, fs.Client, "PutTableBucketPolicy", &PutTableBucketPolicyRequest{TableBucketARN: mustBucketARN(t), ResourcePolicy: policy})

	require.Equal(t, http.StatusOK, code, "%+v", resp)
	bucket := fs.Get(TablesPath, renameTestBucket)
	assert.Equal(t, policy, string(bucket.Extended[ExtendedKeyPolicy]))
	assert.Equal(t, "{}", string(bucket.Extended["s3-bucket-policy"]))
	assert.Equal(t, "tags", string(bucket.Content))
	assert.EqualValues(t, 7, bucket.Quota)
}
