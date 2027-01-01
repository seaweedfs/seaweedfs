package dash

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
)

// The admin server changes one setting of a bucket and keeps what was set meanwhile.
func TestAdminChangesOneBucketSettingOnly(t *testing.T) {
	const metadata = `{"name":"bucket","ownerAccountId":"old","ownerIdentity":"bob","format":"ICEBERG","encryptionConfiguration":{"sseAlgorithm":"AES256"}}`
	for name, tt := range map[string]struct {
		set   func(admin *AdminServer) error
		check func(t *testing.T, bucket *filer_pb.Entry)
	}{
		"quota": {func(admin *AdminServer) error { return admin.SetBucketQuota("bucket", 5, true) }, func(t *testing.T, bucket *filer_pb.Entry) {
			assert.EqualValues(t, 5, bucket.Quota)
			assert.JSONEq(t, metadata, string(bucket.Extended[s3tables.ExtendedKeyMetadata]))
		}},
		"owner": {func(admin *AdminServer) error { return admin.SetBucketOwner("bucket", "alice") }, func(t *testing.T, bucket *filer_pb.Entry) {
			assert.EqualValues(t, 7, bucket.Quota)
			assert.Equal(t, "alice", string(bucket.Extended[s3_constants.AmzIdentityId]))
			assert.JSONEq(t, metadata, string(bucket.Extended[s3tables.ExtendedKeyMetadata]))
		}},
		"table bucket owner": {func(admin *AdminServer) error {
			return admin.SetTableBucketOwner(context.Background(), "bucket", "alice")
		}, func(t *testing.T, bucket *filer_pb.Entry) {
			assert.EqualValues(t, 7, bucket.Quota)
			assert.JSONEq(t, `{"name":"bucket","ownerAccountId":"alice","format":"ICEBERG","encryptionConfiguration":{"sseAlgorithm":"AES256"}}`,
				string(bucket.Extended[s3tables.ExtendedKeyMetadata]))
		}},
	} {
		t.Run(name, func(t *testing.T) {
			filer := s3tablestest.Start(t)
			admin := &AdminServer{
				grpcDialOption:       grpc.WithTransportCredentials(insecure.NewCredentials()),
				cachedFilers:         []string{string(dashAuthAddress(filer.Address))},
				lastFilerUpdate:      time.Now(),
				filerCacheExpiration: time.Hour,
			}
			filer.Put("/buckets", "bucket", map[string][]byte{s3tables.ExtendedKeyMetadata: []byte(metadata), "s3-bucket-policy": []byte("{}")})
			filer.BeforeUpdate = func() {
				_, err := filer.Client.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: "/buckets", Entry: &filer_pb.Entry{
					Name: "bucket", IsDirectory: true, Quota: 7, Content: []byte("tags"),
					Extended: map[string][]byte{s3tables.ExtendedKeyMetadata: []byte(metadata), "another-setting": []byte("new")},
				}})
				require.NoError(t, err)
			}

			require.NoError(t, tt.set(admin))

			bucket := filer.Get("/buckets", "bucket")
			assert.Equal(t, "tags", string(bucket.Content))
			assert.Equal(t, "new", string(bucket.Extended["another-setting"]))
			assert.NotContains(t, bucket.Extended, "s3-bucket-policy")
			tt.check(t, bucket)
		})
	}
}
