package example

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	v2aws "github.com/aws/aws-sdk-go-v2/aws"
	v2credentials "github.com/aws/aws-sdk-go-v2/credentials"
	v2s3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/iam"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func s3ErrorCode(err error) string {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		return apiErr.ErrorCode()
	}
	return ""
}

func TestS3BucketDefaultStorageClass(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	cluster, err := startMiniCluster(t)
	require.NoError(t, err)
	defer cluster.Stop()

	ctx := context.Background()
	client := newS3V2Client(cluster)
	bucket := createTestBucket(t, cluster, "test-default-class-")
	otherBucket := createTestBucket(t, cluster, "test-default-class-src-")

	getDefault := func(t *testing.T) types.BucketDefaultStorageClass {
		t.Helper()
		out, err := client.GetBucketDefaultStorageClass(ctx, &v2s3.GetBucketDefaultStorageClassInput{Bucket: v2aws.String(bucket)})
		require.NoError(t, err)
		require.NotNil(t, out.DefaultStorageClassConfiguration)
		return out.DefaultStorageClassConfiguration.DefaultStorageClass
	}
	putDefault := func(sc types.BucketDefaultStorageClass) error {
		_, err := client.PutBucketDefaultStorageClass(ctx, &v2s3.PutBucketDefaultStorageClassInput{
			Bucket:                           v2aws.String(bucket),
			DefaultStorageClassConfiguration: &types.DefaultStorageClassConfiguration{DefaultStorageClass: sc},
		})
		return err
	}
	put := func(t *testing.T, b, key string, sc types.StorageClass) {
		t.Helper()
		_, err := client.PutObject(ctx, &v2s3.PutObjectInput{Bucket: v2aws.String(b), Key: v2aws.String(key), Body: strings.NewReader("data"), StorageClass: sc})
		require.NoError(t, err)
	}
	classOf := func(t *testing.T, key string) types.StorageClass {
		t.Helper()
		out, err := client.HeadObject(ctx, &v2s3.HeadObjectInput{Bucket: v2aws.String(bucket), Key: v2aws.String(key)})
		require.NoError(t, err)
		return out.StorageClass
	}

	t.Run("unset default reads STANDARD", func(t *testing.T) {
		assert.Equal(t, types.BucketDefaultStorageClassStandard, getDefault(t))
	})

	put(t, bucket, "before.txt", "")

	t.Run("unsupported class is rejected", func(t *testing.T) {
		err := putDefault("GLACIER")
		require.Error(t, err)
		assert.Equal(t, "InvalidStorageClass", s3ErrorCode(err))
		assert.Equal(t, types.BucketDefaultStorageClassStandard, getDefault(t))
	})

	require.NoError(t, putDefault(types.BucketDefaultStorageClassIntelligentTiering))

	t.Run("default is stored in the bucket entry", func(t *testing.T) {
		assert.Equal(t, types.BucketDefaultStorageClassIntelligentTiering, getDefault(t))
		resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/buckets/%s?metadata=true", cluster.filerPort, bucket))
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		var entry struct{ Extended map[string][]byte }
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&entry))
		assert.Equal(t, "INTELLIGENT_TIERING", string(entry.Extended["Seaweed-X-Amz-Default-Storage-Class"]))
	})

	t.Run("put without a class takes the default", func(t *testing.T) {
		put(t, bucket, "plain.txt", "")
		assert.Equal(t, types.StorageClassIntelligentTiering, classOf(t, "plain.txt"))
	})

	t.Run("explicit class wins", func(t *testing.T) {
		put(t, bucket, "ia.txt", types.StorageClassStandardIa)
		assert.Equal(t, types.StorageClassStandardIa, classOf(t, "ia.txt"))
		put(t, bucket, "standard.txt", types.StorageClassStandard)
		assert.NotEqual(t, types.StorageClassIntelligentTiering, classOf(t, "standard.txt"))
	})

	t.Run("multipart upload keeps the class from initiation", func(t *testing.T) {
		created, err := client.CreateMultipartUpload(ctx, &v2s3.CreateMultipartUploadInput{Bucket: v2aws.String(bucket), Key: v2aws.String("mpu.bin")})
		require.NoError(t, err)
		require.NoError(t, putDefault(types.BucketDefaultStorageClassStandard))
		part, err := client.UploadPart(ctx, &v2s3.UploadPartInput{
			Bucket: v2aws.String(bucket), Key: v2aws.String("mpu.bin"), UploadId: created.UploadId,
			PartNumber: v2aws.Int32(1), Body: strings.NewReader("only part"),
		})
		require.NoError(t, err)
		_, err = client.CompleteMultipartUpload(ctx, &v2s3.CompleteMultipartUploadInput{
			Bucket: v2aws.String(bucket), Key: v2aws.String("mpu.bin"), UploadId: created.UploadId,
			MultipartUpload: &types.CompletedMultipartUpload{Parts: []types.CompletedPart{{PartNumber: v2aws.Int32(1), ETag: part.ETag}}},
		})
		require.NoError(t, err)
		require.NoError(t, putDefault(types.BucketDefaultStorageClassIntelligentTiering))
		assert.Equal(t, types.StorageClassIntelligentTiering, classOf(t, "mpu.bin"))
	})

	t.Run("copy takes the destination default unless it names a class", func(t *testing.T) {
		put(t, otherBucket, "src.txt", types.StorageClassStandardIa)
		source := v2aws.String(otherBucket + "/src.txt")
		_, err := client.CopyObject(ctx, &v2s3.CopyObjectInput{Bucket: v2aws.String(bucket), Key: v2aws.String("copied.txt"), CopySource: source})
		require.NoError(t, err)
		assert.Equal(t, types.StorageClassIntelligentTiering, classOf(t, "copied.txt"))
		_, err = client.CopyObject(ctx, &v2s3.CopyObjectInput{Bucket: v2aws.String(bucket), Key: v2aws.String("copied-ia.txt"), CopySource: source, StorageClass: types.StorageClassStandardIa})
		require.NoError(t, err)
		assert.Equal(t, types.StorageClassStandardIa, classOf(t, "copied-ia.txt"))
	})

	t.Run("changing the default leaves existing objects alone", func(t *testing.T) {
		require.NoError(t, putDefault(types.BucketDefaultStorageClassIntelligentTiering))
		put(t, bucket, "tiered.txt", "")
		assert.Empty(t, classOf(t, "before.txt"))
		require.NoError(t, putDefault(types.BucketDefaultStorageClassStandard))
		assert.Equal(t, types.BucketDefaultStorageClassStandard, getDefault(t))
		assert.Equal(t, types.StorageClassIntelligentTiering, classOf(t, "tiered.txt"))
		put(t, bucket, "after.txt", "")
		assert.Empty(t, classOf(t, "after.txt"))
	})

	t.Run("each API needs its own grant", func(t *testing.T) {
		require.NoError(t, putDefault(types.BucketDefaultStorageClassStandard))
		sess, err := session.NewSession(cluster.s3Client.Config.Copy())
		require.NoError(t, err)
		iamClient := iam.New(sess)
		userName := "default-class-user"
		_, err = iamClient.CreateUser(&iam.CreateUserInput{UserName: aws.String(userName)})
		require.NoError(t, err)
		key, err := iamClient.CreateAccessKey(&iam.CreateAccessKeyInput{UserName: aws.String(userName)})
		require.NoError(t, err)
		userClient := v2s3.New(client.Options(), func(o *v2s3.Options) {
			o.Credentials = v2credentials.NewStaticCredentialsProvider(aws.StringValue(key.AccessKey.AccessKeyId), aws.StringValue(key.AccessKey.SecretAccessKey), "")
		})
		attach := func(name, action string) {
			doc := fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"%s","Resource":"arn:aws:s3:::%s"}]}`, action, bucket)
			created, err := iamClient.CreatePolicy(&iam.CreatePolicyInput{PolicyName: aws.String(name), PolicyDocument: aws.String(doc)})
			require.NoError(t, err)
			_, err = iamClient.AttachUserPolicy(&iam.AttachUserPolicyInput{UserName: aws.String(userName), PolicyArn: created.Policy.Arn})
			require.NoError(t, err)
		}
		userPut := func() error {
			_, err := userClient.PutBucketDefaultStorageClass(ctx, &v2s3.PutBucketDefaultStorageClassInput{
				Bucket:                           v2aws.String(bucket),
				DefaultStorageClassConfiguration: &types.DefaultStorageClassConfiguration{DefaultStorageClass: types.BucketDefaultStorageClassIntelligentTiering},
			})
			return err
		}

		attach("default-class-get", "s3:GetBucketDefaultStorageClass")
		require.Eventually(t, func() bool {
			_, err := userClient.GetBucketDefaultStorageClass(ctx, &v2s3.GetBucketDefaultStorageClassInput{Bucket: v2aws.String(bucket)})
			return err == nil
		}, 10*time.Second, 200*time.Millisecond)
		err = userPut()
		require.Error(t, err)
		assert.Equal(t, "AccessDenied", s3ErrorCode(err))
		assert.Equal(t, types.BucketDefaultStorageClassStandard, getDefault(t))

		attach("default-class-put", "s3:PutBucketDefaultStorageClass")
		require.Eventually(t, func() bool { return userPut() == nil }, 10*time.Second, 200*time.Millisecond)
		assert.Equal(t, types.BucketDefaultStorageClassIntelligentTiering, getDefault(t))
	})
}
