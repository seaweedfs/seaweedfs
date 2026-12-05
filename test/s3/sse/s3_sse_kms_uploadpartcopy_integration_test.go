package sse_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/stretchr/testify/require"
)

// UploadPartCopy from an SSE-KMS source is what `aws s3 cp`, `mv` and `sync`
// send for objects over the multipart threshold. The name matches the
// `.*Multipart.*Integration` pattern CI runs.
func TestSSEKMSMultipartUploadPartCopyIntegration(t *testing.T) {
	ctx := context.Background()
	client, err := createS3Client(ctx, defaultConfig)
	require.NoError(t, err)

	bucketName, err := createTestBucket(ctx, client, defaultConfig.BucketPrefix+"sse-kms-uploadpartcopy-")
	require.NoError(t, err)
	defer cleanupTestBucket(ctx, client, bucketName)

	const sourceKeyID = "test-key-uploadpartcopy-source"
	const sourceSize = 20 * 1024 * 1024
	sourceData := generateTestData(sourceSize)
	_, err = client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:               aws.String(bucketName),
		Key:                  aws.String("source"),
		Body:                 bytes.NewReader(sourceData),
		ServerSideEncryption: types.ServerSideEncryptionAwsKms,
		SSEKMSKeyId:          aws.String(sourceKeyID),
	})
	require.NoError(t, err)

	const mb = 1024 * 1024
	cases := []struct {
		name  string
		keyID string
		parts [][2]int64
	}{
		{"plain destination", "", [][2]int64{{0, 8*mb - 1}, {8 * mb, 16*mb - 1}, {16 * mb, sourceSize - 1}}},
		{"same key", sourceKeyID, [][2]int64{{0, sourceSize - 1}}},
		{"other key", "test-key-uploadpartcopy-destination", [][2]int64{{0, 5*mb - 1}, {5 * mb, 13*mb + 7}, {13*mb + 8, sourceSize - 1}}},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dstKey := fmt.Sprintf("dest-%d", i)
			create := &s3.CreateMultipartUploadInput{Bucket: aws.String(bucketName), Key: aws.String(dstKey)}
			if tc.keyID != "" {
				create.ServerSideEncryption = types.ServerSideEncryptionAwsKms
				create.SSEKMSKeyId = aws.String(tc.keyID)
			}
			createResp, err := client.CreateMultipartUpload(ctx, create)
			require.NoError(t, err)

			var completed []types.CompletedPart
			for p, rng := range tc.parts {
				partNumber := aws.Int32(int32(p + 1))
				resp, err := client.UploadPartCopy(ctx, &s3.UploadPartCopyInput{
					Bucket:          aws.String(bucketName),
					Key:             aws.String(dstKey),
					PartNumber:      partNumber,
					UploadId:        createResp.UploadId,
					CopySource:      aws.String(bucketName + "/source"),
					CopySourceRange: aws.String(fmt.Sprintf("bytes=%d-%d", rng[0], rng[1])),
				})
				require.NoErrorf(t, err, "UploadPartCopy range %d-%d", rng[0], rng[1])
				completed = append(completed, types.CompletedPart{ETag: resp.CopyPartResult.ETag, PartNumber: partNumber})
			}
			_, err = client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
				Bucket:          aws.String(bucketName),
				Key:             aws.String(dstKey),
				UploadId:        createResp.UploadId,
				MultipartUpload: &types.CompletedMultipartUpload{Parts: completed},
			})
			require.NoError(t, err)

			resp, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucketName), Key: aws.String(dstKey)})
			require.NoError(t, err)
			got, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			require.NoError(t, err)
			require.Equal(t, sha256.Sum256(sourceData), sha256.Sum256(got))
			if tc.keyID == "" {
				require.Empty(t, resp.ServerSideEncryption)
			} else {
				require.Equal(t, types.ServerSideEncryptionAwsKms, resp.ServerSideEncryption)
				require.Equal(t, tc.keyID, aws.ToString(resp.SSEKMSKeyId))
			}
		})
	}
}
