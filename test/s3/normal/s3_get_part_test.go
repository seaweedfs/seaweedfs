package example

import (
	"bytes"
	"encoding/base64"
	"encoding/xml"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	v4 "github.com/aws/aws-sdk-go/aws/signer/v4"
	"github.com/aws/aws-sdk-go/service/iam"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// getPart issues GetPart, which the SDK this suite pins predates, as a signed
// raw request.
func getPart(t *testing.T, cluster *TestCluster, creds *credentials.Credentials, bucket, key, uploadID string, partNumber int, header http.Header) (*http.Response, []byte) {
	t.Helper()
	query := url.Values{}
	query.Set("part", "")
	query.Set("partNumber", fmt.Sprint(partNumber))
	query.Set("uploadId", uploadID)
	req, err := http.NewRequest(http.MethodGet, fmt.Sprintf("%s/%s/%s?%s", cluster.s3Endpoint, bucket, key, query.Encode()), nil)
	require.NoError(t, err)
	for k, v := range header {
		req.Header[k] = v
	}
	_, err = v4.NewSigner(creds).Sign(req, nil, "s3", testRegion, time.Now())
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp, body
}

func errorCode(t *testing.T, body []byte) string {
	t.Helper()
	var e struct{ Code string }
	require.NoError(t, xml.Unmarshal(body, &e), string(body))
	return e.Code
}

func TestS3GetPart(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	cluster, err := startMiniCluster(t)
	require.NoError(t, err)
	defer cluster.Stop()

	client := cluster.s3Client
	admin := client.Config.Credentials
	bucket := createTestBucket(t, cluster, "test-get-part-")
	key := "media/clip.bin"

	part1 := bytes.Repeat([]byte("a"), 5*1024*1024)
	part1Retry := bytes.Repeat([]byte("c"), 5*1024*1024)
	part2 := []byte("the last part, short")

	created, err := client.CreateMultipartUpload(&s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	require.NoError(t, err)
	uploadID := aws.StringValue(created.UploadId)
	upload := func(n int64, data []byte) *s3.UploadPartOutput {
		out, err := client.UploadPart(&s3.UploadPartInput{
			Bucket: aws.String(bucket), Key: aws.String(key), UploadId: aws.String(uploadID),
			PartNumber: aws.Int64(n), Body: bytes.NewReader(data),
		})
		require.NoError(t, err)
		return out
	}
	upload(1, part1)
	retried := upload(1, part1Retry)
	uploaded2 := upload(2, part2)

	t.Run("open upload serves the latest attempt", func(t *testing.T) {
		resp, body := getPart(t, cluster, admin, bucket, key, uploadID, 1, nil)
		require.Equal(t, http.StatusOK, resp.StatusCode, string(body))
		assert.Equal(t, "IN_PROGRESS", resp.Header.Get("x-amz-multipart-upload-status"))
		assert.Equal(t, aws.StringValue(retried.ETag), resp.Header.Get("ETag"))
		assert.Empty(t, resp.Header.Get("Content-Range"))
		assert.True(t, bytes.Equal(part1Retry, body), "part 1 body is not the retried attempt")
	})

	t.Run("open upload range counts within the part", func(t *testing.T) {
		resp, body := getPart(t, cluster, admin, bucket, key, uploadID, 2, http.Header{"Range": {"bytes=4-7"}})
		require.Equal(t, http.StatusPartialContent, resp.StatusCode, string(body))
		assert.Equal(t, fmt.Sprintf("bytes 4-7/%d", len(part2)), resp.Header.Get("Content-Range"))
		assert.Equal(t, string(part2[4:8]), string(body))
	})

	t.Run("missing part", func(t *testing.T) {
		resp, body := getPart(t, cluster, admin, bucket, key, uploadID, 3, nil)
		require.Equal(t, http.StatusNotFound, resp.StatusCode)
		assert.Equal(t, "NoSuchPart", errorCode(t, body))
	})

	t.Run("sse request header is rejected", func(t *testing.T) {
		resp, _ := getPart(t, cluster, admin, bucket, key, uploadID, 1, http.Header{"X-Amz-Server-Side-Encryption": {"AES256"}})
		assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
	})

	t.Run("open part returns its checksum when asked", func(t *testing.T) {
		data := []byte("checksummed part")
		sum := crc32.ChecksumIEEE(data)
		want := base64.StdEncoding.EncodeToString([]byte{byte(sum >> 24), byte(sum >> 16), byte(sum >> 8), byte(sum)})
		_, err := client.UploadPart(&s3.UploadPartInput{
			Bucket: aws.String(bucket), Key: aws.String(key), UploadId: aws.String(uploadID),
			PartNumber: aws.Int64(5), Body: bytes.NewReader(data), ChecksumCRC32: aws.String(want),
		})
		require.NoError(t, err)
		resp, body := getPart(t, cluster, admin, bucket, key, uploadID, 5, http.Header{"X-Amz-Checksum-Mode": {"ENABLED"}})
		require.Equal(t, http.StatusOK, resp.StatusCode, string(body))
		assert.Equal(t, want, resp.Header.Get("x-amz-checksum-crc32"))
	})

	t.Run("ListParts still answers without ?part", func(t *testing.T) {
		parts, err := client.ListParts(&s3.ListPartsInput{Bucket: aws.String(bucket), Key: aws.String(key), UploadId: aws.String(uploadID)})
		require.NoError(t, err)
		require.Len(t, parts.Parts, 3)
	})

	_, err = client.CompleteMultipartUpload(&s3.CompleteMultipartUploadInput{
		Bucket: aws.String(bucket), Key: aws.String(key), UploadId: aws.String(uploadID),
		MultipartUpload: &s3.CompletedMultipartUpload{Parts: []*s3.CompletedPart{
			{PartNumber: aws.Int64(1), ETag: retried.ETag},
			{PartNumber: aws.Int64(2), ETag: uploaded2.ETag},
		}},
	})
	require.NoError(t, err)

	t.Run("completed upload serves the part from the object", func(t *testing.T) {
		resp, body := getPart(t, cluster, admin, bucket, key, uploadID, 2, nil)
		require.Equal(t, http.StatusOK, resp.StatusCode, string(body))
		assert.Equal(t, "COMPLETED", resp.Header.Get("x-amz-multipart-upload-status"))
		assert.Equal(t, aws.StringValue(uploaded2.ETag), resp.Header.Get("ETag"))
		assert.Empty(t, resp.Header.Get("Content-Range"))
		assert.Equal(t, string(part2), string(body))
	})

	t.Run("completed upload range counts within the part", func(t *testing.T) {
		resp, body := getPart(t, cluster, admin, bucket, key, uploadID, 2, http.Header{"Range": {"bytes=-4"}})
		require.Equal(t, http.StatusPartialContent, resp.StatusCode, string(body))
		n := len(part2)
		assert.Equal(t, fmt.Sprintf("bytes %d-%d/%d", n-4, n-1, n), resp.Header.Get("Content-Range"))
		assert.Equal(t, string(part2[n-4:]), string(body))
	})

	t.Run("completed upload ignores a malformed range", func(t *testing.T) {
		resp, body := getPart(t, cluster, admin, bucket, key, uploadID, 2, http.Header{"Range": {"bytes=-"}})
		require.Equal(t, http.StatusOK, resp.StatusCode, string(body))
		assert.Empty(t, resp.Header.Get("Content-Range"))
		assert.Equal(t, string(part2), string(body))
	})

	t.Run("completed upload has no such part", func(t *testing.T) {
		resp, body := getPart(t, cluster, admin, bucket, key, uploadID, 3, nil)
		require.Equal(t, http.StatusNotFound, resp.StatusCode)
		assert.Equal(t, "NoSuchPart", errorCode(t, body))
	})

	t.Run("completed upload in a version that is no longer latest", func(t *testing.T) {
		vbucket := createTestBucket(t, cluster, "test-get-part-versioned-")
		_, err := client.PutBucketVersioning(&s3.PutBucketVersioningInput{
			Bucket: aws.String(vbucket), VersioningConfiguration: &s3.VersioningConfiguration{Status: aws.String("Enabled")},
		})
		require.NoError(t, err)
		created, err := client.CreateMultipartUpload(&s3.CreateMultipartUploadInput{Bucket: aws.String(vbucket), Key: aws.String(key)})
		require.NoError(t, err)
		out, err := client.UploadPart(&s3.UploadPartInput{
			Bucket: aws.String(vbucket), Key: aws.String(key), UploadId: created.UploadId,
			PartNumber: aws.Int64(1), Body: bytes.NewReader(part2),
		})
		require.NoError(t, err)
		done, err := client.CompleteMultipartUpload(&s3.CompleteMultipartUploadInput{
			Bucket: aws.String(vbucket), Key: aws.String(key), UploadId: created.UploadId,
			MultipartUpload: &s3.CompletedMultipartUpload{Parts: []*s3.CompletedPart{{PartNumber: aws.Int64(1), ETag: out.ETag}}},
		})
		require.NoError(t, err)
		_, err = client.PutObject(&s3.PutObjectInput{Bucket: aws.String(vbucket), Key: aws.String(key), Body: strings.NewReader("newer")})
		require.NoError(t, err)

		resp, body := getPart(t, cluster, admin, vbucket, key, aws.StringValue(created.UploadId), 1, nil)
		require.Equal(t, http.StatusOK, resp.StatusCode, string(body))
		assert.Equal(t, aws.StringValue(done.VersionId), resp.Header.Get("x-amz-version-id"))
		assert.Equal(t, string(part2), string(body))
	})

	t.Run("completed empty part", func(t *testing.T) {
		emptyKey := "media/empty-tail.bin"
		created, err := client.CreateMultipartUpload(&s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(emptyKey)})
		require.NoError(t, err)
		var parts []*s3.CompletedPart
		for n, data := range [][]byte{part1, nil} {
			out, err := client.UploadPart(&s3.UploadPartInput{
				Bucket: aws.String(bucket), Key: aws.String(emptyKey), UploadId: created.UploadId,
				PartNumber: aws.Int64(int64(n + 1)), Body: bytes.NewReader(data),
			})
			require.NoError(t, err)
			parts = append(parts, &s3.CompletedPart{PartNumber: aws.Int64(int64(n + 1)), ETag: out.ETag})
		}
		_, err = client.CompleteMultipartUpload(&s3.CompleteMultipartUploadInput{
			Bucket: aws.String(bucket), Key: aws.String(emptyKey), UploadId: created.UploadId,
			MultipartUpload: &s3.CompletedMultipartUpload{Parts: parts},
		})
		require.NoError(t, err)

		resp, body := getPart(t, cluster, admin, bucket, emptyKey, aws.StringValue(created.UploadId), 2, nil)
		require.Equal(t, http.StatusOK, resp.StatusCode, string(body))
		assert.Equal(t, "COMPLETED", resp.Header.Get("x-amz-multipart-upload-status"))
		assert.Equal(t, aws.StringValue(parts[1].ETag), resp.Header.Get("ETag"))
		assert.Empty(t, body)
	})

	t.Run("aborted upload", func(t *testing.T) {
		other, err := client.CreateMultipartUpload(&s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key)})
		require.NoError(t, err)
		_, err = client.AbortMultipartUpload(&s3.AbortMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key), UploadId: other.UploadId})
		require.NoError(t, err)
		resp, body := getPart(t, cluster, admin, bucket, key, aws.StringValue(other.UploadId), 1, nil)
		require.Equal(t, http.StatusNotFound, resp.StatusCode)
		assert.Equal(t, "NoSuchUpload", errorCode(t, body))
	})
}

// TestS3GetPartIncompleteUploadGrant checks that reading a part of an open
// upload needs s3:GetIncompleteUpload on top of s3:GetObject, while a
// completed upload's part needs only the read grant.
func TestS3GetPartIncompleteUploadGrant(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	cluster, err := startMiniCluster(t)
	require.NoError(t, err)
	defer cluster.Stop()

	client := cluster.s3Client
	bucket := createTestBucket(t, cluster, "test-get-part-grant-")
	openKey, doneKey := "open.bin", "done.bin"

	start := func(key string) (string, *s3.UploadPartOutput) {
		created, err := client.CreateMultipartUpload(&s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key)})
		require.NoError(t, err)
		part, err := client.UploadPart(&s3.UploadPartInput{
			Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId,
			PartNumber: aws.Int64(1), Body: strings.NewReader("only part"),
		})
		require.NoError(t, err)
		return aws.StringValue(created.UploadId), part
	}
	openID, _ := start(openKey)
	doneID, donePart := start(doneKey)
	_, err = client.CompleteMultipartUpload(&s3.CompleteMultipartUploadInput{
		Bucket: aws.String(bucket), Key: aws.String(doneKey), UploadId: aws.String(doneID),
		MultipartUpload: &s3.CompletedMultipartUpload{Parts: []*s3.CompletedPart{{PartNumber: aws.Int64(1), ETag: donePart.ETag}}},
	})
	require.NoError(t, err)

	sess, err := session.NewSession(client.Config.Copy())
	require.NoError(t, err)
	iamClient := iam.New(sess)
	userName := "getpart-reader"
	_, err = iamClient.CreateUser(&iam.CreateUserInput{UserName: aws.String(userName)})
	require.NoError(t, err)
	key, err := iamClient.CreateAccessKey(&iam.CreateAccessKeyInput{UserName: aws.String(userName)})
	require.NoError(t, err)
	reader := credentials.NewStaticCredentials(aws.StringValue(key.AccessKey.AccessKeyId), aws.StringValue(key.AccessKey.SecretAccessKey), "")

	grant := func(actions ...string) {
		policy := fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["%s"],"Resource":["arn:aws:s3:::%s/*"]}]}`, strings.Join(actions, `","`), bucket)
		_, err := iamClient.PutUserPolicy(&iam.PutUserPolicyInput{UserName: aws.String(userName), PolicyName: aws.String("reader"), PolicyDocument: aws.String(policy)})
		require.NoError(t, err)
	}
	expectStatus := func(t *testing.T, key, uploadID string, want int) {
		t.Helper()
		require.Eventually(t, func() bool {
			resp, _ := getPart(t, cluster, reader, bucket, key, uploadID, 1, nil)
			return resp.StatusCode == want
		}, 10*time.Second, 200*time.Millisecond)
	}

	grant("s3:GetObject")
	t.Run("read grant alone reads a completed part", func(t *testing.T) {
		expectStatus(t, doneKey, doneID, http.StatusOK)
	})
	t.Run("read grant alone cannot read an open part", func(t *testing.T) {
		expectStatus(t, openKey, openID, http.StatusForbidden)
	})

	grant("s3:GetObject", "s3:GetIncompleteUpload")
	t.Run("GetIncompleteUpload opens the part", func(t *testing.T) {
		expectStatus(t, openKey, openID, http.StatusOK)
	})
}

// TestS3GetPartSSES3 reads SSE-S3 parts back decrypted, before and after the
// upload completes.
func TestS3GetPartSSES3(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	cluster, err := startMiniCluster(t)
	require.NoError(t, err)
	defer cluster.Stop()

	client := cluster.s3Client
	admin := client.Config.Credentials
	bucket := createTestBucket(t, cluster, "test-get-part-sse-")
	key := "secret.bin"
	part1 := bytes.Repeat([]byte("0123456789"), 600*1024)
	part2 := []byte("encrypted tail")

	created, err := client.CreateMultipartUpload(&s3.CreateMultipartUploadInput{
		Bucket: aws.String(bucket), Key: aws.String(key), ServerSideEncryption: aws.String("AES256"),
	})
	require.NoError(t, err)
	var completed []*s3.CompletedPart
	for i, data := range [][]byte{part1, part2} {
		out, err := client.UploadPart(&s3.UploadPartInput{
			Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId,
			PartNumber: aws.Int64(int64(i + 1)), Body: bytes.NewReader(data),
		})
		require.NoError(t, err)
		completed = append(completed, &s3.CompletedPart{PartNumber: aws.Int64(int64(i + 1)), ETag: out.ETag})
	}
	uploadID := aws.StringValue(created.UploadId)

	check := func(t *testing.T, status string) {
		resp, body := getPart(t, cluster, admin, bucket, key, uploadID, 1, nil)
		require.Equal(t, http.StatusOK, resp.StatusCode, string(body))
		assert.Equal(t, status, resp.Header.Get("x-amz-multipart-upload-status"))
		assert.True(t, bytes.Equal(part1, body), "part 1 does not decrypt to what was uploaded")

		resp, body = getPart(t, cluster, admin, bucket, key, uploadID, 2, http.Header{"Range": {"bytes=0-8"}})
		require.Equal(t, http.StatusPartialContent, resp.StatusCode, string(body))
		assert.Equal(t, fmt.Sprintf("bytes 0-8/%d", len(part2)), resp.Header.Get("Content-Range"))
		assert.Equal(t, string(part2[:9]), string(body))
	}
	t.Run("open", func(t *testing.T) { check(t, "IN_PROGRESS") })

	_, err = client.CompleteMultipartUpload(&s3.CompleteMultipartUploadInput{
		Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId,
		MultipartUpload: &s3.CompletedMultipartUpload{Parts: completed},
	})
	require.NoError(t, err)
	t.Run("completed", func(t *testing.T) { check(t, "COMPLETED") })
}
