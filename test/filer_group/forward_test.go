package filer_group

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/stretchr/testify/require"
)

// through returns a client with the users of one group that asks the gateway of another.
func (s *server) through(other *server) *s3.Client {
	return s3.New(s.s3.Options(), func(o *s3.Options) {
		o.BaseEndpoint = other.s3.Options().BaseEndpoint
		o.Retryer = aws.NopRetryer{}
	})
}

func TestAnyGatewayServesEveryBucket(t *testing.T) {
	c := startCluster(t, nil, "", "east", "east")
	west, east, east2 := c.servers[0], c.servers[1], c.servers[2]
	ctx := context.Background()
	client := east.through(west)
	docs := aws.String("docs")

	_, err := client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: docs})
	require.Error(t, err, "nobody has it")
	require.Empty(t, makeBucket(east, "docs"))
	// a filer learns from the others of its group with a delay
	soon := func(check func() bool) {
		t.Helper()
		require.Eventually(t, check, time.Minute, 20*time.Millisecond)
	}
	soon(func() bool {
		_, err := client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: docs})
		return err == nil
	})

	t.Run("objects", func(t *testing.T) {
		const key = "a dir/b+c;d%2F\u00e9/e.txt"
		_, err := client.PutObject(ctx, &s3.PutObjectInput{Bucket: docs, Key: aws.String(key), Body: strings.NewReader("hello world"),
			ChecksumAlgorithm: types.ChecksumAlgorithmCrc32, Metadata: map[string]string{"color": "red"}})
		require.NoError(t, err)
		soon(func() bool {
			_, err := east.s3.HeadObject(ctx, &s3.HeadObjectInput{Bucket: docs, Key: aws.String(key)})
			return err == nil
		})
		for _, from := range []*s3.Client{client, east.s3} {
			resp, err := from.GetObject(ctx, &s3.GetObjectInput{Bucket: docs, Key: aws.String(key), Range: aws.String("bytes=6-")})
			require.NoError(t, err)
			content, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.Equal(t, "world", string(content))
			require.Equal(t, "red", resp.Metadata["color"])
		}
		list, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: docs, Prefix: aws.String("a dir/")})
		require.NoError(t, err)
		require.Len(t, list.Contents, 1)
		require.Equal(t, key, *list.Contents[0].Key)
		_, err = client.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: docs, Delete: &types.Delete{Objects: []types.ObjectIdentifier{{Key: aws.String(key)}}}})
		require.NoError(t, err)
		soon(func() bool {
			_, err := east.s3.HeadObject(ctx, &s3.HeadObjectInput{Bucket: docs, Key: aws.String(key)})
			return err != nil
		})
	})

	t.Run("multipart", func(t *testing.T) {
		content := make([]byte, 11<<20)
		_, _ = rand.Read(content)
		key := aws.String("big")
		upload, err := client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: docs, Key: key})
		require.NoError(t, err)
		var parts []types.CompletedPart
		for i, part := range [][]byte{content[:6<<20], content[6<<20:]} {
			n := aws.Int32(int32(i + 1))
			resp, err := client.UploadPart(ctx, &s3.UploadPartInput{Bucket: docs, Key: key, UploadId: upload.UploadId, PartNumber: n, Body: bytes.NewReader(part)})
			require.NoError(t, err)
			parts = append(parts, types.CompletedPart{ETag: resp.ETag, PartNumber: n})
		}
		_, err = client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: docs, Key: key, UploadId: upload.UploadId, MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}})
		require.NoError(t, err)
		resp, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: docs, Key: key})
		require.NoError(t, err)
		got, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.True(t, bytes.Equal(content, got))
	})

	do := func(method, url string, body io.Reader, header ...string) (int, string, http.Header) {
		req, err := http.NewRequest(method, url, body)
		require.NoError(t, err)
		for i := 0; i < len(header); i += 2 {
			req.Header.Set(header[i], header[i+1])
		}
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		content, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		return resp.StatusCode, string(content), resp.Header
	}
	front := *west.s3.Options().BaseEndpoint

	t.Run("signed URLs", func(t *testing.T) {
		signer := s3.NewPresignClient(client)
		put, err := signer.PresignPutObject(ctx, &s3.PutObjectInput{Bucket: docs, Key: aws.String("signed")})
		require.NoError(t, err)
		code, answer, _ := do(put.Method, put.URL, strings.NewReader("by URL"), "Expect", "100-continue")
		require.Equal(t, http.StatusOK, code, answer)
		get, err := signer.PresignGetObject(ctx, &s3.GetObjectInput{Bucket: docs, Key: aws.String("signed")})
		require.NoError(t, err)
		code, answer, header := do(get.Method, get.URL, nil)
		require.Equal(t, http.StatusOK, code, answer)
		require.Equal(t, "by URL", answer)
		require.Len(t, header.Values("X-Amz-Request-Id"), 1)
	})

	t.Run("the group of the bucket decides", func(t *testing.T) {
		_, err := west.s3.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: docs})
		require.ErrorContains(t, err, "SignatureDoesNotMatch", "a user of the other group")
		code, _, _ := do(http.MethodGet, front+"/docs/signed", nil)
		require.Equal(t, http.StatusForbidden, code)
		_, err = client.PutBucketPolicy(ctx, &s3.PutBucketPolicyInput{Bucket: docs, Policy: aws.String(
			`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::docs/*"}]}`)})
		require.NoError(t, err)
		soon(func() bool {
			code, content, _ := do(http.MethodGet, front+"/docs/signed", nil)
			return code == http.StatusOK && content == "by URL"
		})
		code, _, _ = do(http.MethodGet, front+"/docs/signed", nil, "X-Seaweedfs-Forwarded", "1.2.3.4:5,0,1")
		require.Equal(t, http.StatusForbidden, code)
	})

	t.Run("browsers", func(t *testing.T) {
		_, err := client.PutBucketCors(ctx, &s3.PutBucketCorsInput{Bucket: docs, CORSConfiguration: &types.CORSConfiguration{CORSRules: []types.CORSRule{
			{AllowedMethods: []string{"GET", "POST"}, AllowedOrigins: []string{"https://app.example.com"}}}}})
		require.NoError(t, err)
		soon(func() bool {
			code, _, header := do(http.MethodOptions, front+"/docs/signed", nil, "Origin", "https://app.example.com", "Access-Control-Request-Method", "GET")
			return code == http.StatusOK && len(header.Values("Access-Control-Allow-Origin")) == 1 && header.Get("Access-Control-Allow-Origin") == "https://app.example.com"
		})

		post, err := s3.NewPresignClient(client).PresignPostObject(ctx, &s3.PutObjectInput{Bucket: docs, Key: aws.String("posted")})
		require.NoError(t, err)
		var form bytes.Buffer
		w := multipart.NewWriter(&form)
		for name, value := range post.Values {
			require.NoError(t, w.WriteField(name, value))
		}
		file, err := w.CreateFormFile("file", "posted")
		require.NoError(t, err)
		fmt.Fprint(file, "from a form")
		require.NoError(t, w.Close())
		code, answer, _ := do(http.MethodPost, post.URL, &form, "Content-Type", w.FormDataContentType())
		require.Less(t, code, 300, answer)
		_, content, _ := do(http.MethodGet, front+"/docs/posted", nil)
		require.Equal(t, "from a form", content)
	})

	t.Run("a bucket of each group stays where it is", func(t *testing.T) {
		c.makeSameBucket(east, "both")
		c.makeSameBucket(west, "both")
		for _, s := range []*server{east, west} {
			_, err := s.s3.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String("both"), Key: aws.String("group"), Body: strings.NewReader(s.group)})
			require.NoError(t, err)
		}
		for _, s := range []*server{east, west} {
			resp, err := s.s3.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String("both"), Key: aws.String("group")})
			require.NoError(t, err)
			content, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.Equal(t, s.group, string(content))
		}
	})

	t.Run("the bucket is made again in another group", func(t *testing.T) {
		require.Empty(t, makeBucket(east, "moving"))
		moving := aws.String("moving")
		put := func(client *s3.Client, body string) error {
			_, err := client.PutObject(ctx, &s3.PutObjectInput{Bucket: moving, Key: aws.String("a"), Body: strings.NewReader(body)})
			return err
		}
		soon(func() bool { return put(client, "1") == nil })
		_, err := client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: moving, Key: aws.String("a")})
		require.NoError(t, err)
		soon(func() bool {
			_, err := client.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: moving})
			return err == nil
		})
		require.Empty(t, makeBucket(west, "moving"))
		require.NoError(t, put(west.s3, "2"))
		require.NoError(t, put(west.through(east), "3"))
	})

	t.Run("gateways stop", func(t *testing.T) {
		get := func() int {
			code, _, _ := do(http.MethodGet, front+"/docs/signed", nil)
			return code
		}
		east.process.stop()
		for range 10 {
			require.Equal(t, http.StatusOK, get(), "the group has another")
		}
		east2.process.stop()
		require.Equal(t, http.StatusServiceUnavailable, get(), "a 404 would say that it is gone")
		c.startServer(east)
		c.waitReady(east)
		soon(func() bool { return get() == http.StatusOK })
	})
}
