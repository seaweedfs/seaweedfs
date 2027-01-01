package s3api

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The versions of "k" are stored under "k.versions/", which clients can use in keys
// of their own. Those must not change what "k" reads as.

func putKey(client *s3.Client, bucket, key, body string) (versionId string, err error) {
	out, err := client.PutObject(context.TODO(), &s3.PutObjectInput{Bucket: &bucket, Key: &key, Body: strings.NewReader(body)})
	if err != nil {
		return "", err
	}
	return aws.ToString(out.VersionId), nil
}

func readKey(client *s3.Client, bucket, key string) (string, error) {
	out, err := client.GetObject(context.TODO(), &s3.GetObjectInput{Bucket: &bucket, Key: &key})
	if err != nil {
		return "", err
	}
	defer out.Body.Close()
	body, err := io.ReadAll(out.Body)
	return string(body), err
}

func assertAccessDenied(t *testing.T, err error, request string) {
	t.Helper()
	var apiErr smithy.APIError
	if assert.ErrorAs(t, err, &apiErr, request) {
		assert.Equal(t, "AccessDenied", apiErr.ErrorCode(), request)
	}
}

// keyWriters are the ways to store body under a key. The source of the copy and of the
// rename is a key "src" that holds the same body.
var keyWriters = map[string]func(client *s3.Client, bucket, key, body string) error{
	"put": func(client *s3.Client, bucket, key, body string) error {
		_, err := putKey(client, bucket, key, body)
		return err
	},
	"copy": func(client *s3.Client, bucket, key, body string) error {
		_, err := client.CopyObject(context.TODO(), &s3.CopyObjectInput{Bucket: &bucket, Key: &key, CopySource: aws.String(bucket + "/src")})
		return err
	},
	"multipart": func(client *s3.Client, bucket, key, body string) error {
		upload, err := client.CreateMultipartUpload(context.TODO(), &s3.CreateMultipartUploadInput{Bucket: &bucket, Key: &key})
		if err != nil {
			return err
		}
		part, err := client.UploadPart(context.TODO(), &s3.UploadPartInput{Bucket: &bucket, Key: &key, UploadId: upload.UploadId, PartNumber: aws.Int32(1), Body: strings.NewReader(body)})
		if err != nil {
			return err
		}
		_, err = client.CompleteMultipartUpload(context.TODO(), &s3.CompleteMultipartUploadInput{Bucket: &bucket, Key: &key, UploadId: upload.UploadId,
			MultipartUpload: &types.CompletedMultipartUpload{Parts: []types.CompletedPart{{PartNumber: aws.Int32(1), ETag: part.ETag}}}})
		return err
	},
	"rename": func(client *s3.Client, bucket, key, body string) error {
		_, err := client.RenameObject(context.TODO(), &s3.RenameObjectInput{Bucket: &bucket, Key: &key, RenameSource: aws.String("src")})
		return err
	},
}

func TestKeyNamedLikeAVersionIsNotOne(t *testing.T) {
	client := getS3Client(t)
	for name, write := range keyWriters {
		t.Run(name, func(t *testing.T) {
			bucket := getNewBucketName()
			createBucket(t, client, bucket)
			defer deleteBucket(t, client, bucket)

			const key = "k.versions/v_400000000000000100000000000000ab"
			_, err := putKey(client, bucket, "src", "other key")
			require.NoError(t, err)
			require.NoError(t, write(client, bucket, key, "other key"))
			enableVersioning(t, client, bucket)

			_, err = readKey(client, bucket, "k")
			require.Error(t, err)
			_, err = putKey(client, bucket, "k", "own")
			require.NoError(t, err)
			body, err := readKey(client, bucket, "k")
			require.NoError(t, err)
			assert.Equal(t, "own", body)
			body, err = readKey(client, bucket, key)
			require.NoError(t, err)
			assert.Equal(t, "other key", body)
		})
	}
}

func TestRenameBetweenKeysNamedLikeVersions(t *testing.T) {
	client := getS3Client(t)
	bucket := getNewBucketName()
	createBucket(t, client, bucket)
	defer deleteBucket(t, client, bucket)

	keys := []string{"k.versions/v_null", "k.versions/v_400000000000000100000000000000ab", "l.versions/v_null", "plain"}
	_, err := putKey(client, bucket, keys[0], "x")
	require.NoError(t, err)
	for i, key := range keys[1:] {
		_, err := client.RenameObject(context.TODO(), &s3.RenameObjectInput{Bucket: &bucket, Key: &key, RenameSource: &keys[i]})
		require.NoError(t, err, key)
		body, err := readKey(client, bucket, key)
		require.NoError(t, err, key)
		assert.Equal(t, "x", body, key)
		_, err = readKey(client, bucket, keys[i])
		require.Error(t, err, keys[i])
	}
}

func TestNothingIsStoredBelowAVersion(t *testing.T) {
	client := getS3Client(t)
	bucket := getNewBucketName()
	createBucket(t, client, bucket)
	defer deleteBucket(t, client, bucket)
	enableVersioning(t, client, bucket)

	_, err := putKey(client, bucket, "src", "x")
	require.NoError(t, err)
	_, err = putKey(client, bucket, "k", "first")
	require.NoError(t, err)
	latest, err := putKey(client, bucket, "k", "second")
	require.NoError(t, err)

	below := "k.versions/v_" + latest + "/x"
	for name, write := range keyWriters {
		assertAccessDenied(t, write(client, bucket, below, "x"), name)
	}
	_, err = putKey(client, bucket, below+"/", "")
	assertAccessDenied(t, err, "marker")
	_, err = client.DeleteObject(context.TODO(), &s3.DeleteObjectInput{Bucket: &bucket, Key: &below})
	assertAccessDenied(t, err, "delete")

	body, err := readKey(client, bucket, "k")
	require.NoError(t, err)
	assert.Equal(t, "second", body)
	_, err = client.DeleteObject(context.TODO(), &s3.DeleteObjectInput{Bucket: &bucket, Key: aws.String("k"), VersionId: &latest})
	require.NoError(t, err)
	body, err = readKey(client, bucket, "k")
	require.NoError(t, err)
	assert.Equal(t, "first", body)
}

func TestDeletingTheVersionsKeyKeepsTheLatestVersion(t *testing.T) {
	client := getS3Client(t)
	for _, key := range []string{"k.versions", "k.versions/"} {
		t.Run(key, func(t *testing.T) {
			bucket := getNewBucketName()
			createBucket(t, client, bucket)
			defer deleteBucket(t, client, bucket)

			_, err := putKey(client, bucket, "k", "before versioning")
			require.NoError(t, err)
			_, err = putKey(client, bucket, key, "x")
			require.NoError(t, err)
			enableVersioning(t, client, bucket)
			_, err = putKey(client, bucket, "k", "latest")
			require.NoError(t, err)

			_, err = client.DeleteObject(context.TODO(), &s3.DeleteObjectInput{Bucket: &bucket, Key: aws.String(key), VersionId: aws.String("null")})
			require.NoError(t, err)
			body, err := readKey(client, bucket, "k")
			require.NoError(t, err)
			assert.Equal(t, "latest", body)
		})
	}
}
