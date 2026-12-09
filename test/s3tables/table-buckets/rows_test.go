package s3tables

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// createRowsTable creates a table bucket with namespace ns and an Iceberg
// table events, and returns the bucket ARN and the table ARN.
func createRowsTable(t *testing.T, client *S3TablesClient, prefix string) (string, string) {
	t.Helper()
	bucket, err := client.CreateTableBucket(prefix+"-"+randomString(8), nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = client.DeleteTable(bucket.ARN, []string{"ns"}, "events")
		_ = client.DeleteNamespace(bucket.ARN, []string{"ns"})
		_ = client.DeleteTableBucket(bucket.ARN)
	})
	_, err = client.CreateNamespace(bucket.ARN, []string{"ns"})
	require.NoError(t, err)
	table, err := client.CreateTable(bucket.ARN, []string{"ns"}, "events", "ICEBERG", nil, nil)
	require.NoError(t, err)
	return bucket.ARN, table.TableARN
}

func requireRowsError(t *testing.T, result *rowsResult, err error, status int, errType, messagePart string) {
	t.Helper()
	require.NoError(t, err)
	require.Equal(t, status, result.status, "body %s", result.body)
	assert.Equal(t, errType, result.err.Type)
	assert.Contains(t, result.err.Message, messagePart)
}

// Until a table enables ingestion a put on it is refused after its checks and
// it has no channel.
func TestRowIngestionNotEnabled(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	client := NewS3TablesClient(sharedCluster.s3Endpoint, testRegion, testAccessKey, testSecretKey)
	bucketARN, tableARN := createRowsTable(t, client, "rows")
	payload := []byte("{\"id\":1}\n{\"id\":2}\n")

	result, err := client.PutRows(tableARN, "", "JSON", payload)
	requireRowsError(t, result, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "row ingestion is not enabled for this table")

	result, err = client.PutRows(tableARN, "default", "AVRO", payload)
	requireRowsError(t, result, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "row ingestion is not enabled for this table")

	result, err = client.GetChannel(tableARN, "")
	requireRowsError(t, result, err, http.StatusNotFound, s3tables.ErrCodeNotFoundException, "channel does not exist")

	result, err = client.GetChannel(tableARN, "default")
	requireRowsError(t, result, err, http.StatusNotFound, s3tables.ErrCodeNotFoundException, "channel does not exist")

	t.Run("channel other than default", func(t *testing.T) {
		result, err := client.PutRows(tableARN, "other", "JSON", payload)
		requireRowsError(t, result, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "channelId")
		result, err = client.GetChannel(tableARN, "other")
		requireRowsError(t, result, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "channelId")
	})

	t.Run("bad requests", func(t *testing.T) {
		result, err := client.PutRows(bucketARN, "", "JSON", payload)
		requireRowsError(t, result, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "not a table ARN")

		result, err = client.PutRows(tableARN, "", "CSV", payload)
		requireRowsError(t, result, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "x-amz-payload-format")

		header := http.Header{}
		header.Set("X-Amz-Payload-Format", "JSON")
		result, err = client.doRowsRequest(http.MethodPost, "/tables/rows", tableARN, "", payload, header)
		requireRowsError(t, result, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "payload checksum is required")

		header.Set("X-Amz-Checksum-Crc32", "AAAAAA==")
		result, err = client.doRowsRequest(http.MethodPost, "/tables/rows", tableARN, "", payload, header)
		requireRowsError(t, result, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "checksum does not match")
	})

	t.Run("missing table", func(t *testing.T) {
		missingARN := strings.TrimSuffix(tableARN, "/events") + "/missing"
		result, err := client.PutRows(missingARN, "", "JSON", payload)
		requireRowsError(t, result, err, http.StatusNotFound, s3tables.ErrCodeNotFoundException, "table not found")
		result, err = client.GetChannel(missingARN, "")
		requireRowsError(t, result, err, http.StatusNotFound, s3tables.ErrCodeNotFoundException, "table not found")
	})
}

// An S3 bucket named "tables" holding objects "rows" and "channel" stays an
// ordinary bucket: S3 requests reach the objects and row ingestion requests
// never touch them.
func TestRowIngestionRoutesBesideS3Objects(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	ctx := context.Background()
	tables := NewS3TablesClient(sharedCluster.s3Endpoint, testRegion, testAccessKey, testSecretKey)
	objects := newObjectClient(t)

	const decoyBucket = "tables"
	if _, err := objects.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(decoyBucket)}); err != nil {
		require.Equal(t, "BucketAlreadyOwnedByYou", apiErrorCode(err), "create the %q bucket: %v", decoyBucket, err)
	}
	emptyObjectBucket(t, ctx, objects, decoyBucket)
	defer func() {
		emptyObjectBucket(t, ctx, objects, decoyBucket)
		_, _ = objects.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: aws.String(decoyBucket)})
	}()
	for _, key := range []string{"rows", "channel"} {
		_, err := objects.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(decoyBucket), Key: aws.String(key), Body: strings.NewReader("object " + key)})
		require.NoError(t, err)
	}

	_, tableARN := createRowsTable(t, tables, "rows-collide")
	result, err := tables.PutRows(tableARN, "", "JSON", []byte("{\"id\":1}\n"))
	requireRowsError(t, result, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "not enabled")
	result, err = tables.GetChannel(tableARN, "")
	requireRowsError(t, result, err, http.StatusNotFound, s3tables.ErrCodeNotFoundException, "channel does not exist")

	for _, key := range []string{"rows", "channel"} {
		got, err := objects.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(decoyBucket), Key: aws.String(key)})
		require.NoError(t, err)
		data, err := io.ReadAll(got.Body)
		got.Body.Close()
		require.NoError(t, err)
		assert.Equal(t, "object "+key, string(data))
	}
	list, err := objects.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(decoyBucket)})
	require.NoError(t, err)
	var keys []string
	for _, o := range list.Contents {
		keys = append(keys, aws.ToString(o.Key))
	}
	assert.ElementsMatch(t, []string{"rows", "channel"}, keys)
}

// A put needs all four table grants and GetChannel its own; a caller without
// them is refused alike whether the table exists or not.
func TestRowIngestionPermissions(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	configPath := filepath.Join(t.TempDir(), "s3.json")
	putActions := `"s3tables:GetTableData", "s3tables:PutTableData", "s3tables:GetTableMetadataLocation", "s3tables:UpdateTableMetadataLocation"`
	config := fmt.Sprintf(`{
  "identities": [
    {"name": "admin", "credentials": [{"accessKey": "%s", "secretKey": "%s"}], "actions": ["Admin", "Read", "Write", "List", "Tagging"]},
    {"name": "writer", "credentials": [{"accessKey": "writer", "secretKey": "writer-secret"}], "actions": [%s, "s3tables:GetChannel"]},
    {"name": "partial", "credentials": [{"accessKey": "partial", "secretKey": "partial-secret"}],
     "actions": ["s3tables:GetTableData", "s3tables:PutTableData", "s3tables:GetTableMetadataLocation", "s3tables:GetTable"]}
  ]
}`, testAccessKey, testSecretKey, putActions)
	require.NoError(t, os.WriteFile(configPath, []byte(config), 0644))

	cluster, err := startMiniClusterWithExtraArgs(t, []string{"-s3.config=" + configPath})
	require.NoError(t, err)
	defer cluster.Stop()

	admin := NewS3TablesClient(cluster.s3Endpoint, testRegion, testAccessKey, testSecretKey)
	writer := NewS3TablesClient(cluster.s3Endpoint, testRegion, "writer", "writer-secret")
	partial := NewS3TablesClient(cluster.s3Endpoint, testRegion, "partial", "partial-secret")
	_, tableARN := createRowsTable(t, admin, "rows-perm")
	missingARN := strings.TrimSuffix(tableARN, "/events") + "/missing"
	payload := []byte("{\"id\":1}\n")

	result, err := writer.PutRows(tableARN, "", "JSON", payload)
	requireRowsError(t, result, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "not enabled")
	result, err = writer.GetChannel(tableARN, "")
	requireRowsError(t, result, err, http.StatusNotFound, s3tables.ErrCodeNotFoundException, "channel does not exist")
	result, err = writer.PutRows(missingARN, "", "JSON", payload)
	requireRowsError(t, result, err, http.StatusNotFound, s3tables.ErrCodeNotFoundException, "table not found")

	for _, arn := range []string{tableARN, missingARN} {
		result, err = partial.PutRows(arn, "", "JSON", payload)
		requireRowsError(t, result, err, http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "not authorized to perform PutRows on this table")
		result, err = partial.GetChannel(arn, "")
		requireRowsError(t, result, err, http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "not authorized to perform GetChannel on this table")
	}

	wrongSecret := NewS3TablesClient(cluster.s3Endpoint, testRegion, "writer", "not-the-secret")
	result, err = wrongSecret.PutRows(tableARN, "", "JSON", payload)
	requireRowsError(t, result, err, http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "")
}

// An identity granted the row actions only by attached IAM policies is
// authorized by them, and a table or bucket policy Deny still refuses it.
func TestRowIngestionAttachedPolicies(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	configPath := filepath.Join(t.TempDir(), "iam.json")
	allow := func(name, actions string) string {
		return fmt.Sprintf(`{"name": %q, "document": {"Version": "2012-10-17", "Statement": [
      {"Effect": "Allow", "Action": [%s], "Resource": ["arn:aws:s3tables:*:*:bucket/*/table/*"]}]}}`, name, actions)
	}
	putActions := `"s3tables:GetTableData", "s3tables:PutTableData", "s3tables:GetTableMetadataLocation", "s3tables:UpdateTableMetadataLocation"`
	config := fmt.Sprintf(`{
  "sts": {"tokenDuration": "1h", "maxSessionLength": "12h", "issuer": "seaweedfs-sts", "signingKey": %q},
  "identities": [
    {"name": "admin", "credentials": [{"accessKey": %q, "secretKey": %q}], "actions": ["Admin", "Read", "Write", "List", "Tagging"]},
    {"name": "attached", "credentials": [{"accessKey": "attached", "secretKey": "attached-secret"}], "policyNames": ["RowsWriter"]},
    {"name": "attached-partial", "credentials": [{"accessKey": "attached-partial", "secretKey": "attached-partial-secret"}], "policyNames": ["RowsPartial"]}
  ],
  "policy": {"defaultEffect": "Deny", "storeType": "memory"},
  "policies": [%s, %s]
}`, testIAMSigningKey, testAccessKey, testSecretKey,
		allow("RowsWriter", putActions+`, "s3tables:GetChannel"`),
		allow("RowsPartial", `"s3tables:GetTableData", "s3tables:PutTableData", "s3tables:GetTableMetadataLocation"`))
	require.NoError(t, os.WriteFile(configPath, []byte(config), 0644))

	cluster, err := startMiniClusterWithExtraArgs(t, []string{"-s3.config=" + configPath, "-s3.iam.config=" + configPath})
	require.NoError(t, err)
	defer cluster.Stop()

	admin := NewS3TablesClient(cluster.s3Endpoint, testRegion, testAccessKey, testSecretKey)
	attached := NewS3TablesClient(cluster.s3Endpoint, testRegion, "attached", "attached-secret")
	partial := NewS3TablesClient(cluster.s3Endpoint, testRegion, "attached-partial", "attached-partial-secret")
	bucketARN, tableARN := createRowsTable(t, admin, "rows-iam")
	missingARN := strings.TrimSuffix(tableARN, "/events") + "/missing"
	payload := []byte("{\"id\":1}\n")

	result, err := attached.PutRows(tableARN, "", "JSON", payload)
	requireRowsError(t, result, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "not enabled")
	result, err = attached.PutRows(missingARN, "", "JSON", payload)
	requireRowsError(t, result, err, http.StatusNotFound, s3tables.ErrCodeNotFoundException, "table not found")
	result, err = attached.GetChannel(tableARN, "")
	requireRowsError(t, result, err, http.StatusNotFound, s3tables.ErrCodeNotFoundException, "channel does not exist")
	for _, arn := range []string{tableARN, missingARN} {
		result, err = partial.PutRows(arn, "", "JSON", payload)
		requireRowsError(t, result, err, http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "not authorized to perform PutRows on this table")
	}

	require.NoError(t, admin.PutTablePolicy(bucketARN, []string{"ns"}, "events",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3tables:PutTableData","Resource":"*"}]}`))
	result, err = attached.PutRows(tableARN, "", "JSON", payload)
	requireRowsError(t, result, err, http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "not authorized to perform PutRows on this table")

	result, err = attached.GetChannel(tableARN, "")
	requireRowsError(t, result, err, http.StatusNotFound, s3tables.ErrCodeNotFoundException, "channel does not exist")
	require.NoError(t, admin.PutTableBucketPolicy(bucketARN, fmt.Sprintf(
		`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3tables:GetChannel","Resource":"%s/table/*"}]}`, bucketARN)))
	for _, arn := range []string{tableARN, missingARN} {
		result, err = attached.GetChannel(arn, "")
		requireRowsError(t, result, err, http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "not authorized to perform GetChannel on this table")
	}
}
