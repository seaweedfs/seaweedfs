package s3tables

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// loadIcebergTable loads a table from the Iceberg REST catalog.
func loadIcebergTable(t *testing.T, client *S3TablesClient, bucketName, namespace, name string) map[string]any {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, sharedCluster.icebergEndpoint+"/v1/"+bucketName+"/namespaces/"+namespace+"/tables/"+name, nil)
	require.NoError(t, err)
	require.NoError(t, client.signRequest(req, nil))
	resp, err := client.client.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, "load %s.%s: %s", namespace, name, body)
	var loaded map[string]any
	require.NoError(t, json.Unmarshal(body, &loaded))
	return loaded
}

// A table created through the S3 Tables API with a schema loaded from the
// Iceberg REST catalog with an empty schema, so no client could write to it.
func TestCreateTableSchemaLoadsFromCatalog(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	client := NewS3TablesClient(sharedCluster.s3Endpoint, testRegion, testAccessKey, testSecretKey)

	bucketName := "schema-" + randomString(8)
	created, err := client.CreateTableBucket(bucketName, nil)
	require.NoError(t, err)
	defer client.DeleteTableBucket(created.ARN)
	_, err = client.CreateNamespace(created.ARN, []string{"ns"})
	require.NoError(t, err)
	defer client.DeleteNamespace(created.ARN, []string{"ns"})

	_, err = client.CreateTable(created.ARN, []string{"ns"}, "typed", "ICEBERG", &s3tables.TableMetadata{
		Iceberg: &s3tables.IcebergMetadata{Schema: s3tables.IcebergSchema{Fields: []s3tables.IcebergSchemaField{
			{Name: "id", Type: "long", Required: true},
			{Name: "name", Type: "string"},
			{Name: "price", Type: "decimal(10,2)"},
			{Name: "ts", Type: "timestamptz"},
		}}},
	}, nil)
	require.NoError(t, err)
	defer client.DeleteTable(created.ARN, []string{"ns"}, "typed")

	loaded := loadIcebergTable(t, client, bucketName, "ns", "typed")
	metadata := loaded["metadata"].(map[string]any)
	assert.EqualValues(t, 2, metadata["format-version"])
	assert.EqualValues(t, 4, metadata["last-column-id"])
	schemas := metadata["schemas"].([]any)
	require.Len(t, schemas, 1)
	schema := schemas[0].(map[string]any)
	assert.EqualValues(t, metadata["current-schema-id"], schema["schema-id"])
	fields, err := json.Marshal(schema["fields"])
	require.NoError(t, err)
	assert.JSONEq(t, `[
		{"id": 1, "name": "id", "type": "long", "required": true},
		{"id": 2, "name": "name", "type": "string", "required": false},
		{"id": 3, "name": "price", "type": "decimal(10, 2)", "required": false},
		{"id": 4, "name": "ts", "type": "timestamptz", "required": false}
	]`, string(fields))

	again := loadIcebergTable(t, client, bucketName, "ns", "typed")
	assert.Equal(t, metadata["table-uuid"], again["metadata"].(map[string]any)["table-uuid"])

	_, err = client.CreateTable(created.ARN, []string{"ns"}, "bad", "ICEBERG", &s3tables.TableMetadata{
		Iceberg: &s3tables.IcebergMetadata{Schema: s3tables.IcebergSchema{Fields: []s3tables.IcebergSchemaField{
			{Name: "a", Type: "varchar"},
		}}},
	}, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), s3tables.ErrCodeInvalidRequest)
}

// A table created through the S3 Tables API without a schema loaded with a
// new random table-uuid every time, so a commit asserting the loaded one failed.
func TestSchemalessTableKeepsItsUUID(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	client := NewS3TablesClient(sharedCluster.s3Endpoint, testRegion, testAccessKey, testSecretKey)

	bucketName := "uuid-" + randomString(8)
	created, err := client.CreateTableBucket(bucketName, nil)
	require.NoError(t, err)
	defer client.DeleteTableBucket(created.ARN)
	_, err = client.CreateNamespace(created.ARN, []string{"ns"})
	require.NoError(t, err)
	defer client.DeleteNamespace(created.ARN, []string{"ns"})
	_, err = client.CreateTable(created.ARN, []string{"ns"}, "bare", "ICEBERG", nil, nil)
	require.NoError(t, err)
	defer client.DeleteTable(created.ARN, []string{"ns"}, "bare")

	tableUUID := loadIcebergTable(t, client, bucketName, "ns", "bare")["metadata"].(map[string]any)["table-uuid"]
	again := loadIcebergTable(t, client, bucketName, "ns", "bare")["metadata"].(map[string]any)["table-uuid"]
	require.Equal(t, tableUUID, again, "table-uuid changed between loads")

	body := []byte(`{"requirements":[{"type":"assert-table-uuid","uuid":"` + tableUUID.(string) + `"}],` +
		`"updates":[{"action":"set-properties","updates":{"owner":"test"}}]}`)
	req, err := http.NewRequest(http.MethodPost, sharedCluster.icebergEndpoint+"/v1/"+bucketName+"/namespaces/ns/tables/bare", bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	require.NoError(t, client.signRequest(req, body))
	resp, err := client.client.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, "commit: %s", respBody)

	committed := loadIcebergTable(t, client, bucketName, "ns", "bare")["metadata"].(map[string]any)
	assert.Equal(t, tableUUID, committed["table-uuid"])
	assert.Equal(t, "test", committed["properties"].(map[string]any)["owner"])
}
