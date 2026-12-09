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

// createIcebergTable creates a table through the Iceberg REST catalog and
// returns the metadata location it answers with.
func createIcebergTable(t *testing.T, client *S3TablesClient, bucketName, namespace, name string) string {
	t.Helper()
	body := []byte(`{"name":"` + name + `","schema":{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","type":"long","required":true}]}}`)
	req, err := http.NewRequest(http.MethodPost, sharedCluster.icebergEndpoint+"/v1/"+bucketName+"/namespaces/"+namespace+"/tables", bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	require.NoError(t, client.signRequest(req, body))
	resp, err := client.client.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, "create %s.%s: %s", namespace, name, respBody)
	var created struct {
		MetadataLocation string `json:"metadata-location"`
	}
	require.NoError(t, json.Unmarshal(respBody, &created))
	require.NotEmpty(t, created.MetadataLocation)
	return created.MetadataLocation
}

// GetTableMetadataLocation had no route, so the AWS SDKs' call for it failed.
func TestGetTableMetadataLocationREST(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	client := NewS3TablesClient(sharedCluster.s3Endpoint, testRegion, testAccessKey, testSecretKey)

	bucketName := "metaloc-" + randomString(8)
	created, err := client.CreateTableBucket(bucketName, nil)
	require.NoError(t, err)
	defer client.DeleteTableBucket(created.ARN)
	_, err = client.CreateNamespace(created.ARN, []string{"ns"})
	require.NoError(t, err)
	defer client.DeleteNamespace(created.ARN, []string{"ns"})

	// Created through the S3 Tables API: no metadata file yet.
	_, err = client.CreateTable(created.ARN, []string{"ns"}, "bare", "ICEBERG", nil, nil)
	require.NoError(t, err)
	defer client.DeleteTable(created.ARN, []string{"ns"}, "bare")
	bare, err := client.GetTable(created.ARN, []string{"ns"}, "bare")
	require.NoError(t, err)
	got, err := client.GetTableMetadataLocation(created.ARN, "ns", "bare")
	require.NoError(t, err)
	assert.Equal(t, &s3tables.GetTableMetadataLocationResponse{
		VersionToken:      bare.VersionToken,
		WarehouseLocation: bare.WarehouseLocation,
	}, got)
	assert.NotEmpty(t, got.WarehouseLocation)

	// Created through the Iceberg catalog: the metadata file it wrote.
	metadataLocation := createIcebergTable(t, client, bucketName, "ns", "cataloged")
	defer client.DeleteTable(created.ARN, []string{"ns"}, "cataloged")
	cataloged, err := client.GetTable(created.ARN, []string{"ns"}, "cataloged")
	require.NoError(t, err)
	got, err = client.GetTableMetadataLocation(created.ARN, "ns", "cataloged")
	require.NoError(t, err)
	assert.Equal(t, cataloged.VersionToken, got.VersionToken)
	assert.Equal(t, metadataLocation, got.MetadataLocation)
	assert.Equal(t, metadataLocation, got.WarehouseLocation+"/metadata/v1.metadata.json")

	_, err = client.GetTableMetadataLocation(created.ARN, "ns", "missing")
	require.Error(t, err)
	assert.Contains(t, err.Error(), s3tables.ErrCodeNoSuchTable)
}
