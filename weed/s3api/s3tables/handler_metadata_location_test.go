package s3tables

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetTableMetadataLocation(t *testing.T) {
	fs, m := startRenameManager(t)
	client := NewManagerClient(fs.Client)
	get := func(name, identity string) (*GetTableMetadataLocationResponse, error) {
		resp := &GetTableMetadataLocationResponse{}
		err := m.Execute(assignedCtx(), client, "GetTableMetadataLocation", &GetTableRequest{
			TableBucketARN: mustBucketARN(t),
			Namespace:      []string{"ns"},
			Name:           name,
		}, resp, identity)
		return resp, err
	}

	table, err := runGetTable(t, m, fs, "ns", "t")
	require.NoError(t, err)
	got, err := get("t", "")
	require.NoError(t, err)
	assert.Equal(t, &GetTableMetadataLocationResponse{
		VersionToken:      table.VersionToken,
		MetadataLocation:  "s3://" + renameTestBucket + "/ns/t/metadata/v3.metadata.json",
		WarehouseLocation: "s3://" + renameTestBucket + "/ns/t",
	}, got)

	// A table created without a location has no metadata file yet; its
	// warehouse is the directory assigned at create.
	require.NoError(t, m.Execute(assignedCtx(), client, "CreateTable", &CreateTableRequest{
		TableBucketARN: mustBucketARN(t),
		Namespace:      []string{"ns"},
		Name:           "fresh",
		Format:         FormatIceberg,
	}, nil, ""))
	fresh, err := runGetTable(t, m, fs, "ns", "fresh")
	require.NoError(t, err)
	require.NotEmpty(t, fresh.WarehouseLocation)
	got, err = get("fresh", "")
	require.NoError(t, err)
	assert.Equal(t, &GetTableMetadataLocationResponse{
		VersionToken:      fresh.VersionToken,
		WarehouseLocation: fresh.WarehouseLocation,
	}, got)

	_, err = get("missing", "")
	var tableErr *S3TablesError
	require.ErrorAs(t, err, &tableErr)
	assert.Equal(t, ErrCodeNoSuchTable, tableErr.Type)
}

// GetTableMetadataLocation is authorized as s3tables:GetTableMetadataLocation,
// not as GetTable.
func TestGetTableMetadataLocationPermission(t *testing.T) {
	fs, _ := startRenameManager(t)
	m := NewManager()
	bucketMeta, _ := json.Marshal(tableBucketMetadata{Name: renameTestBucket, OwnerAccountID: DefaultAccountID})
	policy := `{"Statement":[
		{"Effect":"Allow","Principal":"getter","Action":"s3tables:GetTable","Resource":"*"},
		{"Effect":"Allow","Principal":"locator","Action":"s3tables:GetTableMetadataLocation","Resource":"*"}]}`
	fs.Put(TablesPath, renameTestBucket, map[string][]byte{
		ExtendedKeyTableBucket: []byte("{}"),
		ExtendedKeyMetadata:    bucketMeta,
		ExtendedKeyPolicy:      []byte(policy),
	})
	client := NewManagerClient(fs.Client)
	req := &GetTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "t"}

	for identity, operations := range map[string]map[string]bool{
		"getter":  {"GetTable": true, "GetTableMetadataLocation": false},
		"locator": {"GetTable": false, "GetTableMetadataLocation": true},
	} {
		for operation, allowed := range operations {
			err := m.Execute(assignedCtx(), client, operation, req, nil, identity)
			if allowed {
				assert.NoError(t, err, fmt.Sprintf("%s %s", identity, operation))
			} else {
				assert.Error(t, err, fmt.Sprintf("%s %s", identity, operation))
			}
		}
	}
}
