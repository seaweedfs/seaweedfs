package s3tables

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetTableMetadataLocation(t *testing.T) {
	fs, m := startRenameManager(t)
	client := NewManagerClient(fs.Client)
	getIn := func(namespace, name string) (*GetTableMetadataLocationResponse, error) {
		resp := &GetTableMetadataLocationResponse{}
		err := m.Execute(assignedCtx(), client, "GetTableMetadataLocation", &GetTableRequest{
			TableBucketARN: mustBucketARN(t),
			Namespace:      []string{namespace},
			Name:           name,
		}, resp, "")
		return resp, err
	}
	get := func(name, _ string) (*GetTableMetadataLocationResponse, error) {
		return getIn("ns", name)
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

	// A Lance table's location is its dataset root, with no metadata file
	// under a /metadata/ segment; the root is where its files are, as the
	// catalog's claims and purges also take it.
	require.NoError(t, m.Execute(assignedCtx(), client, "CreateTable", &CreateTableRequest{
		TableBucketARN:   mustBucketARN(t),
		Namespace:        []string{"ns"},
		Name:             "vectors",
		Format:           FormatLance,
		MetadataLocation: "s3://" + renameTestBucket + "/ns/vectors",
	}, nil, ""))
	got, err = get("vectors", "")
	require.NoError(t, err)
	assert.Equal(t, "s3://"+renameTestBucket+"/ns/vectors", got.MetadataLocation)
	assert.Equal(t, "s3://"+renameTestBucket+"/ns/vectors", got.WarehouseLocation)
	assert.Equal(t, GetTablePath(renameTestBucket, "ns", "vectors"), CatalogRecordRoot(renameTestBucket, "", got.MetadataLocation, ""))

	// A registered file outside a /metadata/ directory: the answer is the
	// directory the catalog itself keeps the table's files under.
	location := "s3://" + renameTestBucket + "/ns/reg/custom.json"
	require.NoError(t, m.Execute(assignedCtx(), client, "RegisterTable", &RegisterTableRequest{
		TableBucketARN:   mustBucketARN(t),
		Namespace:        []string{"ns"},
		Name:             "reg",
		MetadataLocation: location,
	}, nil, ""))
	got, err = get("reg", "")
	require.NoError(t, err)
	assert.Equal(t, location, got.MetadataLocation)
	assert.Equal(t, CatalogRecordRoot(renameTestBucket, "", location, ""), TablesPath+"/"+strings.TrimPrefix(got.WarehouseLocation, "s3://"))

	// A file at metadata/ directly under the bucket reduces to the bucket
	// root, which holds every table's files; the catalog keeps such a
	// table's files under its name path instead.
	nsMeta, _ := json.Marshal(namespaceMetadata{Namespace: []string{"metadata"}, OwnerAccountID: DefaultAccountID})
	fs.Put(GetTableBucketPath(renameTestBucket), "metadata", map[string][]byte{ExtendedKeyMetadata: nsMeta})
	rootLocation := "s3://" + renameTestBucket + "/metadata/custom.json"
	require.NoError(t, m.Execute(assignedCtx(), client, "RegisterTable", &RegisterTableRequest{
		TableBucketARN:   mustBucketARN(t),
		Namespace:        []string{"metadata"},
		Name:             "rooted",
		MetadataLocation: rootLocation,
	}, nil, ""))
	got, err = getIn("metadata", "rooted")
	require.NoError(t, err)
	assert.Equal(t, rootLocation, got.MetadataLocation)
	recordPath := GetTablePath(renameTestBucket, "metadata", "rooted")
	assert.Equal(t, CatalogRecordRoot(renameTestBucket, recordPath, rootLocation, ""), TablesPath+"/"+strings.TrimPrefix(got.WarehouseLocation, "s3://"))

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
