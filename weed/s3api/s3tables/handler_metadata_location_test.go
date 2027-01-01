package s3tables

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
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
	assert.Equal(t, GetTablePath(renameTestBucket, "ns", "vectors"), CatalogRecordRoot(renameTestBucket, "", FormatLance, got.MetadataLocation, ""))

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
	assert.Equal(t, CatalogRecordRoot(renameTestBucket, "", FormatIceberg, location, ""), TablesPath+"/"+strings.TrimPrefix(got.WarehouseLocation, "s3://"))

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
	assert.Equal(t, CatalogRecordRoot(renameTestBucket, recordPath, FormatIceberg, rootLocation, ""), TablesPath+"/"+strings.TrimPrefix(got.WarehouseLocation, "s3://"))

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

// UpdateTableMetadataLocation takes a metadata file of the table, in the
// table's metadata directory, against the current version token.
func TestUpdateTableMetadataLocation(t *testing.T) {
	fs, m := startRenameManager(t)
	client := NewManagerClient(fs.Client)
	files := map[string][]byte{}
	m.handler.SetMetadataReader(func(_ context.Context, _, location string) ([]byte, error) {
		if data, ok := files[location]; ok {
			return data, nil
		}
		if strings.HasSuffix(location, "/unreachable.metadata.json") {
			return nil, errors.New("filer is unavailable")
		}
		return nil, filer_pb.ErrNotFound
	})
	put := func(location, tableLocation string, tableUUID uuid.UUID) string {
		metadata, err := table.NewMetadataWithUUID(iceberg.NewSchema(0), iceberg.UnpartitionedSpec, table.UnsortedSortOrder, tableLocation, nil, tableUUID)
		require.NoError(t, err)
		files[location], err = json.Marshal(metadata)
		require.NoError(t, err)
		return location
	}
	require.NoError(t, m.Execute(assignedCtx(), client, "CreateTable", &CreateTableRequest{
		TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "fresh", Format: FormatIceberg,
	}, nil, ""))
	created, err := runGetTable(t, m, fs, "ns", "fresh")
	require.NoError(t, err)
	warehouse := created.WarehouseLocation
	update := func(versionToken, location string) (int, S3TablesError) {
		return runHandler(t, m, fs.Client, "UpdateTableMetadataLocation", &UpdateTableRequest{
			TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "fresh",
			VersionToken: versionToken, MetadataLocation: location,
		})
	}

	// format version 1 leaves table-uuid optional; a table without one could
	// never take a later commit that has one
	noUUID := warehouse + "/metadata/00000-n.metadata.json"
	v1, err := table.NewMetadataWithUUID(iceberg.NewSchema(0), iceberg.UnpartitionedSpec, table.UnsortedSortOrder, warehouse, iceberg.Properties{"format-version": "1"}, uuid.New())
	require.NoError(t, err)
	var fields map[string]any
	data, err := json.Marshal(v1)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, &fields))
	delete(fields, "table-uuid")
	files[noUUID], err = json.Marshal(fields)
	require.NoError(t, err)
	parsed, err := table.ParseMetadataBytes(files[noUUID])
	require.NoError(t, err)
	require.Equal(t, uuid.Nil, parsed.TableUUID())
	status, resp := update(created.VersionToken, noUUID)
	assert.Equal(t, http.StatusBadRequest, status, resp.Message)
	unchanged, err := runGetTable(t, m, fs, "ns", "fresh")
	require.NoError(t, err)
	assert.Empty(t, unchanged.MetadataLocation)

	// The first file's writer generated the table's UUID.
	tableUUID := uuid.New()
	first := put(warehouse+"/metadata/00000-a.metadata.json", warehouse, tableUUID)
	status, resp = update(created.VersionToken, first)
	require.Equal(t, http.StatusOK, status, resp.Message)
	committed, err := runGetTable(t, m, fs, "ns", "fresh")
	require.NoError(t, err)
	assert.Equal(t, first, committed.MetadataLocation)
	assert.NotEqual(t, created.VersionToken, committed.VersionToken)
	require.NotNil(t, committed.Metadata)
	assert.Empty(t, committed.Metadata.FullMetadata, "a stored copy would be served in place of the file")
	assert.Equal(t, tableUUID.String(), committed.Metadata.Iceberg.TableUUID)

	next := put(warehouse+"/metadata/00001-b.metadata.json", warehouse, tableUUID)
	outside := put("s3://"+renameTestBucket+"/ns/t/metadata/00001-b.metadata.json", warehouse, tableUUID)
	beside := put(warehouse+"/00001-b.metadata.json", warehouse, tableUUID)
	elsewhere := put(warehouse+"/metadata/00001-c.metadata.json", "s3://"+renameTestBucket+"/ns/t", tableUUID)
	foreign := put(warehouse+"/metadata/00001-d.metadata.json", warehouse, uuid.New())
	files[warehouse+"/metadata/00001-e.metadata.json"] = []byte("{}")
	for _, tc := range []struct {
		name, versionToken, location string
		status                       int
		code                         string
	}{
		{"no version token", "", next, http.StatusBadRequest, ErrCodeInvalidRequest},
		{"stale version token", created.VersionToken, next, http.StatusConflict, ErrCodeConflict},
		{"another table's directory", committed.VersionToken, outside, http.StatusBadRequest, ErrCodeInvalidRequest},
		{"outside metadata/", committed.VersionToken, beside, http.StatusBadRequest, ErrCodeInvalidRequest},
		{"no such file", committed.VersionToken, warehouse + "/metadata/absent.metadata.json", http.StatusBadRequest, ErrCodeInvalidRequest},
		{"file that cannot be read", committed.VersionToken, warehouse + "/metadata/unreachable.metadata.json", http.StatusInternalServerError, ErrCodeInternalError},
		{"not table metadata", committed.VersionToken, warehouse + "/metadata/00001-e.metadata.json", http.StatusBadRequest, ErrCodeInvalidRequest},
		{"metadata of another location", committed.VersionToken, elsewhere, http.StatusBadRequest, ErrCodeInvalidRequest},
		{"metadata of another table", committed.VersionToken, foreign, http.StatusBadRequest, ErrCodeInvalidRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, resp := update(tc.versionToken, tc.location)
			assert.Equal(t, tc.status, status, resp.Message)
			assert.Equal(t, tc.code, resp.Type, resp.Message)
			after, err := runGetTable(t, m, fs, "ns", "fresh")
			require.NoError(t, err)
			assert.Equal(t, first, after.MetadataLocation)
		})
	}

	status, resp = update(committed.VersionToken, next)
	require.Equal(t, http.StatusOK, status, resp.Message)

	// A table created with a schema serves a stored copy, and its UUID, before
	// it has a file: the first file keeps that UUID and replaces the copy.
	require.NoError(t, m.Execute(assignedCtx(), client, "CreateTable", &CreateTableRequest{
		TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "typed", Format: FormatIceberg,
		Metadata: &TableMetadata{Iceberg: &IcebergMetadata{Schema: IcebergSchema{Fields: []IcebergSchemaField{{Name: "id", Type: "long"}}}}},
	}, nil, ""))
	typed, err := runGetTable(t, m, fs, "ns", "typed")
	require.NoError(t, err)
	require.NotEmpty(t, typed.Metadata.FullMetadata)
	served := uuid.MustParse(typed.Metadata.Iceberg.TableUUID)
	commit := func(location string) (int, S3TablesError) {
		return runHandler(t, m, fs.Client, "UpdateTableMetadataLocation", &UpdateTableRequest{
			TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "typed",
			VersionToken: typed.VersionToken, MetadataLocation: location,
		})
	}
	status, resp = commit(put(typed.WarehouseLocation+"/metadata/00000-x.metadata.json", typed.WarehouseLocation, uuid.New()))
	assert.Equal(t, http.StatusBadRequest, status, resp.Message)
	typedFirst := put(typed.WarehouseLocation+"/metadata/00000-y.metadata.json", typed.WarehouseLocation, served)
	status, resp = commit(typedFirst)
	require.Equal(t, http.StatusOK, status, resp.Message)
	typedCommitted, err := runGetTable(t, m, fs, "ns", "typed")
	require.NoError(t, err)
	assert.Equal(t, typedFirst, typedCommitted.MetadataLocation)
	assert.Empty(t, typedCommitted.Metadata.FullMetadata, "a stored copy would be served in place of the file")
	assert.Equal(t, served.String(), typedCommitted.Metadata.Iceberg.TableUUID)
}

// UpdateTableMetadataLocation is authorized as
// s3tables:UpdateTableMetadataLocation, not as UpdateTable.
func TestUpdateTableMetadataLocationPermission(t *testing.T) {
	fs, _ := startRenameManager(t)
	m := NewManager()
	bucketMeta, _ := json.Marshal(tableBucketMetadata{Name: renameTestBucket, OwnerAccountID: DefaultAccountID})
	policy := `{"Statement":[
		{"Effect":"Allow","Principal":"updater","Action":["s3tables:GetTable","s3tables:UpdateTable"],"Resource":"*"},
		{"Effect":"Allow","Principal":"committer","Action":["s3tables:GetTable","s3tables:UpdateTableMetadataLocation"],"Resource":"*"}]}`
	fs.Put(TablesPath, renameTestBucket, map[string][]byte{
		ExtendedKeyTableBucket: []byte("{}"),
		ExtendedKeyMetadata:    bucketMeta,
		ExtendedKeyPolicy:      []byte(policy),
	})
	client := NewManagerClient(fs.Client)
	req := &UpdateTableRequest{
		TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "t",
		VersionToken: "stale", MetadataLocation: "s3://" + renameTestBucket + "/ns/t/metadata/v4.metadata.json",
	}
	// a caller let in gets as far as the version token
	for identity, want := range map[string]string{"updater": ErrCodeAccessDenied, "committer": ErrCodeConflict} {
		var tableErr *S3TablesError
		require.ErrorAs(t, m.Execute(assignedCtx(), client, "UpdateTableMetadataLocation", req, nil, identity), &tableErr)
		assert.Equal(t, want, tableErr.Type, identity)
	}
}
