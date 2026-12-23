package s3tables

import (
	"net/http"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A table created with a schema carries Iceberg metadata holding that schema,
// so the REST catalog serves it instead of an empty one.
func TestCreateTableKeepsSchema(t *testing.T) {
	fs, m := startRenameManager(t)

	status, resp := runHandler(t, m, fs.Client, "CreateTable", &CreateTableRequest{
		TableBucketARN: mustBucketARN(t),
		Namespace:      []string{"ns"},
		Name:           "typed",
		Format:         FormatIceberg,
		Metadata: &TableMetadata{Iceberg: &IcebergMetadata{Schema: IcebergSchema{Fields: []IcebergSchemaField{
			{Name: "id", Type: "long", Required: true},
			{Name: "name", Type: "string"},
			{Name: "price", Type: "decimal(10,2)"},
			{Name: "ts", Type: "timestamptz"},
		}}}},
	})
	require.Equal(t, http.StatusOK, status, "%+v", resp)

	got, err := runGetTable(t, m, fs, "ns", "typed")
	require.NoError(t, err)
	require.NotNil(t, got.Metadata)
	require.NotNil(t, got.Metadata.Iceberg)
	require.NotEmpty(t, got.Metadata.FullMetadata)
	metadata, err := table.ParseMetadataBytes(got.Metadata.FullMetadata)
	require.NoError(t, err)

	assert.Equal(t, got.Metadata.Iceberg.TableUUID, metadata.TableUUID().String())
	assert.Equal(t, got.WarehouseLocation, metadata.Location())
	assert.Equal(t, 2, metadata.FormatVersion())
	assert.Equal(t, 4, metadata.LastColumnID())
	assert.True(t, metadata.PartitionSpec().IsUnpartitioned())
	assert.Equal(t, []iceberg.NestedField{
		{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String},
		{ID: 3, Name: "price", Type: iceberg.MustDecimalTypeOf(10, 2)},
		{ID: 4, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz},
	}, metadata.CurrentSchema().Fields())
}

func TestCreateTableSchemaFieldIDs(t *testing.T) {
	schema, err := (&TableMetadata{Iceberg: &IcebergMetadata{Schema: IcebergSchema{Fields: []IcebergSchemaField{
		{Name: "a", Type: "int"},
		{ID: 7, Name: "b", Type: "int"},
		{Name: "c", Type: "boolean", Required: true},
	}}}}).IcebergSchema()
	require.NoError(t, err)
	var ids []int
	for _, f := range schema.Fields() {
		ids = append(ids, f.ID)
	}
	assert.Equal(t, []int{8, 7, 9}, ids, "given ids are kept, the rest follow the highest")

	schema, err = (&TableMetadata{Iceberg: &IcebergMetadata{Schema: IcebergSchema{Fields: []IcebergSchemaField{
		{ID: iceberg.MaxStructFieldID, Name: "a", Type: "int"},
	}}}}).IcebergSchema()
	require.NoError(t, err, "the largest user field id is allowed")
	assert.Equal(t, iceberg.MaxStructFieldID, schema.Fields()[0].ID)

	for name, fields := range map[string][]IcebergSchemaField{
		"unknown type":              {{Name: "a", Type: "varchar"}},
		"nested type":               {{Name: "a", Type: "struct<b: int>"}},
		"repeated name":             {{Name: "a", Type: "int"}, {Name: "a", Type: "long"}},
		"repeated id":               {{ID: 1, Name: "a", Type: "int"}, {ID: 1, Name: "b", Type: "int"}},
		"missing type":              {{Name: "a"}},
		"negative id":               {{ID: -1, Name: "a", Type: "int"}},
		"missing name":              {{Type: "int"}},
		"reserved id":               {{ID: iceberg.MaxStructFieldID + 1, Name: "a", Type: "int"}},
		"assigned past the last id": {{ID: iceberg.MaxStructFieldID, Name: "a", Type: "int"}, {Name: "b", Type: "int"}},
	} {
		_, err := (&TableMetadata{Iceberg: &IcebergMetadata{Schema: IcebergSchema{Fields: fields}}}).IcebergSchema()
		assert.Error(t, err, name)
	}
}

func TestCreateTableRejectsInvalidSchema(t *testing.T) {
	fs, m := startRenameManager(t)
	status, resp := runHandler(t, m, fs.Client, "CreateTable", &CreateTableRequest{
		TableBucketARN: mustBucketARN(t),
		Namespace:      []string{"ns"},
		Name:           "bad",
		Format:         FormatIceberg,
		Metadata: &TableMetadata{Iceberg: &IcebergMetadata{Schema: IcebergSchema{Fields: []IcebergSchemaField{
			{Name: "a", Type: "varchar"},
		}}}},
	})
	assert.Equal(t, http.StatusBadRequest, status)
	assert.Equal(t, ErrCodeInvalidRequest, resp.Type)
	_, err := runGetTable(t, m, fs, "ns", "bad")
	assert.Error(t, err, "a refused create must not leave a table")
}
