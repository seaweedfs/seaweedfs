package s3tables

import (
	"encoding/json"
	"fmt"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
)

// IcebergSchema is the Iceberg schema a CreateTable request declares, or nil
// when it declares none or brings its own full metadata. As in AWS S3 Tables,
// a field keeps the id it was given, the rest are numbered after the highest
// id, and a field is optional unless marked required.
func (m *TableMetadata) IcebergSchema() (*iceberg.Schema, error) {
	if m == nil || m.Iceberg == nil || len(m.FullMetadata) > 0 || len(m.Iceberg.Schema.Fields) == 0 {
		return nil, nil
	}
	type field struct {
		ID       int    `json:"id"`
		Name     string `json:"name"`
		Type     string `json:"type"`
		Required bool   `json:"required"`
	}
	nextID := 0
	for _, f := range m.Iceberg.Schema.Fields {
		if f.ID < 0 {
			return nil, fmt.Errorf("schema field %q has invalid id %d", f.Name, f.ID)
		}
		nextID = max(nextID, f.ID)
	}
	fields := make([]field, 0, len(m.Iceberg.Schema.Fields))
	ids, names := make(map[int]bool), make(map[string]bool)
	for _, f := range m.Iceberg.Schema.Fields {
		if f.Name == "" || f.Type == "" {
			return nil, fmt.Errorf("schema fields need a name and a type")
		}
		if f.ID == 0 {
			nextID++
			f.ID = nextID
		}
		if f.ID > iceberg.MaxStructFieldID {
			return nil, fmt.Errorf("schema field %q id %d is above the largest field id %d", f.Name, f.ID, iceberg.MaxStructFieldID)
		}
		if ids[f.ID] || names[f.Name] {
			return nil, fmt.Errorf("schema field %q repeats a name or id", f.Name)
		}
		ids[f.ID], names[f.Name] = true, true
		fields = append(fields, field(f))
	}
	raw, err := json.Marshal(map[string]any{"type": "struct", "schema-id": 0, "fields": fields})
	if err != nil {
		return nil, err
	}
	var schema iceberg.Schema
	if err := json.Unmarshal(raw, &schema); err != nil {
		return nil, err
	}
	return &schema, nil
}

// newIcebergMetadata is the first metadata of an unpartitioned, unsorted table
// with schema at location, keeping the schema's field ids.
func newIcebergMetadata(schema *iceberg.Schema, location string, tableUUID uuid.UUID) ([]byte, error) {
	b, err := table.NewMetadataBuilder(table.DefaultFormatVersion)
	if err != nil {
		return nil, err
	}
	spec, sortOrder := iceberg.NewPartitionSpecID(0), table.UnsortedSortOrder
	for _, step := range []func() error{
		func() error { return b.SetUUID(tableUUID) },
		func() error { return b.AddSchema(schema) },
		func() error { return b.SetCurrentSchemaID(-1) },
		func() error { return b.AddPartitionSpec(&spec, true) },
		func() error { return b.SetDefaultSpecID(-1) },
		func() error { return b.AddSortOrder(&sortOrder) },
		func() error { return b.SetDefaultSortOrderID(-1) },
		func() error { return b.SetLoc(location) },
	} {
		if err := step(); err != nil {
			return nil, err
		}
	}
	metadata, err := b.Build()
	if err != nil {
		return nil, err
	}
	return json.Marshal(metadata)
}
