package rowingest

import (
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
)

func TestUnsupportedSchemas(t *testing.T) {
	nested := func(t iceberg.Type) *iceberg.StructType {
		return &iceberg.StructType{FieldList: []iceberg.NestedField{{ID: 101, Name: "x", Type: t}}}
	}
	cases := []struct {
		name   string
		typ    iceberg.Type
		path   string
		reason string
	}{
		{"variant", iceberg.VariantType{}, "c", "needs an Iceberg v3 table"},
		{"geometry", iceberg.GeometryType{}, "c", "needs an Iceberg v3 table"},
		{"geography", iceberg.GeographyType{}, "c", "needs an Iceberg v3 table"},
		{"unknown", iceberg.UnknownType{}, "c", "needs an Iceberg v3 table"},
		{"timestamp_ns", iceberg.TimestampNsType{}, "c", "needs an Iceberg v3 table"},
		{"nested timestamptz_ns", nested(iceberg.TimestampTzNsType{}), "c.x", "needs an Iceberg v3 table"},
		{"struct map key", &iceberg.MapType{KeyID: 102, KeyType: nested(iceberg.PrimitiveTypes.Int32), ValueID: 103, ValueType: iceberg.PrimitiveTypes.Int32}, "c", "map key must be a primitive"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := NewValidator(iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "c", Type: c.typ}))
			wantError(t, err, 0, c.path, c.reason)
		})
	}
}

// deepSchema nests structs so that its leaf is depth fields deep.
func deepSchema(depth int) (*iceberg.Schema, string) {
	var typ iceberg.Type = iceberg.PrimitiveTypes.Int32
	row := "1"
	for i := depth; i > 1; i-- {
		typ = &iceberg.StructType{FieldList: []iceberg.NestedField{{ID: i, Name: "f", Type: typ}}}
		row = `{"f":` + row + `}`
	}
	return iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "f", Type: typ}), `{"f":` + row + `}`
}

func TestDepthLimit(t *testing.T) {
	schema, _ := deepSchema(MaxDepth)
	mustValidator(t, schema)

	schema, _ = deepSchema(MaxDepth + 1)
	_, err := NewValidator(schema)
	wantError(t, err, 0, strings.TrimSuffix(strings.Repeat("f.", MaxDepth+1), "."), "deeper than 32")
}
