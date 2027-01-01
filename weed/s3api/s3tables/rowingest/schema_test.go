package rowingest

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/iceberg-go"
)

// defaultsSchema reads write-defaults the way table metadata carries them.
func defaultsSchema(t *testing.T) *iceberg.Schema {
	t.Helper()
	var schema iceberg.Schema
	err := json.Unmarshal([]byte(`{"type":"struct","schema-id":0,"fields":[
		{"id":1,"name":"id","required":true,"type":"long"},
		{"id":2,"name":"opt","required":false,"type":"string"},
		{"id":3,"name":"optDef","required":false,"type":"string","write-default":"dflt"},
		{"id":4,"name":"reqDef","required":true,"type":"int","write-default":7},
		{"id":5,"name":"decDef","required":false,"type":"decimal(5, 2)","write-default":"1.50"},
		{"id":6,"name":"dateDef","required":false,"type":"date","write-default":"2026-01-15"},
		{"id":7,"name":"fixedDef","required":false,"type":"fixed[2]","write-default":"0aff"},
		{"id":8,"name":"st","required":false,"type":{"type":"struct","fields":[
			{"id":9,"name":"inner","required":true,"type":"boolean","write-default":true}]}}
	]}`), &schema)
	if err != nil {
		t.Fatal(err)
	}
	return &schema
}

func TestOmissionVersusNull(t *testing.T) {
	v := mustValidator(t, defaultsSchema(t))
	batch := mustDecode(t, v, FormatJSON, []byte(`{"id":1}
{"id":2,"opt":null,"optDef":null,"decDef":null,"st":{}}
{"id":3,"opt":"x","optDef":"y","reqDef":8,"st":null}`))
	want := map[string]string{
		"opt":      `[(null) (null) "x"]`,
		"optDef":   `["dflt" (null) "y"]`,
		"reqDef":   `[7 7 8]`,
		"dateDef":  `[2026-01-15 2026-01-15 2026-01-15]`,
		"fixedDef": `["\n\xff" "\n\xff" "\n\xff"]`,
		"st":       `{[(null) true (null)]}`,
	}
	for name, w := range want {
		if got := fmt.Sprint(column(batch.Record, name)); got != w {
			t.Errorf("%s = %s, want %s", name, got, w)
		}
	}
	dec := column(batch.Record, "decDef").(*array.Decimal128)
	if dec.Value(0).ToString(2) != "1.50" || !dec.IsNull(1) {
		t.Errorf("decDef = %s", dec)
	}

	_, err := v.Decode(FormatJSON, []byte(`{"id":1,"reqDef":null}`))
	wantError(t, err, 1, "reqDef", "null for a required field")
	_, err = v.Decode(FormatJSON, []byte(`{"id":1,"st":{"inner":null}}`))
	wantError(t, err, 1, "st.inner", "null for a required field")
}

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
		{"fixed[0]", iceberg.MustFixedTypeOf(0), "c", "has no bytes"},
		{"empty struct", &iceberg.StructType{}, "c", "struct has no fields"},
		{"empty struct in a list", &iceberg.ListType{ElementID: 102, Element: &iceberg.StructType{}}, "c.element", "struct has no fields"},
		{"struct map key", &iceberg.MapType{KeyID: 102, KeyType: nested(iceberg.PrimitiveTypes.Int32), ValueID: 103, ValueType: iceberg.PrimitiveTypes.Int32}, "c", "map key must be a primitive"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := NewValidator(iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "c", Type: c.typ}))
			wantError(t, err, 0, c.path, c.reason)
		})
	}
}

// A batch of a schema with no columns would hold no rows, so the schema is
// refused rather than dropping the rows it accepts.
func TestNoColumns(t *testing.T) {
	_, err := NewValidator(iceberg.NewSchema(0))
	wantError(t, err, 0, "", "no columns")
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
	schema, row := deepSchema(MaxDepth)
	v := mustValidator(t, schema)
	mustDecode(t, v, FormatJSON, []byte(row))

	schema, _ = deepSchema(MaxDepth + 1)
	_, err := NewValidator(schema)
	wantError(t, err, 0, strings.TrimSuffix(strings.Repeat("f.", MaxDepth+1), "."), "deeper than 32")
}

// The decoders add slots up as int64 and Arrow reserves many of them at a
// time, so a schema is held to a width: for one column and for all of them.
func TestWidthLimit(t *testing.T) {
	fixed := iceberg.MustFixedTypeOf
	fields := func(firstID int, types ...iceberg.Type) []iceberg.NestedField {
		var fs []iceberg.NestedField
		for i, typ := range types {
			fs = append(fs, iceberg.NestedField{ID: firstID + i, Name: fmt.Sprintf("c%d", i), Type: typ})
		}
		return fs
	}
	list := func(id int, elem iceberg.Type) iceberg.Type {
		return &iceberg.ListType{ElementID: id, Element: elem}
	}
	const half = MaxSchemaWidth / 2
	mustValidator(t, iceberg.NewSchema(0, fields(1, fixed(MaxSchemaWidth))...))
	mustValidator(t, iceberg.NewSchema(0, fields(1, fixed(half), list(101, fixed(half-offsetBytes)))...))

	cases := []struct {
		name    string
		columns []iceberg.Type
		path    string
		reason  string
	}{
		{"column", []iceberg.Type{fixed(MaxSchemaWidth + 1)}, "c0", "is wider than"},
		{"columns whose sum wraps", []iceberg.Type{fixed(8), fixed(math.MaxInt), fixed(math.MaxInt), fixed(2)}, "c1", "is wider than"},
		{"list element", []iceberg.Type{list(101, fixed(math.MaxInt))}, "c0.element", "is wider than"},
		{"columns", []iceberg.Type{fixed(half), fixed(half + 1)}, "c1", "in total"},
		{"struct in a list", []iceberg.Type{list(101, &iceberg.StructType{FieldList: fields(102, fixed(half), fixed(half+1))})}, "c0.element.c1", "in total"},
		{"lists", []iceberg.Type{list(101, fixed(half)), list(102, list(103, fixed(half)))}, "c1", "in total"},
		{"map", []iceberg.Type{&iceberg.MapType{KeyID: 101, KeyType: fixed(half), ValueID: 102, ValueType: fixed(half)}}, "c0", "in total"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := NewValidator(iceberg.NewSchema(0, fields(1, c.columns...)...))
			wantError(t, err, 0, c.path, c.reason)
		})
	}
}

func TestTypedDecimalDefault(t *testing.T) {
	typ := iceberg.MustDecimalTypeOf(5, 2)
	v, err := defaultValue(typ, iceberg.Decimal{Val: decimal128.FromI64(-1500), Scale: 3})
	if err != nil || v.(decimal128.Num).ToString(2) != "-1.50" {
		t.Errorf("1.500 at scale 2 = %v, %v", v, err)
	}
	if _, err := defaultValue(typ, iceberg.Decimal{Val: decimal128.FromI64(1505), Scale: 3}); err == nil || !strings.Contains(err.Error(), "beyond scale 2") {
		t.Errorf("1.505 at scale 2: %v", err)
	}
}

// Metadata JSON decodes a long write-default as a float64, which rounds
// values beyond 2^53-1.
func TestLongDefaultBeyondFloatPrecision(t *testing.T) {
	schemaWithDefault := func(def string) *iceberg.Schema {
		var schema iceberg.Schema
		if err := json.Unmarshal([]byte(`{"type":"struct","schema-id":0,"fields":[
			{"id":1,"name":"big","required":true,"type":"long","write-default":`+def+`}]}`), &schema); err != nil {
			t.Fatal(err)
		}
		return &schema
	}
	mustValidator(t, schemaWithDefault("-9007199254740991"))
	schema := schemaWithDefault("9007199254740993")
	mustValidator(t, schema)
	v, err := defaultValue(iceberg.PrimitiveTypes.Int64, schema.Fields()[0].WriteDefault)
	if err != nil || v != int64(9007199254740993) {
		t.Errorf("default = %v (%T), %v; want 9007199254740993", v, v, err)
	}
}
