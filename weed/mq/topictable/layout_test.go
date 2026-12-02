package topictable

import (
	"slices"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/mq/schema"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

func scalarField(name string, scalar schema_pb.ScalarType, required bool) *schema_pb.Field {
	return &schema_pb.Field{Name: name, Type: &schema_pb.Type{Kind: &schema_pb.Type_ScalarType{ScalarType: scalar}}, IsRequired: required}
}

func mustSchema(t *testing.T, recordType *schema_pb.RecordType) *iceberg.Schema {
	t.Helper()
	s, err := Schema(recordType)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func field(t *testing.T, s *iceberg.Schema, name string) iceberg.NestedField {
	t.Helper()
	f, ok := s.FindFieldByName(name)
	if !ok {
		t.Fatalf("no column %s in %s", name, s)
	}
	return f
}

func TestSystemColumnsLeadEverySchema(t *testing.T) {
	for _, recordType := range []*schema_pb.RecordType{nil, {Fields: []*schema_pb.Field{scalarField("a", schema_pb.ScalarType_INT32, true)}}} {
		s := mustSchema(t, recordType)
		want := []struct {
			name     string
			typ      iceberg.Type
			required bool
		}{
			{PartitionColumn, iceberg.PrimitiveTypes.String, true},
			{OffsetColumn, iceberg.PrimitiveTypes.Int64, true},
			{TsNsColumn, iceberg.PrimitiveTypes.Int64, true},
			{TsColumn, iceberg.PrimitiveTypes.TimestampTz, true},
			{KeyColumn, iceberg.PrimitiveTypes.Binary, false},
			{ValueColumn, iceberg.PrimitiveTypes.Binary, false},
		}
		fields := s.Fields()
		for i, w := range want {
			got := fields[i]
			if got.Name != w.name || !got.Type.Equals(w.typ) || got.Required != w.required {
				t.Fatalf("column %d is %s %s required=%v, want %s %s required=%v", i, got.Name, got.Type, got.Required, w.name, w.typ, w.required)
			}
		}
		ids := map[int]bool{}
		for _, f := range fields {
			if f.ID <= 0 || ids[f.ID] {
				t.Fatalf("field %s has id %d, want a fresh positive id", f.Name, f.ID)
			}
			ids[f.ID] = true
		}
	}
}

func TestSchemalessTopicStoresTheValue(t *testing.T) {
	s := mustSchema(t, nil)
	if s.NumFields() != 6 {
		t.Fatalf("%d columns, want the system columns and %s", s.NumFields(), ValueColumn)
	}
	if v := field(t, s, ValueColumn); !v.Type.Equals(iceberg.PrimitiveTypes.Binary) || v.Required {
		t.Fatalf("%s is %s required=%v", ValueColumn, v.Type, v.Required)
	}
}

func TestEveryScalarMaps(t *testing.T) {
	want := map[schema_pb.ScalarType]iceberg.Type{
		schema_pb.ScalarType_BOOL:      iceberg.PrimitiveTypes.Bool,
		schema_pb.ScalarType_INT32:     iceberg.PrimitiveTypes.Int32,
		schema_pb.ScalarType_INT64:     iceberg.PrimitiveTypes.Int64,
		schema_pb.ScalarType_FLOAT:     iceberg.PrimitiveTypes.Float32,
		schema_pb.ScalarType_DOUBLE:    iceberg.PrimitiveTypes.Float64,
		schema_pb.ScalarType_BYTES:     iceberg.PrimitiveTypes.Binary,
		schema_pb.ScalarType_STRING:    iceberg.PrimitiveTypes.String,
		schema_pb.ScalarType_TIMESTAMP: iceberg.PrimitiveTypes.TimestampTz,
		schema_pb.ScalarType_DATE:      iceberg.PrimitiveTypes.Date,
		schema_pb.ScalarType_TIME:      iceberg.PrimitiveTypes.Time,
		schema_pb.ScalarType_DECIMAL:   iceberg.DecimalTypeOf(DecimalPrecision, DecimalScale),
	}
	if len(want) != len(schema_pb.ScalarType_name) {
		t.Fatalf("%d scalar types mapped, schema_pb has %d", len(want), len(schema_pb.ScalarType_name))
	}
	recordType := &schema_pb.RecordType{}
	for scalar := range want {
		recordType.Fields = append(recordType.Fields, scalarField(strings.ToLower(scalar.String()), scalar, false))
	}
	s := mustSchema(t, recordType)
	for scalar, typ := range want {
		if got := field(t, s, strings.ToLower(scalar.String())); !got.Type.Equals(typ) {
			t.Errorf("%s maps to %s, want %s", scalar, got.Type, typ)
		}
	}
}

func TestDecimalIsTheParquetDecimal(t *testing.T) {
	s := mustSchema(t, &schema_pb.RecordType{Fields: []*schema_pb.Field{scalarField("price", schema_pb.ScalarType_DECIMAL, true)}})
	d, ok := field(t, s, "price").Type.(iceberg.DecimalType)
	if !ok || d.Precision() != 38 || d.Scale() != 18 {
		t.Fatalf("price is %s, want decimal(38, 18)", field(t, s, "price").Type)
	}
}

// A message that misses a required field still gets its row, so every record
// column is optional.
func TestRecordFieldsAreOptional(t *testing.T) {
	s := mustSchema(t, &schema_pb.RecordType{Fields: []*schema_pb.Field{
		scalarField("must", schema_pb.ScalarType_STRING, true),
		scalarField("may", schema_pb.ScalarType_STRING, false),
	}})
	if field(t, s, "must").Required || field(t, s, "may").Required {
		t.Fatalf("must required=%v may required=%v", field(t, s, "must").Required, field(t, s, "may").Required)
	}
}

func TestNestedRecordIsAStruct(t *testing.T) {
	inner := schema.RecordTypeBegin().WithField("city", schema.TypeString).WithField("zip", schema.TypeInt32).RecordTypeEnd()
	inner.Fields[0].IsRequired = true
	s := mustSchema(t, &schema_pb.RecordType{Fields: []*schema_pb.Field{
		{Name: "address", Type: &schema_pb.Type{Kind: &schema_pb.Type_RecordType{RecordType: inner}}, IsRequired: true},
	}})
	address := field(t, s, "address")
	st, ok := address.Type.(*iceberg.StructType)
	if !ok || address.Required {
		t.Fatalf("address is %s required=%v", address.Type, address.Required)
	}
	if len(st.FieldList) != 2 {
		t.Fatalf("address has %d fields", len(st.FieldList))
	}
	city, zip := field(t, s, "address.city"), field(t, s, "address.zip")
	if !city.Type.Equals(iceberg.PrimitiveTypes.String) || city.Required || !zip.Type.Equals(iceberg.PrimitiveTypes.Int32) || zip.Required {
		t.Fatalf("city %s required=%v, zip %s required=%v", city.Type, city.Required, zip.Type, zip.Required)
	}
}

func TestListsMap(t *testing.T) {
	s := mustSchema(t, &schema_pb.RecordType{Fields: []*schema_pb.Field{
		{Name: "tags", Type: schema.TypeString, IsRepeated: true},
		{Name: "scores", Type: schema.ListOf(schema.TypeDouble), IsRequired: true},
		{Name: "matrix", Type: schema.ListOf(schema.TypeInt64), IsRepeated: true},
	}})
	tags, ok := field(t, s, "tags").Type.(*iceberg.ListType)
	if !ok || !tags.Element.Equals(iceberg.PrimitiveTypes.String) || tags.ElementRequired {
		t.Fatalf("tags is %s", field(t, s, "tags").Type)
	}
	scores, ok := field(t, s, "scores").Type.(*iceberg.ListType)
	if !ok || !scores.Element.Equals(iceberg.PrimitiveTypes.Float64) || field(t, s, "scores").Required {
		t.Fatalf("scores is %s", field(t, s, "scores").Type)
	}
	matrix, ok := field(t, s, "matrix").Type.(*iceberg.ListType)
	if !ok {
		t.Fatalf("matrix is %s", field(t, s, "matrix").Type)
	}
	if inner, ok := matrix.Element.(*iceberg.ListType); !ok || !inner.Element.Equals(iceberg.PrimitiveTypes.Int64) {
		t.Fatalf("matrix is %s, want a list of lists of long", matrix)
	}
}

func TestSchemaRefusesWhatItCannotMap(t *testing.T) {
	for name, recordType := range map[string]*schema_pb.RecordType{
		"system column":  {Fields: []*schema_pb.Field{scalarField(OffsetColumn, schema_pb.ScalarType_INT64, true)}},
		"empty record":   {Fields: []*schema_pb.Field{{Name: "r", Type: &schema_pb.Type{Kind: &schema_pb.Type_RecordType{RecordType: &schema_pb.RecordType{}}}}}},
		"no type":        {Fields: []*schema_pb.Field{{Name: "x"}}},
		"unnamed":        {Fields: []*schema_pb.Field{scalarField("", schema_pb.ScalarType_INT64, true)}},
		"unknown scalar": {Fields: []*schema_pb.Field{scalarField("x", schema_pb.ScalarType(99), true)}},
	} {
		if _, err := Schema(recordType); err == nil {
			t.Errorf("%s: mapped", name)
		}
	}
}

func TestPartitionSpecAndSortOrder(t *testing.T) {
	s := mustSchema(t, &schema_pb.RecordType{Fields: []*schema_pb.Field{scalarField("a", schema_pb.ScalarType_INT32, true)}})
	spec, err := PartitionSpec(s)
	if err != nil {
		t.Fatal(err)
	}
	if spec.NumFields() != 2 {
		t.Fatalf("spec has %d fields", spec.NumFields())
	}
	identity, day := spec.Field(0), spec.Field(1)
	if identity.SourceID() != field(t, s, PartitionColumn).ID || identity.Transform != (iceberg.IdentityTransform{}) || identity.Name != PartitionColumn {
		t.Fatalf("first partition field %v", identity)
	}
	if day.SourceID() != field(t, s, TsColumn).ID || day.Transform != (iceberg.DayTransform{}) || day.Name != TsDayField {
		t.Fatalf("second partition field %v", day)
	}

	order, err := SortOrder(s)
	if err != nil {
		t.Fatal(err)
	}
	var sources []int
	for _, f := range order.Fields() {
		if f.Transform != (iceberg.IdentityTransform{}) || f.Direction != table.SortASC {
			t.Fatalf("sort field %s", &f)
		}
		sources = append(sources, f.SourceID())
	}
	if len(sources) != 2 || sources[0] != field(t, s, PartitionColumn).ID || sources[1] != field(t, s, OffsetColumn).ID {
		t.Fatalf("sorted by %v, want _partition then _offset", sources)
	}

	// the layout binds into new table metadata as-is
	if _, err := table.NewMetadata(s, &spec, order, "s3://b/ns/t", iceberg.Properties{TopicProperty: TopicPropertyValue(topic.NewTopic("ns", "t"))}); err != nil {
		t.Fatal(err)
	}
}

func TestCheckSchema(t *testing.T) {
	base := &schema_pb.RecordType{Fields: []*schema_pb.Field{
		scalarField("id", schema_pb.ScalarType_INT64, true),
		scalarField("name", schema_pb.ScalarType_STRING, false),
	}}
	tableSchema := mustSchema(t, base)
	if err := CheckSchema(tableSchema, mustSchema(t, base)); err != nil {
		t.Fatalf("same layout: %v", err)
	}
	// a table renumbered by its create still matches by name
	renumbered, err := iceberg.AssignFreshSchemaIDs(tableSchema, func() func() int { n := 100; return func() int { n++; return n } }())
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckSchema(renumbered, mustSchema(t, base)); err != nil {
		t.Fatalf("renumbered: %v", err)
	}
	// a required topic field fits an optional column
	stricter := &schema_pb.RecordType{Fields: []*schema_pb.Field{scalarField("id", schema_pb.ScalarType_INT64, true), scalarField("name", schema_pb.ScalarType_STRING, true)}}
	if err := CheckSchema(tableSchema, mustSchema(t, stricter)); err != nil {
		t.Fatalf("stricter topic: %v", err)
	}

	for name, rt := range map[string]*schema_pb.RecordType{
		"added field":  {Fields: append(base.Fields[:2:2], scalarField("extra", schema_pb.ScalarType_INT32, false))},
		"changed type": {Fields: []*schema_pb.Field{scalarField("id", schema_pb.ScalarType_INT32, true), base.Fields[1]}},
	} {
		if err := CheckSchema(tableSchema, mustSchema(t, rt)); err == nil {
			t.Errorf("%s: compatible", name)
		}
	}
	// a schemaless topic keeps every message in _value and leaves the record columns null
	if err := CheckSchema(tableSchema, mustSchema(t, nil)); err != nil {
		t.Fatalf("schemaless topic: %v", err)
	}
	// a column the topic no longer has is optional, as every record column is
	if err := CheckSchema(tableSchema, mustSchema(t, &schema_pb.RecordType{Fields: base.Fields[1:]})); err != nil {
		t.Fatalf("dropped field: %v", err)
	}

	// a table made elsewhere with a required record column could not take a
	// message missing that field, so it is not adopted
	strict := iceberg.NewSchema(0, append(slices.Clone(tableSchema.Fields()[:len(tableSchema.Fields())-2]),
		iceberg.NestedField{ID: 100, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 101, Name: "name", Type: iceberg.PrimitiveTypes.String})...)
	if err := CheckSchema(strict, mustSchema(t, base)); err == nil {
		t.Error("a table with a required record column: compatible")
	}
}

// A field named like a partition field would make the spec unbindable, so the
// schema refuses it up front.
func TestSchemaReservesPartitionFieldNames(t *testing.T) {
	_, err := Schema(&schema_pb.RecordType{Fields: []*schema_pb.Field{scalarField(TsDayField, schema_pb.ScalarType_INT32, false)}})
	if err == nil || !strings.Contains(err.Error(), "reserved") {
		t.Fatalf("got %v, want %s refused as reserved", err, TsDayField)
	}
}

// Topics whose names only split differently own different tables.
func TestTopicPropertyValueIsUnambiguous(t *testing.T) {
	if a, b := TopicPropertyValue(topic.NewTopic("a.b", "c")), TopicPropertyValue(topic.NewTopic("a", "b.c")); a == b {
		t.Fatalf("a.b/c and a/b.c both own tables marked %q", a)
	}
	if got := TopicPropertyValue(topic.NewTopic("ns", "t")); got != "ns/t" {
		t.Fatalf("got %q, want the topic's path under /topics", got)
	}
}
