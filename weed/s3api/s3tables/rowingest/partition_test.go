package rowingest

import (
	"bytes"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
)

func partitionSchema() *iceberg.Schema {
	return iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "region", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 3, Name: "at", Type: iceberg.PrimitiveTypes.TimestampTz},
		iceberg.NestedField{ID: 4, Name: "st", Type: &iceberg.StructType{FieldList: []iceberg.NestedField{
			{ID: 5, Name: "name", Type: iceberg.PrimitiveTypes.String},
		}}},
		iceberg.NestedField{ID: 6, Name: "tags", Type: &iceberg.ListType{ElementID: 7, Element: iceberg.PrimitiveTypes.String}},
	)
}

func mustSpec(t *testing.T, schema *iceberg.Schema, fields ...iceberg.PartitionField) iceberg.PartitionSpec {
	t.Helper()
	var opts []iceberg.PartitionOption
	for _, f := range fields {
		id := f.FieldID
		opts = append(opts, iceberg.AddPartitionFieldBySourceID(f.FirstSourceID(), f.Name, f.Transform, schema, &id))
	}
	spec, err := iceberg.NewPartitionSpecOpts(opts...)
	if err != nil {
		t.Fatal(err)
	}
	return spec
}

func pf(source, id int, name string, transform iceberg.Transform) iceberg.PartitionField {
	return iceberg.PartitionField{SourceIDs: []int{source}, FieldID: id, Name: name, Transform: transform}
}

func TestPartitionTuples(t *testing.T) {
	schema := partitionSchema()
	spec := mustSpec(t, schema,
		pf(2, 1000, "region", iceberg.IdentityTransform{}),
		pf(3, 1001, "at_day", iceberg.DayTransform{}),
		pf(2, 1002, "region_bucket", iceberg.BucketTransform{NumBuckets: 16}),
		pf(5, 1003, "name_trunc", iceberg.TruncateTransform{Width: 3}),
		pf(1, 1004, "gone", iceberg.VoidTransform{}),
	)
	p, err := NewPartitioner(schema, spec)
	if err != nil {
		t.Fatal(err)
	}
	v := mustValidator(t, schema)
	batch := mustDecode(t, v, FormatJSON, []byte(`{"id":1,"region":"us east","at":"2026-01-15T23:30:00-01:00","st":{"name":"alpha"}}
{"id":2,"region":"us east","at":"2026-01-16T00:30:00Z","st":{"name":"alpine"}}
{"id":3,"st":null}
{"id":4,"region":null,"st":{}}`))
	if err := p.Assign(batch); err != nil {
		t.Fatal(err)
	}
	if want := []int{0, 0, 1, 1}; !reflect.DeepEqual(batch.RowPartition, want) {
		t.Fatalf("row partitions %v, want %v", batch.RowPartition, want)
	}

	// an independent evaluation of each row through the spec's transforms
	apply := func(tr iceberg.Transform, lit iceberg.Literal) any {
		return tr.Apply(iceberg.Optional[iceberg.Literal]{Val: lit, Valid: true}).Val.Any()
	}
	ts, _ := parseTimestamp("2026-01-16T00:30:00Z", true)
	want0 := map[int]any{
		1000: "us east",
		1001: apply(iceberg.DayTransform{}, iceberg.NewLiteral(iceberg.Timestamp(ts))),
		1002: apply(iceberg.BucketTransform{NumBuckets: 16}, iceberg.NewLiteral("us east")),
		1003: "alp",
		1004: nil,
	}
	if got := batch.Partitions[0].Values; !reflect.DeepEqual(got, want0) {
		t.Errorf("tuple 0 = %v, want %v", got, want0)
	}
	if got := batch.Partitions[0].Path; !strings.HasPrefix(got, "region=us+east/at_day=2026-01-16/region_bucket=") || !strings.HasSuffix(got, "/name_trunc=alp/gone=null") {
		t.Errorf("path %s", got)
	}
	want1 := map[int]any{1000: nil, 1001: nil, 1002: nil, 1003: nil, 1004: nil}
	if got := batch.Partitions[1].Values; !reflect.DeepEqual(got, want1) {
		t.Errorf("tuple 1 = %v, want %v", got, want1)
	}
}

func TestUnpartitioned(t *testing.T) {
	schema := partitionSchema()
	p, err := NewPartitioner(schema, *iceberg.UnpartitionedSpec)
	if err != nil {
		t.Fatal(err)
	}
	batch := mustDecode(t, mustValidator(t, schema), FormatJSON, []byte("{\"id\":1}\n{\"id\":2}"))
	if err := p.Assign(batch); err != nil {
		t.Fatal(err)
	}
	if len(batch.Partitions) != 1 || len(batch.Partitions[0].Values) != 0 || !reflect.DeepEqual(batch.RowPartition, []int{0, 0}) {
		t.Errorf("partitions %v rows %v", batch.Partitions, batch.RowPartition)
	}
}

func TestPartitionLimits(t *testing.T) {
	schema := partitionSchema()
	v := mustValidator(t, schema)

	byID, err := NewPartitioner(schema, mustSpec(t, schema, pf(1, 1000, "id", iceberg.IdentityTransform{})))
	if err != nil {
		t.Fatal(err)
	}
	var rows bytes.Buffer
	for i := 1; i <= MaxPartitionTuples; i++ {
		fmt.Fprintf(&rows, "{\"id\":%d}\n", i)
	}
	batch := mustDecode(t, v, FormatJSON, rows.Bytes())
	if err := byID.Assign(batch); err != nil || len(batch.Partitions) != MaxPartitionTuples {
		t.Fatalf("%d tuples: %v", len(batch.Partitions), err)
	}
	fmt.Fprintf(&rows, "{\"id\":1}\n{\"id\":%d}\n", MaxPartitionTuples+1)
	batch = mustDecode(t, v, FormatJSON, rows.Bytes())
	wantError(t, byID.Assign(batch), MaxPartitionTuples+2, "", "more than 1000 partitions")

	byRegion, err := NewPartitioner(schema, mustSpec(t, schema, pf(2, 1000, "region", iceberg.IdentityTransform{})))
	if err != nil {
		t.Fatal(err)
	}
	long := strings.Repeat("é", MaxPartitionValueLength)
	batch = mustDecode(t, v, FormatJSON, []byte(`{"id":1,"region":"`+long+`"}`))
	if err := byRegion.Assign(batch); err != nil {
		t.Fatalf("%d characters: %v", MaxPartitionValueLength, err)
	}
	batch = mustDecode(t, v, FormatJSON, []byte(`{"id":1,"region":"a"}`+"\n"+`{"id":1,"region":"`+long+`x"}`))
	err = byRegion.Assign(batch)
	wantError(t, err, 2, "region", "longer than 1024 characters")
	if strings.Contains(err.Error(), "éé") {
		t.Errorf("error leaks the value: %v", err)
	}
}

func TestPartitionSpecRejects(t *testing.T) {
	schema := partitionSchema()
	cases := []struct {
		name   string
		field  iceberg.PartitionField
		path   string
		reason string
	}{
		{"source in a list", pf(7, 1000, "tag", iceberg.IdentityTransform{}), "", "no source column outside lists and maps"},
		{"source is a struct", pf(4, 1000, "st", iceberg.IdentityTransform{}), "", "no source column"},
		{"day of a string", pf(2, 1000, "region_day", iceberg.DayTransform{}), "region", "does not apply to string"},
		{"two sources", iceberg.PartitionField{SourceIDs: []int{1, 2}, FieldID: 1000, Name: "multi", Transform: iceberg.BucketTransform{NumBuckets: 2}}, "", "more than one source"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := NewPartitioner(schema, iceberg.NewPartitionSpec(c.field))
			wantError(t, err, 0, c.path, c.reason)
		})
	}
}

func TestVoidTransformPointer(t *testing.T) {
	schema := partitionSchema()
	p, err := NewPartitioner(schema, iceberg.NewPartitionSpec(pf(1, 1000, "gone", &iceberg.VoidTransform{})))
	if err != nil {
		t.Fatal(err)
	}
	batch := mustDecode(t, mustValidator(t, schema), FormatJSON, []byte(`{"id":1}`))
	if err := p.Assign(batch); err != nil {
		t.Fatal(err)
	}
	if got := batch.Partitions[0]; got.Values[1000] != nil || got.Path != "gone=null" {
		t.Errorf("partition %v", got)
	}
}
