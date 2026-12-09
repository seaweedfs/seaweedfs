package rowingest

import (
	"reflect"
	"testing"

	"github.com/apache/iceberg-go"
)

// Two tables reuse schema ID 0 and spec ID 0 with different column types and
// transforms. Alternating requests through one cache must give each table
// its own validation and tuples.
func TestCacheKeepsTablesApart(t *testing.T) {
	schemaA := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "x", Type: iceberg.PrimitiveTypes.Int32, Required: true})
	schemaB := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "x", Type: iceberg.PrimitiveTypes.String, Required: true})
	tableA := Table{Tenant: "acct1", UUID: "uuid-a", Schema: schemaA,
		Spec: iceberg.NewPartitionSpecID(0, pf(1, 1000, "x_bucket", iceberg.BucketTransform{NumBuckets: 4}))}
	tableB := Table{Tenant: "acct1", UUID: "uuid-b", Schema: schemaB,
		Spec: iceberg.NewPartitionSpecID(0, pf(1, 1000, "x_trunc", iceberg.TruncateTransform{Width: 1}))}
	otherTenant := tableA
	otherTenant.Tenant, otherTenant.Schema, otherTenant.Spec = "acct2", schemaB, tableB.Spec

	cache := NewCache(DefaultCacheSize)
	bucket := func(n int32) any {
		return iceberg.BucketTransform{NumBuckets: 4}.Apply(iceberg.Optional[iceberg.Literal]{Val: iceberg.NewLiteral(n), Valid: true}).Val.Any()
	}
	for round := 0; round < 2; round++ {
		a, err := cache.Decode(tableA, FormatJSON, []byte(`{"x":"17"}`))
		if err != nil {
			t.Fatal(err)
		}
		if want := (map[int]any{1000: bucket(17)}); !reflect.DeepEqual(a.Partitions[0].Values, want) {
			t.Errorf("table A tuple %v, want %v", a.Partitions[0].Values, want)
		}
		a.Release()

		for _, table := range []Table{tableB, otherTenant} {
			b, err := cache.Decode(table, FormatJSON, []byte(`{"x":"hello"}`))
			if err != nil {
				t.Fatalf("%s/%s: %v", table.Tenant, table.UUID, err)
			}
			if want := (map[int]any{1000: "h"}); !reflect.DeepEqual(b.Partitions[0].Values, want) {
				t.Errorf("%s/%s tuple %v, want %v", table.Tenant, table.UUID, b.Partitions[0].Values, want)
			}
			b.Release()
		}

		_, err = cache.Decode(tableA, FormatJSON, []byte(`{"x":"hello"}`))
		wantError(t, err, 1, "x", "not an integer")
	}
	if cache.validators.Len() != 3 || cache.partitioners.Len() != 3 {
		t.Errorf("cached %d validators and %d partitioners, want 3 of each", cache.validators.Len(), cache.partitioners.Len())
	}
}

func TestCacheSizeNotPositive(t *testing.T) {
	table := Table{Tenant: "acct", UUID: "uuid", Schema: partitionSchema(), Spec: *iceberg.UnpartitionedSpec}
	for _, size := range []int{0, -1} {
		batch, err := NewCache(size).Decode(table, FormatJSON, []byte(`{"id":1}`))
		if err != nil {
			t.Fatalf("size %d: %v", size, err)
		}
		batch.Release()
	}
}

func TestCacheReusesEntries(t *testing.T) {
	schema := partitionSchema()
	table := Table{Tenant: "acct", UUID: "uuid", Schema: schema, Spec: *iceberg.UnpartitionedSpec}
	cache := NewCache(1)
	v1, _ := cache.Validator(table)
	v2, _ := cache.Validator(table)
	if v1 != v2 {
		t.Error("the same schema compiled twice")
	}
	evolved := table
	evolved.Schema = iceberg.NewSchema(1, schema.Fields()...)
	v3, _ := cache.Validator(evolved)
	if v3 == v1 || v3.Schema().ID != 1 {
		t.Error("a new schema ID reused the old validator")
	}
	if cache.validators.Len() != 1 {
		t.Errorf("cache holds %d validators past its bound of 1", cache.validators.Len())
	}
}
