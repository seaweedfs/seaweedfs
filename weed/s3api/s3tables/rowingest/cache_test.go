package rowingest

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
)

// Two tables, and one table before and after a metadata change, reuse schema
// ID 0 and spec ID 0 with different column types and transforms. Alternating
// requests through one cache must give each its own validation and tuples.
func TestCacheKeepsTablesApart(t *testing.T) {
	schemaA := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "x", Type: iceberg.PrimitiveTypes.Int32, Required: true})
	schemaB := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "x", Type: iceberg.PrimitiveTypes.String, Required: true})
	tableA := Table{Incarnation: "a", Schema: schemaA,
		Spec: iceberg.NewPartitionSpecID(0, pf(1, 1000, "x_bucket", iceberg.BucketTransform{NumBuckets: 4}))}
	tableB := Table{Incarnation: "b", Schema: schemaB,
		Spec: iceberg.NewPartitionSpecID(0, pf(1, 1000, "x_trunc", iceberg.TruncateTransform{Width: 1}))}
	redefined := tableA
	redefined.MetadataSum, redefined.Schema, redefined.Spec = sha256.Sum256([]byte("redefined")), schemaB, tableB.Spec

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

		for _, table := range []Table{tableB, redefined} {
			b, err := cache.Decode(table, FormatJSON, []byte(`{"x":"hello"}`))
			if err != nil {
				t.Fatalf("%s/%x: %v", table.Incarnation, table.MetadataSum, err)
			}
			if want := (map[int]any{1000: "h"}); !reflect.DeepEqual(b.Partitions[0].Values, want) {
				t.Errorf("%s/%x tuple %v, want %v", table.Incarnation, table.MetadataSum, b.Partitions[0].Values, want)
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
	table := Table{Incarnation: "a", Schema: partitionSchema(), Spec: *iceberg.UnpartitionedSpec}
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
	table := Table{Incarnation: "a", Schema: schema, Spec: *iceberg.UnpartitionedSpec}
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

func TestCacheWriterSchemas(t *testing.T) {
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "x", Type: iceberg.PrimitiveTypes.Int64})
	tableA := Table{Incarnation: "a", Schema: schema, Spec: *iceberg.UnpartitionedSpec}
	tableB := tableA
	tableB.Incarnation = "b"
	byName := `{"type":"record","name":"Row","fields":[{"name":"x","type":"long"}]}`
	byID := `{"type":"record","name":"Row","fields":[{"name":"renamed","type":"long","field-id":1}]}`

	cache := NewCache(2)
	for i := 0; i < 3; i++ {
		for _, table := range []Table{tableA, tableB} {
			batch, err := cache.Decode(table, FormatAvro, writeOCF(t, byName, nil, map[string]any{"x": int64(i)}))
			if err != nil {
				t.Fatal(err)
			}
			batch.Release()
		}
	}
	if cache.writerSchemas.Len() != 2 {
		t.Fatalf("cached %d writer schemas, want one per table", cache.writerSchemas.Len())
	}
	batch, err := cache.Decode(tableA, FormatAvro, writeOCF(t, byID, nil, map[string]any{"renamed": int64(7)}))
	if err != nil {
		t.Fatal(err)
	}
	defer batch.Release()
	if got := fmt.Sprint(column(batch.Record, "x")); got != "[7]" {
		t.Errorf("x = %s", got)
	}
	if cache.writerSchemas.Len() != 2 {
		t.Errorf("cache holds %d writer schemas past its bound of 2", cache.writerSchemas.Len())
	}
	_, err = cache.Decode(tableA, FormatAvro, writeOCF(t, `{"type":"record","name":"Row","fields":[{"name":"y","type":"long"}]}`, nil, map[string]any{"y": int64(1)}))
	wantError(t, err, 0, "y", "not a column")
}

func TestCacheSkipsLargeEnumSchemas(t *testing.T) {
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "s", Type: iceberg.PrimitiveTypes.String})
	table := Table{Incarnation: "a", Schema: schema, Spec: *iceberg.UnpartitionedSpec}
	enumSchema := func(symbols int) string {
		names := make([]string, symbols)
		for i := range names {
			names[i] = fmt.Sprintf(`"S%07d"`, i)
		}
		return `{"type":"record","name":"Row","fields":[{"name":"s","type":{"type":"enum","name":"E","symbols":[` + strings.Join(names, ",") + `]}}]}`
	}
	cache := NewCache(DefaultCacheSize)
	for _, c := range []struct {
		symbols int
		cached  int
	}{{2000, 1}, {5000, 1}} {
		batch, err := cache.Decode(table, FormatAvro, cat(ocfHeader(enumSchema(c.symbols), "null"), ocfBlock(1, binary.AppendVarint(nil, 1))))
		if err != nil {
			t.Fatal(err)
		}
		if got := fmt.Sprint(column(batch.Record, "s")); got != `["S0000001"]` {
			t.Errorf("s = %s", got)
		}
		batch.Release()
		if cache.writerSchemas.Len() != c.cached {
			t.Errorf("%d symbols: %d writer schemas cached, want %d", c.symbols, cache.writerSchemas.Len(), c.cached)
		}
	}
}
