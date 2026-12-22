package rowingest

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
)

// allTypesSchema holds every Iceberg v2 primitive and nested type.
func allTypesSchema() *iceberg.Schema {
	return iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "b", Type: iceberg.PrimitiveTypes.Bool},
		iceberg.NestedField{ID: 3, Name: "i", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 4, Name: "f", Type: iceberg.PrimitiveTypes.Float32},
		iceberg.NestedField{ID: 5, Name: "d", Type: iceberg.PrimitiveTypes.Float64},
		iceberg.NestedField{ID: 6, Name: "dec", Type: iceberg.MustDecimalTypeOf(9, 2)},
		iceberg.NestedField{ID: 7, Name: "dt", Type: iceberg.PrimitiveTypes.Date},
		iceberg.NestedField{ID: 8, Name: "t", Type: iceberg.PrimitiveTypes.Time},
		iceberg.NestedField{ID: 9, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp},
		iceberg.NestedField{ID: 10, Name: "tstz", Type: iceberg.PrimitiveTypes.TimestampTz},
		iceberg.NestedField{ID: 11, Name: "s", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 12, Name: "u", Type: iceberg.PrimitiveTypes.UUID},
		iceberg.NestedField{ID: 13, Name: "bin", Type: iceberg.PrimitiveTypes.Binary},
		iceberg.NestedField{ID: 14, Name: "fx", Type: iceberg.MustFixedTypeOf(4)},
		iceberg.NestedField{ID: 15, Name: "st", Type: &iceberg.StructType{FieldList: []iceberg.NestedField{
			{ID: 16, Name: "a", Type: iceberg.PrimitiveTypes.Int32, Required: true},
			{ID: 17, Name: "b", Type: iceberg.PrimitiveTypes.String},
		}}},
		iceberg.NestedField{ID: 18, Name: "l", Type: &iceberg.ListType{ElementID: 19, Element: iceberg.PrimitiveTypes.Int64, ElementRequired: true}},
		iceberg.NestedField{ID: 20, Name: "m", Type: &iceberg.MapType{KeyID: 21, KeyType: iceberg.PrimitiveTypes.String, ValueID: 22, ValueType: iceberg.PrimitiveTypes.Float64}},
	)
}

func mustValidator(t *testing.T, schema *iceberg.Schema) *Validator {
	t.Helper()
	v, err := NewValidator(schema)
	if err != nil {
		t.Fatalf("NewValidator: %v", err)
	}
	return v
}

func mustDecode(t *testing.T, v *Validator, format Format, payload []byte) *Batch {
	t.Helper()
	batch, err := v.Decode(format, payload)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	t.Cleanup(batch.Release)
	return batch
}

// wantError checks a rejection's row, path and reason.
func wantError(t *testing.T, err error, row int, path, reason string) {
	t.Helper()
	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("got %v, want an *Error", err)
	}
	if e.Row != row || e.Path != path || !strings.Contains(e.Reason, reason) {
		t.Fatalf("got row %d path %q reason %q, want row %d path %q reason containing %q", e.Row, e.Path, e.Reason, row, path, reason)
	}
}

// recordJSON renders a batch as JSON for comparisons.
func recordJSON(t *testing.T, rec arrow.RecordBatch) string {
	t.Helper()
	var buf bytes.Buffer
	for i := 0; i < int(rec.NumRows()); i++ {
		row := rec.NewSlice(int64(i), int64(i+1))
		b, err := row.MarshalJSON()
		row.Release()
		if err != nil {
			t.Fatal(err)
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}
	return buf.String()
}

// writeParquet checks the worker can write a batch as it is.
func writeParquet(t *testing.T, rec arrow.RecordBatch) {
	t.Helper()
	var buf bytes.Buffer
	w, err := pqarrow.NewFileWriter(rec.Schema(), &buf, nil, pqarrow.DefaultWriterProps())
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write(rec); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

func column(rec arrow.RecordBatch, name string) arrow.Array {
	return rec.Column(rec.Schema().FieldIndices(name)[0])
}
