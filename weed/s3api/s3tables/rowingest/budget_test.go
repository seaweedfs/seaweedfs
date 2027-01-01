package rowingest

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go"
)

func recordBytes(rec arrow.RecordBatch) int64 {
	var n int64
	var walk func(d arrow.ArrayData)
	walk = func(d arrow.ArrayData) {
		for _, b := range d.Buffers() {
			if b != nil {
				n += int64(b.Len())
			}
		}
		for _, c := range d.Children() {
			walk(c)
		}
	}
	for _, col := range rec.Columns() {
		walk(col.Data())
	}
	return n
}

func withOutputBudget(t *testing.T, n int64) {
	saved := maxOutputBytes
	maxOutputBytes = n
	t.Cleanup(func() { maxOutputBytes = saved })
}

func wideSchema() *iceberg.Schema {
	return iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 2, Name: "blob", Type: iceberg.MustFixedTypeOf(4096)},
		iceberg.NestedField{ID: 3, Name: "l", Type: &iceberg.ListType{ElementID: 4, Element: iceberg.MustFixedTypeOf(4096)}},
	)
}

// A fixed[4096] column the rows leave out still takes 4 KiB a row in Arrow,
// within 1% of the slot sizes the budget charges (validity bitmaps and
// buffer padding make up the rest).
func TestOmittedSlotsTakeSpace(t *testing.T) {
	v := mustValidator(t, wideSchema())
	const rows = 10_000
	payload := bytes.Repeat([]byte("{\"id\":1}\n"), rows)
	batch := mustDecode(t, v, FormatJSON, payload)
	got := recordBytes(batch.Record)
	if got < rows*4096 || got > rows*v.root.slot*101/100 {
		t.Fatalf("%d rows of %d payload bytes hold %d bytes, charged %d", rows, len(payload), got, rows*v.root.slot)
	}
	t.Logf("%d payload bytes decode to %d bytes", len(payload), got)
}

func TestOutputBudget(t *testing.T) {
	v := mustValidator(t, wideSchema())
	perRow := v.root.slot // 4 + 4096 + 4
	_, err := v.Decode(FormatJSON, bytes.Repeat([]byte("{\"id\":1}\n"), MaxRows))
	wantError(t, err, int(MaxOutputBytes/perRow)+1, "", "decoded rows exceed 536870912 bytes")

	withOutputBudget(t, 1<<20)
	nulls := `{"l":[` + strings.TrimSuffix(strings.Repeat("null,", 300), ",") + `]}`
	_, err = v.Decode(FormatJSON, []byte(nulls))
	wantError(t, err, 1, "l", "decoded rows exceed 1048576 bytes")
	mustDecode(t, v, FormatJSON, []byte(`{"l":[null,null]}`))
}

func TestOutputBudgetCountsDefaults(t *testing.T) {
	withOutputBudget(t, 1<<20)
	var schema iceberg.Schema
	if err := json.Unmarshal([]byte(`{"type":"struct","schema-id":0,"fields":[
		{"id":1,"name":"id","required":false,"type":"int"},
		{"id":2,"name":"s","required":false,"type":"string","write-default":"`+strings.Repeat("x", 1024)+`"}]}`), &schema); err != nil {
		t.Fatal(err)
	}
	v := mustValidator(t, &schema)
	mustDecode(t, v, FormatJSON, bytes.Repeat([]byte("{\"id\":1}\n"), 500))
	_, err := v.Decode(FormatJSON, bytes.Repeat([]byte("{\"id\":1}\n"), 2000))
	wantError(t, err, 1017, "s", "decoded rows exceed 1048576 bytes")
}

func TestAvroOutputBudget(t *testing.T) {
	v := mustValidator(t, wideSchema())
	idOnly := `{"type":"record","name":"Row","fields":[{"name":"id","type":"int"}]}`
	_, err := v.Decode(FormatAvro, cat(ocfHeader(idOnly, "null"), ocfBlock(MaxRows, bytes.Repeat([]byte{2}, MaxRows))))
	wantError(t, err, int(MaxOutputBytes/v.root.slot)+1, "", "decoded rows exceed 536870912 bytes")

	withOutputBudget(t, 1<<20)
	nullItems := `{"type":"record","name":"Row","fields":[{"name":"l","type":{"type":"array","items":["null",{"type":"fixed","name":"F","size":4096}]}}]}`
	list := func(n int) []byte {
		return cat(binary.AppendVarint(nil, int64(n)), make([]byte, n), []byte{0})
	}
	mustDecode(t, v, FormatAvro, cat(ocfHeader(nullItems, "null"), ocfBlock(1, list(2))))
	_, err = v.Decode(FormatAvro, cat(ocfHeader(nullItems, "null"), ocfBlock(1, list(300))))
	wantError(t, err, 1, "l", "decoded rows exceed 1048576 bytes")
}

func TestOutputBudgetDoesNotWrap(t *testing.T) {
	out := &output{bytes: 1}
	wantError(t, out.charge(math.MaxInt64, 1, "c"), 1, "c", "decoded rows exceed")
	if out.bytes != 1 {
		t.Fatalf("a refused charge left the budget at %d", out.bytes)
	}
}
