package topictable

import (
	"bytes"
	"context"
	"math"
	"math/big"
	"strconv"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"google.golang.org/protobuf/proto"
)

func readBack(t *testing.T, data []byte) arrow.Table {
	t.Helper()
	reader, err := file.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	fileReader, err := pqarrow.NewFileReader(reader, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := fileReader.ReadTable(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tbl.Release)
	return tbl
}

func column(t *testing.T, tbl arrow.Table, name string) arrow.Array {
	t.Helper()
	indices := tbl.Schema().FieldIndices(name)
	if len(indices) != 1 {
		t.Fatalf("no column %s in %s", name, tbl.Schema())
	}
	return tbl.Column(indices[0]).Data().Chunk(0)
}

func recordEntry(t *testing.T, offset, tsNs int64, key string, fields map[string]*schema_pb.Value) *filer_pb.LogEntry {
	t.Helper()
	data, err := proto.Marshal(&schema_pb.RecordValue{Fields: fields})
	if err != nil {
		t.Fatal(err)
	}
	return &filer_pb.LogEntry{Offset: offset, TsNs: tsNs, Key: []byte(key), Data: data}
}

func TestRowsOfASchematizedTopic(t *testing.T) {
	address := &schema_pb.RecordType{Fields: []*schema_pb.Field{scalarField("city", schema_pb.ScalarType_STRING, true)}}
	recordType := &schema_pb.RecordType{Fields: []*schema_pb.Field{
		scalarField("id", schema_pb.ScalarType_INT32, true),
		scalarField("name", schema_pb.ScalarType_STRING, false),
		scalarField("at", schema_pb.ScalarType_TIMESTAMP, false),
		scalarField("price", schema_pb.ScalarType_DECIMAL, false),
		{Name: "address", Type: &schema_pb.Type{Kind: &schema_pb.Type_RecordType{RecordType: address}}},
		{Name: "tags", Type: &schema_pb.Type{Kind: &schema_pb.Type_ScalarType{ScalarType: schema_pb.ScalarType_STRING}}, IsRepeated: true},
	}}
	schema := mustSchema(t, recordType)
	rows, err := NewRows(schema, false)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Release()

	ts := time.Date(2026, 12, 1, 10, 0, 0, 123456789, time.UTC).UnixNano()
	err = rows.Append("v2026-12-01-10-00-00/0000-4096", recordEntry(t, 7, ts, "k1", map[string]*schema_pb.Value{
		"id":      {Kind: &schema_pb.Value_Int32Value{Int32Value: 42}},
		"name":    {Kind: &schema_pb.Value_StringValue{StringValue: "alice"}},
		"at":      {Kind: &schema_pb.Value_TimestampValue{TimestampValue: &schema_pb.TimestampValue{TimestampMicros: 1_000_000, IsUtc: true}}},
		"price":   {Kind: &schema_pb.Value_DecimalValue{DecimalValue: &schema_pb.DecimalValue{Value: big.NewInt(1234).Bytes(), Precision: 10, Scale: 2}}},
		"address": {Kind: &schema_pb.Value_RecordValue{RecordValue: &schema_pb.RecordValue{Fields: map[string]*schema_pb.Value{"city": {Kind: &schema_pb.Value_StringValue{StringValue: "Oslo"}}}}}},
		"tags":    {Kind: &schema_pb.Value_ListValue{ListValue: &schema_pb.ListValue{Values: []*schema_pb.Value{{Kind: &schema_pb.Value_StringValue{StringValue: "a"}}, {Kind: &schema_pb.Value_StringValue{StringValue: "b"}}}}}},
	}))
	if err != nil {
		t.Fatal(err)
	}
	// optional fields left out are nulls
	if err = rows.Append("v2026-12-01-10-00-00/0000-4096", recordEntry(t, 8, ts+1, "", map[string]*schema_pb.Value{
		"id": {Kind: &schema_pb.Value_Int32Value{Int32Value: 43}},
	})); err != nil {
		t.Fatal(err)
	}
	// a message missing a required field keeps its row, the field null
	if err = rows.Append("v2026-12-01-10-00-00/0000-4096", recordEntry(t, 9, ts, "", map[string]*schema_pb.Value{"name": {Kind: &schema_pb.Value_StringValue{StringValue: "x"}}})); err != nil {
		t.Fatal(err)
	}
	if rows.Len() != 3 {
		t.Fatalf("held %d rows, want 3", rows.Len())
	}

	data, err := rows.WriteParquet()
	if err != nil {
		t.Fatal(err)
	}
	if rows.Len() != 0 {
		t.Fatalf("rows held after writing: %d", rows.Len())
	}
	tbl := readBack(t, data)
	if tbl.NumRows() != 3 {
		t.Fatalf("file holds %d rows", tbl.NumRows())
	}
	for _, f := range schema.Fields() {
		indices := tbl.Schema().FieldIndices(f.Name)
		if len(indices) != 1 {
			t.Fatalf("file has no column %s", f.Name)
		}
		got, ok := tbl.Schema().Field(indices[0]).Metadata.GetValue("PARQUET:field_id")
		if !ok || got != strconv.Itoa(f.ID) {
			t.Fatalf("column %s field id %q, want %d", f.Name, got, f.ID)
		}
	}
	if got := column(t, tbl, PartitionColumn).(*array.String).Value(0); got != "v2026-12-01-10-00-00/0000-4096" {
		t.Fatalf("_partition %q", got)
	}
	offsets := column(t, tbl, OffsetColumn).(*array.Int64)
	if offsets.Value(0) != 7 || offsets.Value(1) != 8 {
		t.Fatalf("_offset %v", offsets)
	}
	if got := column(t, tbl, TsNsColumn).(*array.Int64).Value(0); got != ts {
		t.Fatalf("_ts_ns %d", got)
	}
	tsCol := column(t, tbl, TsColumn).(*array.Timestamp)
	if tsCol.Value(0) != arrow.Timestamp(ts/1000) || tsCol.DataType().(*arrow.TimestampType).TimeZone != "UTC" {
		t.Fatalf("_ts %v %s", tsCol.Value(0), tsCol.DataType())
	}
	keys := column(t, tbl, KeyColumn).(*array.Binary)
	if string(keys.Value(0)) != "k1" || !keys.IsNull(1) {
		t.Fatalf("_key %v", keys)
	}
	if ids := column(t, tbl, "id").(*array.Int32); ids.Value(1) != 43 || !ids.IsNull(2) {
		t.Fatalf("id %v, want 43 and a null where the message had none", ids)
	}
	names := column(t, tbl, "name").(*array.String)
	if names.Value(0) != "alice" || !names.IsNull(1) {
		t.Fatalf("name %v", names)
	}
	price := column(t, tbl, "price").(*array.Decimal128)
	if got := price.Value(0).BigInt(); got.Cmp(new(big.Int).Mul(big.NewInt(1234), new(big.Int).Exp(big.NewInt(10), big.NewInt(DecimalScale-2), nil))) != 0 {
		t.Fatalf("price %v, want 12.34 at scale %d", got, DecimalScale)
	}
	city := column(t, tbl, "address").(*array.Struct).Field(0).(*array.String)
	if city.Value(0) != "Oslo" {
		t.Fatalf("address.city %q", city.Value(0))
	}
	tags := column(t, tbl, "tags").(*array.List)
	start, end := tags.ValueOffsets(0)
	if end-start != 2 || !tags.IsNull(1) {
		t.Fatalf("tags %v", tags)
	}
}

func TestRowsOfASchemalessTopic(t *testing.T) {
	rows, err := NewRows(mustSchema(t, nil), true)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Release()
	raw := []byte("not a record \x00\x01")
	if err := rows.Append("v2026-12-01-10-00-00/0000-4096", &filer_pb.LogEntry{Offset: 3, TsNs: 1, Key: []byte("k"), Data: raw}); err != nil {
		t.Fatal(err)
	}
	data, err := rows.WriteParquet()
	if err != nil {
		t.Fatal(err)
	}
	tbl := readBack(t, data)
	if got := column(t, tbl, ValueColumn).(*array.Binary).Value(0); !bytes.Equal(got, raw) {
		t.Fatalf("_value %q, want the message as published", got)
	}
}

// A schematized topic's message its record type cannot hold keeps its row,
// with null record columns and its bytes in _value; a decoded one leaves
// _value null.
func TestRowsKeepAMessageTheRecordTypeCannotHold(t *testing.T) {
	recordType := &schema_pb.RecordType{Fields: []*schema_pb.Field{
		scalarField("id", schema_pb.ScalarType_INT32, true),
		scalarField("name", schema_pb.ScalarType_STRING, false),
	}}
	rows, err := NewRows(mustSchema(t, recordType), false)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Release()
	foreign, _ := proto.Marshal(&schema_pb.RecordValue{Fields: map[string]*schema_pb.Value{"other": {Kind: &schema_pb.Value_Int32Value{Int32Value: 1}}}})
	mistyped, _ := proto.Marshal(&schema_pb.RecordValue{Fields: map[string]*schema_pb.Value{"id": {Kind: &schema_pb.Value_StringValue{StringValue: "seven"}}}})
	unknown := []byte{0x58, 0x01} // field 11, a varint a RecordValue does not have
	cases := []struct {
		entry *filer_pb.LogEntry
		raw   bool
	}{
		{recordEntry(t, 0, 1, "k", map[string]*schema_pb.Value{"id": {Kind: &schema_pb.Value_Int32Value{Int32Value: 7}}}), false},
		{&filer_pb.LogEntry{Offset: 1, TsNs: 1, Key: []byte("tombstone")}, true},
		{&filer_pb.LogEntry{Offset: 2, TsNs: 1, Key: []byte("k"), Data: []byte(`{"id": 7}`)}, true},
		{&filer_pb.LogEntry{Offset: 3, TsNs: 1, Key: []byte("k"), Data: foreign}, true},
		{&filer_pb.LogEntry{Offset: 4, TsNs: 1, Key: []byte("k"), Data: mistyped}, true},
		{&filer_pb.LogEntry{Offset: 5, TsNs: 1, Key: []byte("k"), Data: unknown}, true},
	}
	for _, c := range cases {
		if err := rows.Append("p", c.entry); err != nil {
			t.Fatalf("offset %d: %v", c.entry.Offset, err)
		}
	}
	data, err := rows.WriteParquet()
	if err != nil {
		t.Fatal(err)
	}
	tbl := readBack(t, data)
	values, ids := column(t, tbl, ValueColumn).(*array.Binary), column(t, tbl, "id").(*array.Int32)
	for i, c := range cases {
		switch {
		case !c.raw && (!values.IsNull(i) || ids.Value(i) != 7):
			t.Errorf("offset %d decoded: _value null=%v id %v", c.entry.Offset, values.IsNull(i), ids.Value(i))
		case c.raw && (values.IsNull(i) || !bytes.Equal(values.Value(i), c.entry.Data) || !ids.IsNull(i)):
			t.Errorf("offset %d kept raw: _value %q null=%v, id null=%v", c.entry.Offset, values.Value(i), values.IsNull(i), ids.IsNull(i))
		}
	}
}

func TestRowsOfARecordReadBackFromCompactedParquet(t *testing.T) {
	schema := mustSchema(t, &schema_pb.RecordType{Fields: []*schema_pb.Field{scalarField("id", schema_pb.ScalarType_INT32, false)}})
	rows, err := NewRows(schema, false)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Release()
	if err := rows.Append("p", recordEntry(t, 3, 1000, "k", map[string]*schema_pb.Value{
		"id":      {Kind: &schema_pb.Value_Int32Value{Int32Value: 5}},
		"_ts_ns":  {Kind: &schema_pb.Value_Int64Value{Int64Value: 1000}},
		"_key":    {Kind: &schema_pb.Value_BytesValue{BytesValue: []byte("k")}},
		"_offset": {Kind: &schema_pb.Value_Int64Value{Int64Value: 3}},
	})); err != nil {
		t.Fatal(err)
	}
	data, err := rows.WriteParquet()
	if err != nil {
		t.Fatal(err)
	}
	tbl := readBack(t, data)
	if id := column(t, tbl, "id").(*array.Int32); id.IsNull(0) || id.Value(0) != 5 {
		t.Fatalf("id %v, want 5", id)
	}
	if !column(t, tbl, ValueColumn).IsNull(0) {
		t.Fatal("a decoded record kept its raw bytes in _value")
	}
}

func TestRowsKeepADecimalPastTheColumnsPrecisionRaw(t *testing.T) {
	rows, err := NewRows(mustSchema(t, &schema_pb.RecordType{Fields: []*schema_pb.Field{scalarField("d", schema_pb.ScalarType_DECIMAL, false)}}), false)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Release()
	// at the column's scale 18, 10^20-1 fills all 38 digits, and 10^20 fits 128 bits but not decimal(38,18)
	limit := new(big.Int).Exp(big.NewInt(10), big.NewInt(DecimalPrecision-DecimalScale), nil)
	for i, v := range []*big.Int{new(big.Int).Sub(limit, big.NewInt(1)), limit} {
		if err := rows.Append("p", recordEntry(t, int64(i), 1, "k", map[string]*schema_pb.Value{
			"d": {Kind: &schema_pb.Value_DecimalValue{DecimalValue: &schema_pb.DecimalValue{Value: v.Bytes(), Scale: 0}}},
		})); err != nil {
			t.Fatal(err)
		}
	}
	data, err := rows.WriteParquet()
	if err != nil {
		t.Fatal(err)
	}
	tbl := readBack(t, data)
	d, values := column(t, tbl, "d"), column(t, tbl, ValueColumn)
	if d.IsNull(0) || !values.IsNull(0) {
		t.Fatalf("38 digits: d null=%v _value null=%v, want decoded", d.IsNull(0), values.IsNull(0))
	}
	if !d.IsNull(1) || values.IsNull(1) {
		t.Fatalf("39 digits: d null=%v _value null=%v, want raw", d.IsNull(1), values.IsNull(1))
	}
}

// A publisher sets a decimal's scale, precision and length, so one message
// must not size the work of rescaling it: out of range, it goes to _value.
func TestRowsBoundAPublishersDecimal(t *testing.T) {
	recordType := &schema_pb.RecordType{Fields: []*schema_pb.Field{scalarField("price", schema_pb.ScalarType_DECIMAL, false)}}
	rows, err := NewRows(mustSchema(t, recordType), false)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Release()
	price := func(d *schema_pb.DecimalValue) map[string]*schema_pb.Value {
		return map[string]*schema_pb.Value{"price": {Kind: &schema_pb.Value_DecimalValue{DecimalValue: d}}}
	}
	cases := []*filer_pb.LogEntry{
		recordEntry(t, 0, 1, "k", price(&schema_pb.DecimalValue{Value: big.NewInt(1234).Bytes(), Precision: 10, Scale: 2})),
		recordEntry(t, 1, 1, "k", price(&schema_pb.DecimalValue{Value: []byte{1}, Scale: math.MaxInt32})),
		recordEntry(t, 2, 1, "k", price(&schema_pb.DecimalValue{Value: []byte{1}, Scale: -math.MaxInt32})),
		recordEntry(t, 3, 1, "k", price(&schema_pb.DecimalValue{Value: []byte{1}, Precision: math.MaxInt32})),
		recordEntry(t, 4, 1, "k", price(&schema_pb.DecimalValue{Value: bytes.Repeat([]byte{0xff}, 1<<20), Scale: 2})),
	}
	start := time.Now()
	for _, entry := range cases {
		if err := rows.Append("p", entry); err != nil {
			t.Fatalf("offset %d: %v", entry.Offset, err)
		}
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("appending took %s", elapsed)
	}
	data, err := rows.WriteParquet()
	if err != nil {
		t.Fatal(err)
	}
	tbl := readBack(t, data)
	values, prices := column(t, tbl, ValueColumn).(*array.Binary), column(t, tbl, "price").(*array.Decimal128)
	if !values.IsNull(0) || prices.IsNull(0) {
		t.Fatalf("an in-range decimal: _value null=%v price null=%v", values.IsNull(0), prices.IsNull(0))
	}
	for i := 1; i < len(cases); i++ {
		if values.IsNull(i) || !bytes.Equal(values.Value(i), cases[i].Data) || !prices.IsNull(i) {
			t.Errorf("offset %d: _value null=%v price null=%v, want the message in _value", i, values.IsNull(i), prices.IsNull(i))
		}
	}
}
