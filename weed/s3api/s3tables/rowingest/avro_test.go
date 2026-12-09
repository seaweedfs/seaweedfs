package rowingest

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/twmb/avro"
	"github.com/twmb/avro/ocf"
)

// writeOCF writes rows with an independent Avro library, its header carrying
// schema exactly as written.
func writeOCF(t *testing.T, schema string, codec ocf.Codec, rows ...any) []byte {
	t.Helper()
	s, err := avro.Parse(schema)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	opts := []ocf.WriterOpt{ocf.WithSchema(schema)}
	if codec != nil {
		opts = append(opts, ocf.WithCodec(codec))
	}
	w, err := ocf.NewWriter(&buf, s, opts...)
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		if err := w.Encode(row); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

var testSync = [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}

// ocfHeader and ocfBlock build container files by hand, for the malformed
// ones a library will not write.
func ocfHeader(schema, codec string) []byte {
	b := append([]byte(nil), avroMagic...)
	b = binary.AppendVarint(b, 2)
	for _, kv := range [][2]string{{"avro.schema", schema}, {"avro.codec", codec}} {
		b = avroBytes(b, []byte(kv[0]))
		b = avroBytes(b, []byte(kv[1]))
	}
	b = binary.AppendVarint(b, 0)
	return append(b, testSync[:]...)
}

func ocfBlock(count int64, data []byte) []byte {
	b := binary.AppendVarint(nil, count)
	b = avroBytes(b, data)
	return append(b, testSync[:]...)
}

func cat(parts ...[]byte) []byte { return bytes.Join(parts, nil) }

func avroBytes(b, v []byte) []byte {
	return append(binary.AppendVarint(b, int64(len(v))), v...)
}

const allTypesAvroSchema = `{"type":"record","name":"Row","namespace":"t","fields":[
	{"name":"id","type":"long"},
	{"name":"b","type":["null","boolean"]},
	{"name":"i","type":["null","int"]},
	{"name":"f","type":["null","float"]},
	{"name":"d","type":["null","double"]},
	{"name":"dec","type":["null",{"type":"fixed","name":"Dec","size":4,"logicalType":"decimal","precision":9,"scale":2}]},
	{"name":"dt","type":["null",{"type":"int","logicalType":"date"}]},
	{"name":"t","type":["null",{"type":"int","logicalType":"time-millis"}]},
	{"name":"ts","type":["null",{"type":"long","logicalType":"local-timestamp-micros"}]},
	{"name":"tstz","type":["null",{"type":"long","logicalType":"timestamp-micros"}]},
	{"name":"s","type":["null","string"]},
	{"name":"u","type":["null",{"type":"string","logicalType":"uuid"}]},
	{"name":"bin","type":["null","bytes"]},
	{"name":"fx","type":["null",{"type":"fixed","name":"Fx","size":4}]},
	{"name":"st","type":["null",{"type":"record","name":"St","fields":[{"name":"a","type":"int"},{"name":"b","type":["null","string"]}]}]},
	{"name":"l","type":["null",{"type":"array","items":"long"}]},
	{"name":"m","type":["null",{"type":"map","values":["null","double"]}]}
]}`

func allTypesAvroRows() []any {
	nulls := map[string]any{"id": int64(2)}
	for _, name := range []string{"b", "i", "f", "d", "dec", "dt", "t", "ts", "tstz", "s", "u", "bin", "fx", "st", "l", "m"} {
		nulls[name] = nil
	}
	return []any{map[string]any{
		"id": int64(1), "b": true, "i": int32(-7), "f": float32(1.5), "d": math.NaN(),
		"dec": []byte{0, 0, 0x05, 0x8c}, "dt": int32(20468), "t": int32(49530123),
		"ts": int64(1768484730000000), "tstz": int64(1768484730000001), "s": "café",
		"u": "123E4567-e89b-12d3-a456-426614174000", "bin": []byte{0xde, 0xad, 0xbe, 0xef},
		"fx": []byte{0, 1, 2, 3}, "st": map[string]any{"a": int32(5), "b": nil},
		"l": []any{int64(1), int64(2), int64(3)}, "m": map[string]any{"x": 1.25},
	}, nulls, map[string]any{"id": int64(3), "b": nil, "i": nil, "f": nil, "d": nil, "dec": nil, "dt": nil, "t": nil, "ts": nil,
		"tstz": nil, "s": nil, "u": nil, "bin": nil, "fx": nil, "st": nil, "l": []any{}, "m": map[string]any{"y": nil}}}
}

func TestAvroJSONEquivalence(t *testing.T) {
	v := mustValidator(t, allTypesSchema())
	row1 := strings.Replace(allTypesRow, `"m":{"x":1.25,"y":null}`, `"m":{"x":1.25}`, 1)
	fromJSON := mustDecode(t, v, FormatJSON, []byte(row1+"\n"+`{"id":2}`+"\n"+`{"id":3,"l":[],"m":{"y":null}}`+"\n"))
	for _, codec := range []ocf.Codec{nil, ocf.DeflateCodec(6)} {
		payload := writeOCF(t, allTypesAvroSchema, codec, allTypesAvroRows()...)
		fromAvro := mustDecode(t, v, FormatAvro, payload)
		if fromAvro.Rows != 3 || fromAvro.Bytes != int64(len(payload)) {
			t.Fatalf("rows %d bytes %d", fromAvro.Rows, fromAvro.Bytes)
		}
		if got, want := recordJSON(t, fromAvro.Record), recordJSON(t, fromJSON.Record); got != want {
			t.Errorf("Avro rows\n%s\ndiffer from JSON rows\n%s", got, want)
		}
		writeParquet(t, fromAvro.Record)
	}
}

func renamedSchema() *iceberg.Schema {
	return iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "new_name", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 3, Name: "has-dash", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 4, Name: "st", Type: &iceberg.StructType{FieldList: []iceberg.NestedField{
			{ID: 5, Name: "inner_new", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		}}},
		iceberg.NestedField{ID: 6, Name: "id_shadow", Type: iceberg.PrimitiveTypes.Int64},
	)
}

func TestAvroFieldResolution(t *testing.T) {
	v := mustValidator(t, renamedSchema())
	schema := `{"type":"record","name":"Row","fields":[
		{"name":"key","type":"long","field-id":1},
		{"name":"old_name","type":"string","field-id":2},
		{"name":"has_dash","type":"int","iceberg-field-name":"has-dash"},
		{"name":"st","type":{"type":"record","name":"St","fields":[{"name":"inner_old","type":"int","field-id":5}]}},
		{"name":"id","type":"long","field-id":6}
	]}`
	batch := mustDecode(t, v, FormatAvro, writeOCF(t, schema, nil,
		map[string]any{"key": int64(10), "old_name": "renamed", "has_dash": int32(3), "st": map[string]any{"inner_old": int32(4)}, "id": int64(99)}))
	got := recordJSON(t, batch.Record)
	if want := `{"has-dash":3,"id":10,"id_shadow":99,"new_name":"renamed","st":{"inner_new":4}}`; !strings.Contains(got, want) {
		t.Errorf("got %s want %s", got, want)
	}

	fromJSON := mustDecode(t, v, FormatJSON, []byte(`{"id":10,"new_name":"renamed","has-dash":3,"st":{"inner_new":4},"id_shadow":99}`))
	if recordJSON(t, fromJSON.Record) != got {
		t.Errorf("JSON by current names differs: %s", recordJSON(t, fromJSON.Record))
	}
}

func TestAvroOmissionVersusNull(t *testing.T) {
	v := mustValidator(t, defaultsSchema(t))
	omitting := `{"type":"record","name":"Row","fields":[{"name":"id","type":"long"}]}`
	batch := mustDecode(t, v, FormatAvro, writeOCF(t, omitting, nil, map[string]any{"id": int64(1)}))
	if got := recordJSON(t, batch.Record); !strings.Contains(got, `"optDef":"dflt"`) || !strings.Contains(got, `"reqDef":7`) || !strings.Contains(got, `"opt":null`) {
		t.Errorf("omitted fields: %s", got)
	}

	nulling := `{"type":"record","name":"Row","fields":[{"name":"id","type":"long"},{"name":"optDef","type":["null","string"],"default":null},{"name":"reqDef","type":["int","null"],"default":5}]}`
	batch = mustDecode(t, v, FormatAvro, writeOCF(t, nulling, nil, map[string]any{"id": int64(1), "optDef": nil, "reqDef": int32(9)}))
	if got := recordJSON(t, batch.Record); !strings.Contains(got, `"optDef":null`) || !strings.Contains(got, `"reqDef":9`) {
		t.Errorf("explicit values: %s", got)
	}
	_, err := v.Decode(FormatAvro, writeOCF(t, nulling, nil,
		map[string]any{"id": int64(1), "optDef": nil, "reqDef": int32(9)},
		map[string]any{"id": int64(2), "optDef": nil, "reqDef": nil}))
	wantError(t, err, 2, "reqDef", "null for a required field")

	_, err = v.Decode(FormatAvro, writeOCF(t, `{"type":"record","name":"Row","fields":[{"name":"opt","type":"string"}]}`, nil, map[string]any{"opt": "x"}))
	wantError(t, err, 0, "id", "required field is missing from the writer schema")
}

func TestAvroSchemaRejects(t *testing.T) {
	v := mustValidator(t, allTypesSchema())
	cases := []struct {
		name, fields, path, reason string
	}{
		{"unmapped field", `{"name":"zzz","type":"int"}`, "zzz", "not a column"},
		{"field-id not here", `{"name":"x","type":"int","field-id":16}`, "x", "field-id 16 is not a field here"},
		{"two fields one column", `{"name":"s","type":"string"},{"name":"x","type":"string","field-id":11}`, "s", "more than one writer field"},
		{"case mismatch", `{"name":"S","type":"string"}`, "S", "not a column"},
		{"three-way union", `{"name":"s","type":["null","string","int"]}`, "s", "union must be"},
		{"union without null", `{"name":"s","type":["string","bytes"]}`, "s", "union must be"},
		{"single branch union", `{"name":"s","type":["string"]}`, "s", "union must be"},
		{"object null branch", `{"name":"s","type":["string",{"type":"null"}]}`, "s", "string \"null\""},
		{"int for float", `{"name":"f","type":"int"}`, "f", "does not fit float"},
		{"long for int", `{"name":"i","type":"long"}`, "i", "does not fit int"},
		{"plain int for date", `{"name":"dt","type":"int"}`, "dt", "does not fit date"},
		{"date on long", `{"name":"dt","type":{"type":"long","logicalType":"date"}}`, "dt", "does not fit date"},
		{"misspelled logical type", `{"name":"tstz","type":{"type":"long","logicalType":"timestamp-milis"}}`, "tstz", "does not fit"},
		{"logical type on long column", `{"name":"l","type":{"type":"array","items":{"type":"long","logicalType":"timestamp-micros"}}}`, "l.element", "does not fit long"},
		{"instant for timestamp", `{"name":"ts","type":{"type":"long","logicalType":"timestamp-micros"}}`, "ts", "instant timestamp"},
		{"local for timestamptz", `{"name":"tstz","type":{"type":"long","logicalType":"local-timestamp-micros"}}`, "tstz", "local timestamp"},
		{"adjust-to-utc false for timestamptz", `{"name":"tstz","type":{"type":"long","logicalType":"timestamp-micros","adjust-to-utc":false}}`, "tstz", "local timestamp"},
		{"nanos for micros", `{"name":"ts","type":{"type":"long","logicalType":"local-timestamp-nanos"}}`, "ts", "nanoseconds"},
		{"duration", `{"name":"bin","type":{"type":"fixed","name":"D","size":12,"logicalType":"duration"}}`, "bin", "does not fit binary"},
		{"decimal scale too large", `{"name":"dec","type":{"type":"bytes","logicalType":"decimal","precision":9,"scale":3}}`, "dec", "without loss"},
		{"decimal integer digits", `{"name":"dec","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}}`, "dec", "without loss"},
		{"enum for int", `{"name":"i","type":{"type":"enum","name":"E","symbols":["A"]}}`, "i", "does not fit int"},
		{"fixed size", `{"name":"fx","type":{"type":"fixed","name":"F5","size":5}}`, "fx", "does not fit fixed[4]"},
		{"map for list", `{"name":"l","type":{"type":"map","values":"long"}}`, "l", "does not fit list"},
		{"variant record", `{"name":"st","type":{"type":"record","name":"V","logicalType":"variant","fields":[]}}`, "st", "logical type"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			schema := `{"type":"record","name":"Row","fields":[{"name":"id","type":"long"},` + c.fields + `]}`
			_, err := v.Decode(FormatAvro, cat(ocfHeader(schema, "null"), ocfBlock(1, []byte{2, 0})))
			wantError(t, err, 0, c.path, c.reason)
		})
	}
}

func TestAvroAcceptedPromotions(t *testing.T) {
	v := mustValidator(t, allTypesSchema())
	schema := `{"type":"record","name":"Row","fields":[
		{"name":"id","type":"int"},
		{"name":"d","type":"float"},
		{"name":"s","type":{"type":"enum","name":"E","symbols":["A","B"],"logicalType":"ignored"}},
		{"name":"dec","type":{"type":"bytes","logicalType":"decimal","precision":3,"scale":1}},
		{"name":"t","type":{"type":"long","logicalType":"time-micros"}},
		{"name":"ts","type":{"type":"long","logicalType":"timestamp-millis","adjust-to-utc":false}},
		{"name":"tstz","type":{"type":"long","logicalType":"timestamp-millis"}},
		{"name":"u","type":{"type":"fixed","name":"U","size":16,"logicalType":"uuid"}}
	]}`
	u := []byte{0x12, 0x3e, 0x45, 0x67, 0xe8, 0x9b, 0x12, 0xd3, 0xa4, 0x56, 0x42, 0x66, 0x14, 0x17, 0x40, 0x00}
	batch := mustDecode(t, v, FormatAvro, writeOCF(t, schema, nil, map[string]any{
		"id": int32(7), "d": float32(0.5), "s": "B", "dec": []byte{0xff, 0x85}, "t": int64(1), "ts": int64(1000), "tstz": int64(-1), "u": u,
	}))
	rec := batch.Record
	got := fmt.Sprint(column(rec, "id"), column(rec, "d"), column(rec, "s"), column(rec, "t"), column(rec, "ts").(*array.Timestamp).Value(0), column(rec, "tstz").(*array.Timestamp).Value(0), column(rec, "u"))
	if want := `[7] [0.5] ["B"] [1] 1000000 -1000 ["123e4567-e89b-12d3-a456-426614174000"]`; got != want {
		t.Errorf("got %s want %s", got, want)
	}
	if dec := column(rec, "dec").(*array.Decimal128).Value(0).ToString(2); dec != "-12.30" {
		t.Errorf("dec = %s", dec)
	}
}

func TestAvroMaps(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "m", Type: &iceberg.MapType{KeyID: 2, KeyType: iceberg.PrimitiveTypes.Int32, ValueID: 3, ValueType: iceberg.PrimitiveTypes.String, ValueRequired: true}},
	)
	v := mustValidator(t, schema)
	kv := `{"type":"record","name":"Row","fields":[{"name":"m","type":{"type":"array","logicalType":"map","items":{"type":"record","name":"KV","fields":[{"name":"key","type":"int"},{"name":"value","type":"string"}]}}}]}`
	batch := mustDecode(t, v, FormatAvro, writeOCF(t, kv, nil, map[string]any{"m": []any{
		map[string]any{"key": int32(2), "value": "a"}, map[string]any{"key": int32(-3), "value": "b"},
	}}))
	m := column(batch.Record, "m").(*array.Map)
	if got := fmt.Sprint(m.Keys(), m.Items()); got != `[2 -3] ["a" "b"]` {
		t.Errorf("map = %s", got)
	}
	_, err := v.Decode(FormatAvro, writeOCF(t, kv, nil, map[string]any{"m": []any{
		map[string]any{"key": int32(2), "value": "a"}, map[string]any{"key": int32(2), "value": "b"},
	}}))
	wantError(t, err, 1, "m.key", "duplicate map key")

	nullableKey := strings.Replace(kv, `"type":"int"`, `"type":["null","int"]`, 1)
	_, err = v.Decode(FormatAvro, writeOCF(t, nullableKey, nil, map[string]any{"m": []any{}}))
	wantError(t, err, 0, "m.key", "must not be nullable")

	stringKeys := `{"type":"record","name":"Row","fields":[{"name":"m","type":{"type":"map","values":"string"}}]}`
	_, err = v.Decode(FormatAvro, writeOCF(t, stringKeys, nil, map[string]any{"m": map[string]any{}}))
	wantError(t, err, 0, "m", "string keys")
}

func TestAvroContainerRejects(t *testing.T) {
	v := mustValidator(t, iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "a", Type: iceberg.PrimitiveTypes.Int64, Required: true}))
	schema := `{"type":"record","name":"Row","fields":[{"name":"a","type":"long"}]}`
	row := func(n int64) []byte { return binary.AppendVarint(nil, n) }
	good := cat(ocfHeader(schema, "null"), ocfBlock(2, cat(row(1), row(2))))
	mustDecode(t, v, FormatAvro, good)

	cases := []struct {
		name    string
		payload []byte
		row     int
		reason  string
	}{
		{"not a container", []byte(`{"a":1}`), 0, "not an Avro object container"},
		{"no blocks", ocfHeader(schema, "null"), 0, "no rows"},
		{"empty block", cat(good, ocfBlock(0, nil)), 3, "holds no rows"},
		{"snappy", cat(ocfHeader(schema, "snappy"), ocfBlock(1, row(1))), 0, "snappy is not supported yet"},
		{"zstandard", cat(ocfHeader(schema, "zstandard"), ocfBlock(1, row(1))), 0, "codec is not supported"},
		{"no schema", cat(avroMagic, []byte{0}, testSync[:]), 0, "no writer schema"},
		{"second container", cat(good, good), 0, "more than one Avro object container"},
		{"trailing byte", cat(good, []byte{0}), 3, "malformed Avro block header"},
		{"wrong sync", cat(good[:len(good)-1], []byte{0}), 1, "sync marker"},
		{"block with spare bytes", cat(ocfHeader(schema, "null"), ocfBlock(1, cat(row(1), []byte{0}))), 1, "bytes after its last row"},
		{"block claims more rows", cat(ocfHeader(schema, "null"), ocfBlock(3, row(1))), 1, "more rows than it holds"},
		{"block count past the row limit", cat(good, ocfBlock(math.MaxInt64, row(1))), MaxRows + 1, "more than 500000 rows"},
		{"malformed final row", cat(good, ocfBlock(2, cat(row(3), []byte{0x80}))), 4, "a: Avro data ends inside a value"},
		{"writer schema not a record", cat(ocfHeader(`"long"`, "null"), ocfBlock(1, row(1))), 0, "must be a record"},
		{"writer schema not JSON", cat(ocfHeader(`{`, "null"), ocfBlock(1, row(1))), 0, "not JSON"},
		{"writer schema with a trailing brace", cat(ocfHeader(schema+"}", "null"), ocfBlock(1, row(1))), 0, "text after its JSON value"},
		{"writer schema with a second value", cat(ocfHeader(schema+" {}", "null"), ocfBlock(1, row(1))), 0, "text after its JSON value"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := v.Decode(FormatAvro, c.payload)
			path, reason, ok := strings.Cut(c.reason, ": ")
			if !ok {
				path, reason = "", c.reason
			}
			wantError(t, err, c.row, path, reason)
		})
	}
}

func TestAvroValueRejects(t *testing.T) {
	v := mustValidator(t, allTypesSchema())
	cases := []struct {
		name, field, avroType string
		value                 []byte
		reason                string
	}{
		{"time past midnight", "t", `{"type":"int","logicalType":"time-millis"}`, binary.AppendVarint(nil, 86_400_000), "not a time of day"},
		{"negative time", "t", `{"type":"long","logicalType":"time-micros"}`, binary.AppendVarint(nil, -1), "not a time of day"},
		{"millis overflow", "tstz", `{"type":"long","logicalType":"timestamp-millis"}`, binary.AppendVarint(nil, math.MaxInt64/100), "out of range"},
		{"bad uuid string", "u", `{"type":"string","logicalType":"uuid"}`, avroBytes(nil, []byte("not-a-uuid")), "hyphenated UUID"},
		{"invalid utf-8", "s", `"string"`, avroBytes(nil, []byte{0xff}), "UTF-8"},
		{"bad boolean", "b", `"boolean"`, []byte{2}, "boolean"},
		{"enum index", "s", `{"type":"enum","name":"E","symbols":["A"]}`, binary.AppendVarint(nil, 1), "enum index"},
		{"union branch", "s", `["null","string"]`, binary.AppendVarint(nil, 2), "union branch"},
		{"int out of range", "i", `"int"`, binary.AppendVarint(nil, math.MaxInt32+1), "out of range"},
		{"decimal precision", "dec", `{"type":"bytes","logicalType":"decimal","precision":7,"scale":2}`, avroBytes(nil, []byte{0x3b, 0x9a, 0xca, 0x00}), "more than 9 digits"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			schema := `{"type":"record","name":"Row","fields":[{"name":"id","type":"long"},{"name":"` + c.field + `","type":` + c.avroType + `}]}`
			_, err := v.Decode(FormatAvro, cat(ocfHeader(schema, "null"), ocfBlock(1, cat(binary.AppendVarint(nil, 1), c.value))))
			wantError(t, err, 1, c.field, c.reason)
		})
	}
	widened := `{"type":"record","name":"Row","fields":[{"name":"id","type":"int"}]}`
	_, err := v.Decode(FormatAvro, cat(ocfHeader(widened, "null"), ocfBlock(1, binary.AppendVarint(nil, math.MaxInt32+1))))
	wantError(t, err, 1, "id", "out of range")
}

func TestAvroRowLimit(t *testing.T) {
	v := mustValidator(t, iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "a", Type: iceberg.PrimitiveTypes.Int32}))
	schema := `{"type":"record","name":"Row","fields":[{"name":"a","type":"int"}]}`
	data := bytes.Repeat([]byte{2}, MaxRows)
	batch := mustDecode(t, v, FormatAvro, cat(ocfHeader(schema, "null"), ocfBlock(MaxRows, data)))
	if batch.Rows != MaxRows {
		t.Fatalf("rows %d", batch.Rows)
	}
	_, err := v.Decode(FormatAvro, cat(ocfHeader(schema, "null"), ocfBlock(MaxRows, data), ocfBlock(1, []byte{2})))
	wantError(t, err, MaxRows+1, "", "more than 500000 rows")
}

func TestAvroEmptyItemLimit(t *testing.T) {
	elem := &iceberg.StructType{FieldList: []iceberg.NestedField{{ID: 4, Name: "a", Type: iceberg.PrimitiveTypes.Int64}}}
	v := mustValidator(t, iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "l", Type: &iceberg.ListType{ElementID: 3, Element: elem}},
		iceberg.NestedField{ID: 2, Name: "pad", Type: iceberg.PrimitiveTypes.Binary},
	))
	schema := `{"type":"record","name":"Row","fields":[{"name":"l","type":{"type":"array","items":{"type":"record","name":"E","fields":[]}}},{"name":"pad","type":"bytes"}]}`
	// Each row lists items that take no bytes, and the last row pads the
	// block so that every count fits in the bytes that remain.
	payload := func(pad int, counts ...int64) []byte {
		var data []byte
		for i, n := range counts {
			data = append(binary.AppendVarint(data, n), 0)
			if i < len(counts)-1 {
				data = avroBytes(data, nil)
			} else {
				data = avroBytes(data, make([]byte, pad))
			}
		}
		return cat(ocfHeader(schema, "null"), ocfBlock(int64(len(counts)), data))
	}
	const half = maxEmptyItems / 2
	batch := mustDecode(t, v, FormatAvro, payload(half, half, half))
	if got := batch.Record.Column(0).(*array.List).ListValues().Len(); got != maxEmptyItems {
		t.Fatalf("decoded %d list items, want %d", got, maxEmptyItems)
	}
	_, err := v.Decode(FormatAvro, payload(half+1, half+1, half+1))
	wantError(t, err, 2, "", "too many empty items")
	_, err = v.Decode(FormatAvro, payload(0, 1, math.MaxInt64))
	wantError(t, err, 2, "", "too many empty items")
}
