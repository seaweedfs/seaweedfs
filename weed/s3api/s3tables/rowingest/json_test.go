package rowingest

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
)

const allTypesRow = `{"id":1,"b":true,"i":-7,"f":1.5,"d":"NaN","dec":"14.20","dt":"2026-01-15","t":"13:45:30.123","ts":"2026-01-15T13:45:30","tstz":"2026-01-15T14:45:30.000001+01:00","s":"café","u":"123E4567-e89b-12d3-a456-426614174000","bin":"3q2+7w==","fx":"AAECAw==","st":{"a":5,"b":null},"l":[1,2,3],"m":{"x":1.25,"y":null}}`

func TestJSONAllTypes(t *testing.T) {
	v := mustValidator(t, allTypesSchema())
	batch := mustDecode(t, v, FormatJSON, []byte(allTypesRow+"\n"+`{"id":2}`))
	if batch.Rows != 2 || batch.Record.NumRows() != 2 {
		t.Fatalf("rows %d, record rows %d", batch.Rows, batch.Record.NumRows())
	}
	rec := batch.Record
	checks := []struct {
		name string
		want string
	}{
		{"b", "[true (null)]"},
		{"i", "[-7 (null)]"},
		{"f", "[1.5 (null)]"},
		{"dt", "[2026-01-15 (null)]"},
		{"t", "[49530123000 (null)]"},
		{"ts", "[1768484730000000 (null)]"},
		{"tstz", "[1768484730000001 (null)]"},
		{"s", `["café" (null)]`},
		{"u", `["123e4567-e89b-12d3-a456-426614174000" (null)]`},
		{"fx", `["\x00\x01\x02\x03" (null)]`},
		{"st", "{[5 (null)] [(null) (null)]}"},
		{"l", "[[1 2 3] (null)]"},
	}
	for _, c := range checks {
		if got := fmt.Sprint(column(rec, c.name)); got != c.want {
			t.Errorf("%s = %s, want %s", c.name, got, c.want)
		}
	}
	if got := column(rec, "dec").(*array.Decimal128).Value(0).ToString(2); got != "14.20" {
		t.Errorf("dec = %s, want 14.20", got)
	}
	if d := column(rec, "d").(*array.Float64); d.Value(0) == d.Value(0) {
		t.Errorf("d = %v, want NaN", d.Value(0))
	}
	if b := column(rec, "bin").(*array.Binary); !bytes.Equal(b.Value(0), []byte{0xde, 0xad, 0xbe, 0xef}) {
		t.Errorf("bin = %x", b.Value(0))
	}
	m := column(rec, "m").(*array.Map)
	if got := fmt.Sprint(m.Keys(), m.Items()); got != `["x" "y"] [1.25 (null)]` {
		t.Errorf("m = %s", got)
	}
	writeParquet(t, rec)
}

func TestJSONArrowFieldIDs(t *testing.T) {
	v := mustValidator(t, allTypesSchema())
	batch := mustDecode(t, v, FormatJSON, []byte(allTypesRow))
	ids := map[string]string{}
	var walk func(prefix string, fields []arrow.Field)
	walk = func(prefix string, fields []arrow.Field) {
		for _, f := range fields {
			id, _ := f.Metadata.GetValue("PARQUET:field_id")
			ids[prefix+f.Name] = id
			switch dt := f.Type.(type) {
			case *arrow.StructType:
				walk(prefix+f.Name+".", dt.Fields())
			case *arrow.MapType:
				walk(prefix+f.Name+".", []arrow.Field{dt.KeyField(), dt.ItemField()})
			case *arrow.ListType:
				walk(prefix+f.Name+".", []arrow.Field{dt.ElemField()})
			}
		}
	}
	walk("", batch.Record.Schema().Fields())
	want := map[string]string{"id": "1", "fx": "14", "st": "15", "st.a": "16", "st.b": "17", "l": "18", "l.element": "19", "m": "20", "m.key": "21", "m.value": "22"}
	for name, id := range want {
		if ids[name] != id {
			t.Errorf("field %s has id %q, want %s", name, ids[name], id)
		}
	}
	if !batch.Record.Schema().Equal(v.ArrowSchema()) {
		t.Error("batch schema differs from the validator's")
	}
}

func TestJSONRejects(t *testing.T) {
	v := mustValidator(t, allTypesSchema())
	cases := []struct {
		name    string
		payload string
		row     int
		path    string
		reason  string
	}{
		{"empty payload", "", 0, "", "no rows"},
		{"lone line feed", "\n", 1, "", "blank line"},
		{"blank line between rows", "{\"id\":1}\n\n{\"id\":2}", 2, "", "blank line"},
		{"two final line feeds", "{\"id\":1}\n\n", 2, "", "blank line"},
		{"byte order mark", "\xEF\xBB\xBF{\"id\":1}", 1, "", "byte order mark"},
		{"crlf", "{\"id\":1}\r\n{\"id\":2}", 1, "", "carriage return"},
		{"leading space", " {\"id\":1}", 1, "", "whitespace"},
		{"trailing space", "{\"id\":1} ", 1, "", "whitespace"},
		{"not an object", "[1]", 1, "", "one JSON object"},
		{"two objects on a line", "{\"id\":1}{\"id\":2}", 1, "", "more than one JSON value"},
		{"duplicate key", `{"id":1,"id":1}`, 1, "", "duplicate key"},
		{"duplicate key by escape", `{"id":1,"\u0069d":1}`, 1, "", "duplicate key"},
		{"duplicate nested key", `{"id":1,"st":{"a":1,"a":2}}`, 1, "st", "duplicate key"},
		{"unknown field", `{"id":1,"zzz":1}`, 1, "", "not in the table schema"},
		{"unknown nested field", `{"id":1,"st":{"a":1,"c":1}}`, 1, "st", "not in the table schema"},
		{"case mismatch", `{"ID":1}`, 1, "id", "differs in case"},
		{"dotted key is a name", `{"id":1,"st.a":1}`, 1, "", "not in the table schema"},
		{"missing required", `{"b":true}`, 1, "id", "required field is missing"},
		{"missing required nested", `{"id":1,"st":{}}`, 1, "st.a", "required field is missing"},
		{"null required", `{"id":null}`, 1, "id", "null for a required field"},
		{"null list element", `{"id":1,"l":[1,null]}`, 1, "l.element", "null for a required field"},
		{"duplicate map key", `{"id":1,"m":{"k":1,"k":2}}`, 1, "m", "duplicate key"},
		{"malformed final row", "{\"id\":1}\n{\"id\":2}\n{\"id\":3,", 3, "", "JSON"},
		{"trailing comma", `{"id":1,}`, 1, "", "malformed JSON"},
		{"bare NaN", `{"id":1,"d":NaN}`, 1, "d", "malformed JSON"},
		{"comment", `{"id":1/*x*/}`, 1, "", "malformed JSON"},
		{"invalid utf-8", "{\"id\":1,\"s\":\"\xff\"}", 1, "s", "malformed JSON"},
		{"string for struct", `{"id":1,"st":"x"}`, 1, "st", "expects an object"},
		{"array for scalar", `{"id":[1]}`, 1, "id", "expects a JSON scalar"},
		{"number for string", `{"id":1,"s":1}`, 1, "s", "expects a string"},
		{"bad boolean string", `{"id":1,"b":"yes"}`, 1, "b", "true or false"},
		{"lowercase t in timestamp", `{"id":1,"ts":"2026-01-15t13:45:30"}`, 1, "ts", "timestamp"},
		{"zone on timestamp", `{"id":1,"ts":"2026-01-15T13:45:30Z"}`, 1, "ts", "carries a time zone"},
		{"no zone on timestamptz", `{"id":1,"tstz":"2026-01-15T13:45:30"}`, 1, "tstz", "needs Z or a UTC offset"},
		{"nanos on timestamp", `{"id":1,"ts":"2026-01-15T13:45:30.1234567"}`, 1, "ts", "more than 6 fractional digits"},
		{"nanos on time", `{"id":1,"t":"13:45:30.1234567"}`, 1, "t", "more than 6 fractional digits"},
		{"bad offset", `{"id":1,"tstz":"2026-01-15T13:45:30+1:00"}`, 1, "tstz", "UTC offset"},
		{"leap second", `{"id":1,"t":"23:59:60"}`, 1, "t", "time of the form"},
		{"no such day", `{"id":1,"dt":"2026-02-29"}`, 1, "dt", "date"},
		{"signed year", `{"id":1,"dt":"-0001-01-01"}`, 1, "dt", "date"},
		{"uuid without hyphens", `{"id":1,"u":"123e4567e89b12d3a456426614174000"}`, 1, "u", "hyphenated UUID"},
		{"uuid in braces", `{"id":1,"u":"{123e4567-e89b-12d3-a456-426614174000}"}`, 1, "u", "hyphenated UUID"},
		{"unpadded base64", `{"id":1,"bin":"3q2+7w"}`, 1, "bin", "base64"},
		{"url base64", `{"id":1,"bin":"3q2-7w=="}`, 1, "bin", "base64"},
		{"fixed too short", `{"id":1,"fx":"AAEC"}`, 1, "fx", "holds 3 bytes, not the 4"},
		{"fixed too long", `{"id":1,"fx":"AAECAwQ="}`, 1, "fx", "holds 5 bytes, not the 4"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := v.Decode(FormatJSON, []byte(c.payload))
			wantError(t, err, c.row, c.path, c.reason)
		})
	}
}

func TestJSONNumbers(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "i", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 2, Name: "l", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 3, Name: "dec", Type: iceberg.MustDecimalTypeOf(4, 2)},
		iceberg.NestedField{ID: 4, Name: "big", Type: iceberg.MustDecimalTypeOf(38, 0)},
		iceberg.NestedField{ID: 5, Name: "f", Type: iceberg.PrimitiveTypes.Float32},
		iceberg.NestedField{ID: 6, Name: "d", Type: iceberg.PrimitiveTypes.Float64},
	)
	v := mustValidator(t, schema)
	cases := []struct {
		field, value, want, reason string
	}{
		{"i", "2147483647", "2147483647", ""},
		{"i", "-2147483648", "-2147483648", ""},
		{"i", "2147483648", "", "out of range"},
		{"i", "-2147483649", "", "out of range"},
		{"i", `"42"`, "42", ""},
		{"i", "42.0", "42", ""},
		{"i", "4.2E1", "42", ""},
		{"i", "42.5", "", "not a whole number"},
		{"i", "-0", "", "negative zero"},
		{"i", `"-0"`, "", "negative zero"},
		{"i", `"+1"`, "", "not an integer"},
		{"i", `"01"`, "", "not an integer"},
		{"i", `" 1"`, "", "not an integer"},
		{"i", "1e999999999999999", "", "out of range"},
		{"l", "9223372036854775807", "9223372036854775807", ""},
		{"l", "-9223372036854775808", "-9223372036854775808", ""},
		{"l", "9223372036854775808", "", "out of range"},
		{"l", "-9223372036854775809", "", "out of range"},
		{"l", "9999999999999999999", "", "out of range"},
		{"l", "18446744073709551615", "", "out of range"},
		{"l", `"-9223372036854775808"`, "-9223372036854775808", ""},
		{"l", "-9007199254740991.0", "-9007199254740991", ""},
		{"i", "-2147483648.0", "-2147483648", ""},
		{"i", "-2.147483649e9", "", "out of range"},
		{"l", `"1234567890123456789"`, "1234567890123456789", ""},
		{"l", "9007199254740991.0", "9007199254740991", ""},
		{"l", "9007199254740992.0", "", "2^53-1"},
		{"l", "-9.007199254740992e15", "", "2^53-1"},
		{"dec", "14.20", "14.20", ""},
		{"dec", "14.200", "14.20", ""},
		{"dec", "14.201", "", "beyond scale 2"},
		{"dec", "1.42E1", "14.20", ""},
		{"dec", `"-99.99"`, "-99.99", ""},
		{"dec", "100", "", "more than 4 digits"},
		{"dec", "0.001e1", "0.01", ""},
		{"dec", "1e-999999999999", "", "beyond scale"},
		{"dec", "0e999999999999", "0.00", ""},
		{"big", "0", "0", ""},
		{"big", "99999999999999999999999999999999999999", "99999999999999999999999999999999999999", ""},
		{"big", "100000000000000000000000000000000000000", "", "more than 38 digits"},
		{"f", "1e39", "", "out of range"},
		{"f", `"Infinity"`, "+Inf", ""},
		{"d", `"-Infinity"`, "-Inf", ""},
		{"d", "6.02E23", "6.02e+23", ""},
		{"d", `"1.5"`, "1.5", ""},
		{"d", `"0x10"`, "", "not a number"},
		{"d", `"inf"`, "", "not a number"},
	}
	for _, c := range cases {
		t.Run(c.field+"="+c.value, func(t *testing.T) {
			batch, err := v.Decode(FormatJSON, []byte(fmt.Sprintf(`{%q:%s}`, c.field, c.value)))
			if c.reason != "" {
				wantError(t, err, 1, c.field, c.reason)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer batch.Release()
			col := column(batch.Record, c.field)
			got := col.ValueStr(0)
			if dec, ok := col.(*array.Decimal128); ok {
				got = dec.Value(0).ToString(dec.DataType().(*arrow.Decimal128Type).Scale)
			}
			if got != c.want {
				t.Fatalf("got %s, want %s", got, c.want)
			}
		})
	}
}

func TestJSONTimestamps(t *testing.T) {
	v := mustValidator(t, allTypesSchema())
	cases := []struct {
		field, value string
		micros       int64
	}{
		{"ts", "1970-01-01T00:00:00", 0},
		{"ts", "1970-01-01T00:00:00.000001", 1},
		{"ts", "1969-12-31T23:59:59.999999", -1},
		{"ts", "0000-01-01T00:00:00", -62167219200000000},
		{"ts", "9999-12-31T23:59:59.999999", 253402300799999999},
		{"tstz", "2026-01-01T10:00:00+01:00", 1767258000000000},
		{"tstz", "2026-01-01T09:00:00Z", 1767258000000000},
		{"tstz", "2026-01-01T04:30:00-04:30", 1767258000000000},
	}
	for _, c := range cases {
		batch := mustDecode(t, v, FormatJSON, []byte(fmt.Sprintf(`{"id":1,%q:%q}`, c.field, c.value)))
		if got := int64(column(batch.Record, c.field).(*array.Timestamp).Value(0)); got != c.micros {
			t.Errorf("%s %s = %d, want %d", c.field, c.value, got, c.micros)
		}
	}
}

func TestJSONMapKeys(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "byInt", Type: &iceberg.MapType{KeyID: 2, KeyType: iceberg.PrimitiveTypes.Int32, ValueID: 3, ValueType: iceberg.PrimitiveTypes.String, ValueRequired: true}},
		iceberg.NestedField{ID: 4, Name: "byDouble", Type: &iceberg.MapType{KeyID: 5, KeyType: iceberg.PrimitiveTypes.Float64, ValueID: 6, ValueType: iceberg.PrimitiveTypes.String}},
		iceberg.NestedField{ID: 7, Name: "byDate", Type: &iceberg.MapType{KeyID: 8, KeyType: iceberg.PrimitiveTypes.Date, ValueID: 9, ValueType: iceberg.PrimitiveTypes.String}},
	)
	v := mustValidator(t, schema)
	batch := mustDecode(t, v, FormatJSON, []byte(`{"byInt":{"2":"a","-3":"b"},"byDate":{"2026-01-15":"c"}}`))
	if got := fmt.Sprint(column(batch.Record, "byInt").(*array.Map).Keys()); got != "[2 -3]" {
		t.Errorf("int keys %s", got)
	}
	_, err := v.Decode(FormatJSON, []byte(`{"byDouble":{"1":"a","1.0":"b"}}`))
	wantError(t, err, 1, "byDouble.key", "duplicate map key")
	_, err = v.Decode(FormatJSON, []byte(`{"byDouble":{"0":"a","-0":"b"}}`))
	wantError(t, err, 1, "byDouble.key", "duplicate map key")
	_, err = v.Decode(FormatJSON, []byte(`{"byInt":{"x":"a"}}`))
	wantError(t, err, 1, "byInt.key", "not an integer")
	_, err = v.Decode(FormatJSON, []byte(`{"byInt":{"1":null}}`))
	wantError(t, err, 1, "byInt.value", "null for a required field")
}

func TestJSONErrorsHideValues(t *testing.T) {
	v := mustValidator(t, allTypesSchema())
	for _, payload := range []string{
		`{"id":"secret-value"}`,
		`{"id":1,"dt":"secret-value"}`,
		`{"id":1,"m":{"secret-key":1,"secret-key":2}}`,
		`{"id":1,"s":secret-value}`,
		`{"id":1,"secret-key":1}`,
		`{"id":1,"st":{"a":1,"secret-key":1}}`,
	} {
		_, err := v.Decode(FormatJSON, []byte(payload))
		if err == nil || strings.Contains(err.Error(), "secret") {
			t.Errorf("payload %s: error %v", payload, err)
		}
	}
}

func TestJSONRowLimit(t *testing.T) {
	v := mustValidator(t, iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "a", Type: iceberg.PrimitiveTypes.Int32}))
	payload := bytes.Repeat([]byte("{\"a\":1}\n"), MaxRows)
	batch := mustDecode(t, v, FormatJSON, payload)
	if batch.Rows != MaxRows {
		t.Fatalf("rows %d", batch.Rows)
	}
	_, err := v.Decode(FormatJSON, append(payload, "{\"a\":1}"...))
	wantError(t, err, MaxRows+1, "", "more than 500000 rows")
}
