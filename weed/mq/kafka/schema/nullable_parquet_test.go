package schema

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/parquet-go/parquet-go"

	mqschema "github.com/seaweedfs/seaweedfs/weed/mq/schema"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/dynamicpb"
)

// A null in a nullable field survives the parquet files compaction writes, and so does a union's
// value.
func TestNullableFieldsSurviveParquet(t *testing.T) {
	decoder, err := NewAvroDecoder(`{"type":"record","name":"R","fields":[{"name":"nick","type":["null","string"]},{"name":"score","type":["null","long"]}]}`)
	if err != nil {
		t.Fatal(err)
	}
	recordType, err := decoder.InferRecordType()
	if err != nil {
		t.Fatal(err)
	}
	recordType = mqschema.NewRecordTypeBuilder(recordType).RecordTypeEnd()
	parquetSchema, err := mqschema.ToParquetSchema("t", recordType)
	if err != nil {
		t.Fatal(err)
	}
	levels, err := mqschema.ToParquetLevels(recordType)
	if err != nil {
		t.Fatal(err)
	}

	var file bytes.Buffer
	writer := parquet.NewWriter(&file, parquetSchema)
	rowBuilder := parquet.NewRowBuilder(parquetSchema)
	// as the decoder stores them: a union's value is a record of its branch
	for _, row := range []map[string]interface{}{
		{"nick": nil, "score": nil},
		{"nick": map[string]interface{}{"string": "bo"}, "score": map[string]interface{}{"long": int64(5)}},
	} {
		rowBuilder.Reset()
		if err := mqschema.AddRecordValue(rowBuilder, recordType, levels, MapToRecordValue(row)); err != nil {
			t.Fatal(err)
		}
		if _, err := writer.WriteRows([]parquet.Row{rowBuilder.Row()}); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	rows := make([]parquet.Row, 2)
	if n, err := parquet.NewReader(bytes.NewReader(file.Bytes())).ReadRows(rows); n != 2 {
		t.Fatalf("read %d rows: %v", n, err)
	}
	for i, want := range []map[string]*schema_pb.Value{
		{"nick": {}, "score": {}},
		{"nick": {Kind: &schema_pb.Value_StringValue{StringValue: "bo"}}, "score": {Kind: &schema_pb.Value_Int64Value{Int64Value: 5}}},
	} {
		got, err := mqschema.ToRecordValue(recordType, levels, rows[i])
		if err != nil {
			t.Fatal(err)
		}
		if !proto.Equal(got, &schema_pb.RecordValue{Fields: want}) {
			t.Errorf("row %d read back as %v, want %v", i, got.Fields, want)
		}
	}
}

// A property a JSON Schema message leaves out is NULL in parquet and reads back as a null, which the
// schema may not accept: it is left out again. A null that was sent stays, and a nullable property left
// out comes back as one.
func TestOmittedJSONPropertiesSurviveParquet(t *testing.T) {
	decoder, err := NewJSONSchemaDecoder(`{"type":"object","required":["id"],"properties":{"id":{"type":"integer"},"note":{"type":"string"},"nick":{"type":["string","null"]},` +
		`"addr":{"type":"object","required":["city"],"properties":{"city":{"type":"string"}}}}}`)
	if err != nil {
		t.Fatal(err)
	}
	recordType, err := decoder.InferRecordType()
	if err != nil {
		t.Fatal(err)
	}
	recordType = mqschema.NewRecordTypeBuilder(recordType).RecordTypeEnd() // sorted, as compaction has it
	parquetSchema, err := mqschema.ToParquetSchema("t", recordType)
	if err != nil {
		t.Fatal(err)
	}
	levels, err := mqschema.ToParquetLevels(recordType)
	if err != nil {
		t.Fatal(err)
	}

	for sent, want := range map[string]string{
		`{"id":1,"nick":null}`:                               `{"id":1,"nick":null}`,
		`{"addr":{"city":"x"},"id":2,"nick":"bo","note":""}`: `{"addr":{"city":"x"},"id":2,"nick":"bo","note":""}`,
		`{"id":3}`: `{"id":3,"nick":null}`,
	} {
		record, err := decoder.DecodeToRecordValue([]byte(sent))
		if err != nil {
			t.Fatal(err)
		}
		rowBuilder := parquet.NewRowBuilder(parquetSchema)
		if err := mqschema.AddRecordValue(rowBuilder, recordType, levels, record); err != nil {
			t.Fatal(err)
		}
		var file bytes.Buffer
		writer := parquet.NewWriter(&file, parquetSchema)
		row := rowBuilder.Row()
		for i, value := range row { // as compaction writes an empty string
			if value.Kind() == parquet.ByteArray && value.ByteArray() == nil {
				row[i] = parquet.ByteArrayValue([]byte{}).Level(value.RepetitionLevel(), value.DefinitionLevel(), value.Column())
			}
		}
		if _, err := writer.WriteRows([]parquet.Row{row}); err != nil {
			t.Fatal(err)
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		rows := make([]parquet.Row, 1)
		if n, err := parquet.NewReader(bytes.NewReader(file.Bytes())).ReadRows(rows); n != 1 {
			t.Fatalf("read %d rows: %v", n, err)
		}
		back, err := mqschema.ToRecordValue(recordType, levels, rows[0])
		if err != nil {
			t.Fatal(err)
		}
		if got, err := decoder.EncodeFromRecordValue(back); err != nil || string(got) != want {
			t.Errorf("%s came back as %s (%v), want %s", sent, got, err, want)
		}
	}
}

// A JSON Schema field that may be null gets an optional column, required or not.
func TestJSONSchemaNullableFieldIsOptional(t *testing.T) {
	decoder, err := NewJSONSchemaDecoder(`{"type":"object","required":["a","b"],"properties":{"a":{"type":["string","null"]},"b":{"type":"string"}}}`)
	if err != nil {
		t.Fatal(err)
	}
	recordType, err := decoder.InferRecordType()
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range recordType.Fields {
		if want := field.Name == "b"; field.IsRequired != want {
			t.Errorf("%s: required %v, want %v", field.Name, field.IsRequired, want)
		}
	}
}

// A Protobuf field that a message leaves out is NULL in parquet too, and a nested message reads back
// with nothing but nulls. Protobuf has no null, so both are left out again; an empty message stays.
func TestOmittedProtobufFieldsAreLeftOut(t *testing.T) {
	const schemaText = `syntax = "proto3"; message M { message N { string x = 1; } string a = 1; int32 b = 2; N c = 3; N d = 4; }`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]string{"schema": schemaText, "schemaType": "PROTOBUF"})
	}))
	defer server.Close()
	manager, err := NewManager(ManagerConfig{RegistryURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	object := func(fields map[string]*schema_pb.Value) *schema_pb.Value {
		return &schema_pb.Value{Kind: &schema_pb.Value_RecordValue{RecordValue: &schema_pb.RecordValue{Fields: fields}}}
	}
	record := &schema_pb.RecordValue{Fields: map[string]*schema_pb.Value{
		"a": {}, "b": {Kind: &schema_pb.Value_Int32Value{Int32Value: 3}}, "c": object(map[string]*schema_pb.Value{"x": {}}), "d": object(nil),
	}}
	encoded, err := manager.EncodeMessage(record, 1, FormatProtobuf)
	if err != nil {
		t.Fatal(err)
	}
	decoder, err := NewProtobufDecoderFromString(schemaText)
	if err != nil {
		t.Fatal(err)
	}
	got, want := dynamicpb.NewMessage(decoder.descriptor), dynamicpb.NewMessage(decoder.descriptor)
	if !bytes.HasPrefix(encoded, []byte{0, 0, 0, 0, 1}) {
		t.Fatalf("envelope of %x", encoded)
	}
	if err := proto.Unmarshal(encoded[5:], got); err != nil {
		t.Fatal(err)
	}
	if err := proto.Unmarshal([]byte{0x10, 3, 0x22, 0}, want); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

// An empty object reads back like one that was left out, but a required one cannot have been left out.
func TestRequiredEmptyObjectStays(t *testing.T) {
	decoder, err := NewJSONSchemaDecoder(`{"type":"object","required":["a"],"properties":{` +
		`"a":{"type":"object","properties":{"x":{"type":"string"}}},"b":{"type":"object","properties":{"x":{"type":"string"}}}}}`)
	if err != nil {
		t.Fatal(err)
	}
	object := &schema_pb.Value{Kind: &schema_pb.Value_RecordValue{RecordValue: &schema_pb.RecordValue{Fields: map[string]*schema_pb.Value{"x": {}}}}}
	got, err := decoder.EncodeFromRecordValue(&schema_pb.RecordValue{Fields: map[string]*schema_pb.Value{"a": object, "b": object}})
	if err != nil || string(got) != `{"a":{}}` {
		t.Errorf("got %s (%v)", got, err)
	}
}

// A property left out reads back as null; whether the schema takes that null is decided by every
// constraint on it, a $ref included, not only by its type.
func TestOmittedPropertiesWithoutATypeAreLeftOut(t *testing.T) {
	decoder, err := NewJSONSchemaDecoder(`{"type":"object","definitions":{"name":{"type":"string"},"maybe":{"type":["null","string"]},` +
		`"addr":{"type":"object","properties":{"city":{"$ref":"#/definitions/name"}}}},"properties":{` +
		`"ref":{"$ref":"#/definitions/name"},"maybe":{"$ref":"#/definitions/maybe"},"enum":{"enum":["a","b"]},` +
		`"const":{"const":"x"},"allOf":{"allOf":[{"type":"string"}]},"any":{},"addr":{"$ref":"#/definitions/addr"},` +
		`"oneOf":{"oneOf":[{"type":"null"},{}]},"oneNull":{"oneOf":[{"type":"null"},{"type":"string"}]}}}`)
	if err != nil {
		t.Fatal(err)
	}
	fields := map[string]*schema_pb.Value{}
	for _, name := range []string{"ref", "maybe", "enum", "const", "allOf", "any", "oneOf", "oneNull"} {
		fields[name] = &schema_pb.Value{}
	}
	fields["addr"] = &schema_pb.Value{Kind: &schema_pb.Value_RecordValue{RecordValue: &schema_pb.RecordValue{
		Fields: map[string]*schema_pb.Value{"city": {}}}}}
	got, err := decoder.EncodeFromRecordValue(&schema_pb.RecordValue{Fields: fields})
	if err != nil || string(got) != `{"any":null,"maybe":null,"oneNull":null}` {
		t.Errorf("got %s (%v)", got, err)
	}
}
