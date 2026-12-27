package schema

import (
	"bytes"
	"testing"

	"github.com/parquet-go/parquet-go"

	mqschema "github.com/seaweedfs/seaweedfs/weed/mq/schema"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"google.golang.org/protobuf/proto"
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
