package s3tables

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/twmb/avro/ocf"
)

// avroFile returns a deflate file with the same block several times. block is
// the encoding of count records.
func avroFile(t *testing.T, schema string, count int, block []byte, blocks int) []byte {
	t.Helper()
	compressed, err := ocf.DeflateCodec(9).Compress(block)
	if err != nil {
		t.Fatal(err)
	}
	out := avroHeader("avro.schema", schema, "avro.codec", "deflate")
	for range blocks {
		out = append(appendAvroBytes(appendAvroLong(out, int64(count)), compressed), make([]byte, avroSyncMarkerSize)...)
	}
	return out
}

func avroHeader(keyValues ...string) []byte {
	out := appendAvroLong(bytes.Clone(avroFileMagic), int64(len(keyValues)/2))
	for _, s := range keyValues {
		out = appendAvroBytes(out, []byte(s))
	}
	return append(appendAvroLong(out, 0), make([]byte, avroSyncMarkerSize)...)
}

func manifestListSchema(extraFields string) string {
	return `{"type":"record","name":"manifest_file","fields":[{"name":"manifest_path","type":"string"},
		{"name":"manifest_length","type":"long"},{"name":"partition_spec_id","type":"int"}` + extraFields + `]}`
}

func manifestEntrySchema(partitionFields string) string {
	return `{"type":"record","name":"manifest_entry","fields":[{"name":"status","type":"int"},
		{"name":"data_file","type":{"type":"record","name":"r2","fields":[
		{"name":"partition","type":{"type":"record","name":"r102","fields":[` + partitionFields + `]}}]}}]}`
}

func TestCheckManifestDecodedSizeRefuses(t *testing.T) {
	const limit = 8 << 20
	zeros := func(prefix []byte, n int) []byte { return append(prefix, make([]byte, n)...) }

	// Each level holds the one before it twice.
	doubling := func(attributes string) string {
		fields := `,{"name":"f0","type":{"type":"record","name":"t0","fields":[{"name":"n","type":"long","default":1}]}}`
		for i := 1; i < 40; i++ {
			fields += fmt.Sprintf(`,{"name":"f%d","type":{"type":"record","name":"t%d","fields":[{"name":"a","type":"t%d"%s},{"name":"b","type":"t%d"%s}]}}`,
				i, i, i-1, attributes, i-1, attributes)
		}
		return manifestListSchema(fields)
	}
	summaries := `,{"name":"partitions","type":{"type":"array","items":{"type":"record","name":"r508","fields":[{"name":"contains_null","type":"boolean"}]}}}`

	for name, data := range map[string][]byte{
		"many records":       avroFile(t, manifestListSchema(""), 100_000, zeros(nil, 300_000), 1),
		"many large blocks":  avroFile(t, manifestListSchema(""), 1, zeros(appendAvroLong(nil, 1<<20), 1<<20+2), 10),
		"large value":        avroFile(t, manifestListSchema(""), 1, zeros(appendAvroLong(nil, 2<<20), 2<<20+2), 1),
		"large array":        avroFile(t, manifestListSchema(summaries), 1, zeros(appendAvroLong(zeros(nil, 3), 1<<20), 1<<20+1), 1),
		"large record":       avroFile(t, manifestListSchema(summaries), 1, zeros(appendAvroLong(zeros(nil, 3), 100_000), 100_001), 1),
		"array without data": avroFile(t, manifestListSchema(summaries), 1, appendAvroLong(zeros(nil, 3), math.MaxInt32), 1),
		"items of no bytes":  avroFile(t, manifestListSchema(`,{"name":"x","type":{"type":"array","items":"null"}}`), 1, []byte{0, 0, 0, 100, 0}, 1),
		// The item takes 2 bytes, the array says 1.
		"wrong array size":      avroFile(t, manifestListSchema(`,{"name":"x","type":{"type":"array","items":"bytes"}}`), 1, []byte{0, 0, 0, 1, 2, 2, 0, 0}, 1),
		"decimal scale":         avroFile(t, manifestEntrySchema(`{"name":"d","type":{"type":"bytes","logicalType":"decimal","precision":65536,"scale":65536}}`), 1, []byte{0, 2, 1}, 1),
		"shared decimal scale":  avroFile(t, manifestEntrySchema(`{"name":"a","type":["null",{"type":"fixed","name":"d","size":20,"logicalType":"decimal","precision":40,"scale":40}]},{"name":"b","type":"d"}`), 1, zeros(nil, 22), 1),
		"doubling types":        avroFile(t, doubling(""), 1, zeros(nil, 1000), 1),
		"doubling defaults":     avroFile(t, doubling(`,"default":{}`), 0, nil, 0),
		"recursive type":        avroFile(t, `{"type":"record","name":"r","fields":[{"name":"a","type":["r","null"]}]}`, 1, zeros(nil, 1<<20), 1),
		"long namespace":        avroHeader("avro.schema", strings.Replace(manifestListSchema(""), `"name"`, `"namespace":"`+strings.Repeat("n", 1000)+`","name"`, 1)),
		"repeated key":          avroHeader("avro.schema", strings.Replace(manifestListSchema(""), `"type"`, `"type":"null","type"`, 1)),
		"deep schema":           avroHeader("avro.schema", strings.Repeat(`{"type":`, 1000)+`"int"`+strings.Repeat(`}`, 1000)),
		"large schema":          avroHeader("avro.schema", manifestListSchema(`,{"name":"x","type":"int","doc":"`+strings.Repeat("x", maxManifestSchemaSize)+`"}`)),
		"large partition spec":  avroHeader("avro.schema", manifestEntrySchema(""), "partition-spec", "[{}"+strings.Repeat(",{}", maxManifestPartitionSpecSize/3)+"]"),
		"repeated header entry": avroHeader("avro.schema", manifestListSchema(""), "avro.schema", manifestListSchema("")),
		"header without data":   appendAvroLong(bytes.Clone(avroFileMagic), math.MaxInt32),
	} {
		if err := CheckManifestDecodedSize(data, limit); err == nil {
			t.Errorf("%s: expected an error", name)
		} else {
			t.Logf("%s: %d bytes: %v", name, len(data), err)
		}
	}
}

func TestCheckManifestDecodedSizeAccepts(t *testing.T) {
	for _, version := range []int{1, 2, 3} {
		if err := CheckManifestDecodedSize(writeManifestList(t, version), 1<<20); err != nil {
			t.Errorf("v%d list: %v", version, err)
		}
	}
	// A named type is defined once, so the second field refers to the first.
	shared := `{"name":"a","type":["null",{"type":"fixed","name":"decimal_9_2","size":4,"logicalType":"decimal","precision":9,"scale":2}],"default":null},
		{"name":"b","type":["null","decimal_9_2"],"default":null}`
	record := []byte{0, 2, 0, 0, 0, 1, 2, 0, 0, 0, 1}
	if err := CheckManifestDecodedSize(avroFile(t, manifestEntrySchema(shared), 2, bytes.Repeat(record, 2), 1), 1<<20); err != nil {
		t.Errorf("shared fixed type: %v", err)
	}
}

// wideManifest returns a manifest with statistics for every column.
func wideManifest(t *testing.T, files, columns int) (iceberg.ManifestFile, []byte) {
	t.Helper()
	fields := make([]iceberg.NestedField, columns)
	for i := range fields {
		fields[i] = iceberg.NestedField{ID: i + 1, Name: fmt.Sprintf("c%d", i), Type: iceberg.PrimitiveTypes.Int64}
	}
	schema := iceberg.NewSchema(0, fields...)
	spec := iceberg.NewPartitionSpec()
	var buf bytes.Buffer
	writer, err := iceberg.NewManifestWriter(2, &buf, spec, schema, 1)
	if err != nil {
		t.Fatal(err)
	}
	snapshotID := int64(1)
	for f := range files {
		builder, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData,
			fmt.Sprintf("s3://bucket/ns/table/data/00000-%d-5d1f4d2e-6f0b-4b5e-9f6a-%012x.parquet", f, f*7919),
			iceberg.ParquetFile, nil, nil, nil, int64(1000+f), int64(1<<20+f*31))
		if err != nil {
			t.Fatal(err)
		}
		counts, bounds := map[int]int64{}, map[int][]byte{}
		for c := range columns {
			counts[c+1] = int64(f*c + c)
			bounds[c+1] = []byte{byte(f), byte(f >> 8), byte(c), 0, 0, 0, 0, 0}
		}
		builder.ColumnSizes(counts).ValueCounts(counts).NullValueCounts(counts).LowerBoundValues(bounds).UpperBoundValues(bounds)
		if err := writer.Add(iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, nil, nil, builder.Build())); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return iceberg.NewManifestBuilder(2, "m.avro", int64(buf.Len()), 0, 1).Build(), buf.Bytes()
}

func TestReadManifestAcceptsWideTables(t *testing.T) {
	mf, data := wideManifest(t, 2000, 50)
	// Well inside the limit that ReadManifest would set for its size alone.
	if err := CheckManifestDecodedSize(data, maxManifestDecodeFactor/2*int64(len(data))); err != nil {
		t.Errorf("%d bytes: %v", len(data), err)
	}
	entries, err := ReadManifest(mf, data, false, nil, nil)
	if err != nil || len(entries) != 2000 {
		t.Fatalf("got %d entries, %v", len(entries), err)
	}
}

func TestCheckManifestDecodedSizeAcceptsOneWideRecord(t *testing.T) {
	_, data := wideManifest(t, 2, 10_000)
	if err := CheckManifestDecodedSize(data, 32<<20); err != nil {
		t.Errorf("%d bytes: %v", len(data), err)
	}
}

func TestReadManifestsRefuseRecordFlood(t *testing.T) {
	const count = 2_000_000
	if _, err := ReadManifestList(avroFile(t, manifestListSchema(""), count, make([]byte, 3*count), 1)); !errors.Is(err, errManifestTooLarge) {
		t.Errorf("ReadManifestList: %v", err)
	}
	mf := iceberg.NewManifestBuilder(1, "m.avro", 1, 0, 1).Build()
	if _, err := ReadManifest(mf, avroFile(t, manifestEntrySchema(""), count, make([]byte, count), 1), false, nil, nil); !errors.Is(err, errManifestTooLarge) {
		t.Errorf("ReadManifest: %v", err)
	}
}
