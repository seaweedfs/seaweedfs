package iceberg

import (
	"bytes"
	"context"
	"testing"

	"github.com/twmb/avro"
	"github.com/twmb/avro/ocf"
)

// avroFile returns an avro file of schema with one block, which holds data and
// states count records.
func avroFile(t *testing.T, schema string, count int64, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	sync := [16]byte{1, 2, 3}
	_, err := ocf.NewWriter(&buf, avro.MustParse(`"null"`), ocf.WithSchema(schema), ocf.WithSyncMarker(sync))
	if err != nil {
		t.Fatal(err)
	}
	out, err := avro.MustParse(`"long"`).AppendEncode(buf.Bytes(), count)
	if err != nil {
		t.Fatal(err)
	}
	if out, err = avro.MustParse(`"bytes"`).AppendEncode(out, data); err != nil {
		t.Fatal(err)
	}
	return append(out, sync[:]...)
}

func TestRepairReadsSchemaNamesLikeOtherReaders(t *testing.T) {
	record := func(name, field string) string {
		return `{"type":"record","name":"` + name + `","fields":[` + field + `]}`
	}
	cases := []struct {
		name string
		list []byte
		ok   bool
	}{
		{"record in itself", avroFile(t, record("r", `{"name":"partitions","type":"r"}`), 1, []byte{0}), false},
		{"more records than bytes", avroFile(t, record("r", `{"name":"key_metadata","type":"null"}`), 2_000_000_000, []byte{0}), false},
		// A plain long field, whatever the record is called.
		{"record named like a logical type", avroFile(t, record("long.x", `{"name":"partitions","type":{"type":"long","logicalType":"x"}}`), 1, []byte{0}), true},
	}
	location := relTableLocation + "/metadata/list.avro"
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newFakeManifestStore()
			store.files[location] = tc.list
			_, changed, err := newManifestRepair(store, relTableLocation).repairManifestList(context.Background(), location)
			if changed != tc.ok || (err == nil) != tc.ok {
				t.Errorf("changed=%v err=%v, want repaired=%v", changed, err, tc.ok)
			}
		})
	}
}

// keepBlock is a codec that keeps the decoded bytes of the last block.
type keepBlock struct {
	ocf.Codec
	block *[]byte
}

func (c keepBlock) Decompress(src []byte) ([]byte, error) {
	block, err := c.Codec.Decompress(src)
	*c.block = block
	return block, err
}

func TestRepairKeepsLogicalTypeValues(t *testing.T) {
	schema := avro.MustParse(`{"type":"record","name":"manifest_entry","fields":[
		{"name":"status","type":"int"},
		{"name":"data_file","type":{"type":"record","name":"r2","fields":[
			{"name":"file_path","type":"string"},
			{"name":"partition","type":{"type":"record","name":"r102","fields":[
				{"name":"day","type":["null",{"type":"int","logicalType":"date"}]},
				{"name":"time","type":{"type":"long","logicalType":"time-micros"}},
				{"name":"ts","type":["null",{"type":"long","logicalType":"timestamp-micros"}]},
				{"name":"amount","type":["null",{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}]},
				{"name":"price","type":["null",{"type":"fixed","name":"f5","size":5,"logicalType":"decimal","precision":9,"scale":2}]},
				{"name":"id","type":["null",{"type":"fixed","name":"uuid_fixed","size":16,"logicalType":"uuid"}]}
			]}}
		]}}
	]}`, plainLogicalTypes()...)
	path := relTableLocation + "/data/a.parquet"
	// A decimal with a leading zero byte: not the shortest form of its value.
	data, err := schema.Encode(map[string]any{
		"status": int32(1),
		"data_file": map[string]any{
			"file_path": path,
			"partition": map[string]any{
				"day":    int32(20000),
				"time":   int64(-1),
				"ts":     int64(1_700_000_000_000_001),
				"amount": []byte{0, 0, 7},
				"price":  []byte{0, 0, 0, 1, 2},
				"id":     bytes.Repeat([]byte{0xfe}, 16),
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	partitionIDs := map[string]avroFieldIDs{"day": {id: 1000}, "time": {id: 1001}, "ts": {id: 1002}, "amount": {id: 1003}, "price": {id: 1004}, "id": {id: 1005}}
	repaired, changed, err := transcodeManifestAvro(avroFile(t, schema.String(), 1, data), manifestEntryFieldIDs(partitionIDs), nil, nil)
	if err != nil || !changed {
		t.Fatalf("changed=%v err=%v", changed, err)
	}
	var block []byte
	reader, err := ocf.NewReader(bytes.NewReader(repaired), ocf.WithCodec(keepBlock{ocf.DeflateCodec(-1), &block}))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	var entry any
	if err := reader.Decode(&entry); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(block, data) {
		t.Errorf("record was rewritten as %x, want %x", block, data)
	}
	day := reader.Schema().Root().Fields[1].Type.Fields[1].Type.Fields[0].Type.Branches[1]
	if day.LogicalType != "date" {
		t.Errorf("logical type of day = %q, want date", day.LogicalType)
	}
}
