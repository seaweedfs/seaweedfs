package iceberg

import (
	"bytes"
	"encoding/json"
	"fmt"
	"path"
	"reflect"
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/iceberg-go"
	"github.com/google/uuid"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowchannel"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowingest"
	"github.com/twmb/avro"
	"github.com/twmb/avro/ocf"
)

func decimalType(t *testing.T, precision, scale int) iceberg.Type {
	t.Helper()
	typ, err := iceberg.DecimalTypeOf(precision, scale)
	if err != nil {
		t.Fatal(err)
	}
	return typ
}

func fixedType(t *testing.T, length int) iceberg.Type {
	t.Helper()
	typ, err := iceberg.FixedTypeOf(length)
	if err != nil {
		t.Fatal(err)
	}
	return typ
}

// requireInlineTypes checks that no partition field of a manifest refers to the
// type of another one, which PyIceberg does not read, and returns their names.
func requireInlineTypes(t *testing.T, manifest []byte) []string {
	t.Helper()
	reader, err := ocf.NewReader(bytes.NewReader(manifest))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	var schema map[string]any
	if err := json.Unmarshal(reader.Metadata()["avro.schema"], &schema); err != nil {
		t.Fatal(err)
	}
	var names, types []string
	for _, f := range avroFieldType(avroFieldType(schema, "data_file"), "partition")["fields"].([]any) {
		field := f.(map[string]any)
		names = append(names, field["name"].(string))
		switch typ := field["type"].([]any)[1].(type) {
		case string:
			if !slices.Contains([]string{"int", "long", "string", "bytes"}, typ) {
				t.Errorf("partition field %v refers to the type %q", field["name"], typ)
			}
		case map[string]any:
			if name, named := typ["name"].(string); named {
				if slices.Contains(types, name) {
					t.Errorf("two partition fields define the type %q", name)
				}
				types = append(types, name)
			}
		}
	}
	return names
}

func TestWriteManifestWithFixedPartitionFields(t *testing.T) {
	dec := func(unscaled int64, scale int) iceberg.DecimalLiteral {
		return iceberg.DecimalLiteral{Val: decimal128.FromI64(unscaled), Scale: scale}
	}
	u1, u2 := uuid.MustParse("00112233-4455-6677-8899-aabbccddeeff"), uuid.MustParse("ffffffff-4455-6677-8899-aabbccddeeff")
	long := iceberg.PrimitiveTypes.Int64
	fieldID := func(i int) int { return 1000 + i*1000000 }
	for _, tc := range []struct {
		name  string
		types []iceberg.Type
		files [2][]any // the partition of each file
	}{
		{"two uuids", []iceberg.Type{iceberg.PrimitiveTypes.UUID, iceberg.PrimitiveTypes.UUID}, [2][]any{{u1, u2}, {u2, nil}}},
		{"two fixed of one length", []iceberg.Type{fixedType(t, 3), fixedType(t, 3)}, [2][]any{{[]byte("abc"), []byte("xyz")}, {nil, []byte("abc")}}},
		{"two decimals", []iceberg.Type{decimalType(t, 9, 2), decimalType(t, 9, 2)}, [2][]any{{dec(-5, 2), dec(123, 2)}, {dec(70000, 2), dec(-1, 2)}}},
		{"two decimals of other scales", []iceberg.Type{decimalType(t, 9, 2), decimalType(t, 9, 4)}, [2][]any{{dec(-5, 2), dec(123, 4)}, {nil, nil}}},
		{"two decimals of other sizes", []iceberg.Type{decimalType(t, 30, 2), decimalType(t, 9, 4)}, [2][]any{{dec(-5, 2), dec(123, 4)}, {dec(6, 2), dec(-7, 4)}}},
		{"some of each", []iceberg.Type{long, decimalType(t, 9, 2), iceberg.PrimitiveTypes.UUID, decimalType(t, 9, 2), long, iceberg.PrimitiveTypes.UUID, decimalType(t, 9, 2)},
			[2][]any{{int64(1), dec(2, 2), u1, dec(3, 2), int64(4), u2, dec(5, 2)}, {int64(6), dec(7, 2), u2, nil, nil, u1, dec(-8, 2)}}},
		{"one of each", []iceberg.Type{decimalType(t, 9, 2), iceberg.PrimitiveTypes.UUID}, [2][]any{{dec(1, 2), u1}, {dec(2, 2), u2}}},
	} {
		var columns []iceberg.NestedField
		var partitioned []iceberg.PartitionField
		var names []string
		for i, typ := range tc.types {
			name := fmt.Sprintf("p%d", i)
			names = append(names, name)
			columns = append(columns, iceberg.NestedField{ID: i + 1, Name: name, Type: typ})
			partitioned = append(partitioned, iceberg.PartitionField{SourceIDs: []int{i + 1}, FieldID: fieldID(i), Name: name, Transform: iceberg.IdentityTransform{}})
		}
		schema, spec := iceberg.NewSchema(0, columns...), iceberg.NewPartitionSpecID(3, partitioned...)
		for version := 1; version <= 3; version++ {
			for _, content := range []iceberg.ManifestContent{iceberg.ManifestContentData, iceberg.ManifestContentDeletes} {
				if version == 1 && content == iceberg.ManifestContentDeletes {
					continue
				}
				t.Run(fmt.Sprintf("%s/v%d/%s", tc.name, version, content), func(t *testing.T) {
					fileContent := iceberg.EntryContentData
					if content == iceberg.ManifestContentDeletes {
						fileContent = iceberg.EntryContentPosDeletes
					}
					snapshotID, older, seq := int64(7), int64(6), int64(5)
					var entries []iceberg.ManifestEntry
					var want []map[int]any
					for i, values := range tc.files {
						partition := make(map[int]any)
						for j, v := range values {
							partition[fieldID(j)] = v
						}
						want = append(want, partition)
						df, err := iceberg.NewDataFileBuilder(spec, fileContent, fmt.Sprintf("s3://b/t/data/%d.parquet", i), iceberg.ParquetFile, partition, nil, nil, int64(10+i), 100)
						if err != nil {
							t.Fatal(err)
						}
						df.ColumnSizes(map[int]int64{1: 42})
						if i == 0 {
							entries = append(entries, iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, nil, nil, df.Build()))
						} else {
							entries = append(entries, iceberg.NewManifestEntry(iceberg.EntryStatusEXISTING, &older, &seq, &seq, df.Build()))
						}
					}

					// twice: what was read from a manifest is written like what was built
					for range 2 {
						mf, data, err := writeManifestWithContent("s3://b/t/metadata/m.avro", version, spec, schema, snapshotID, entries, content)
						if err != nil {
							t.Fatal(err)
						}
						if got := requireInlineTypes(t, data); !slices.Equal(got, names) {
							t.Errorf("partition fields %v, want %v", got, names)
						}
						if mf.Length() != int64(len(data)) || mf.PartitionSpecID() != 3 || mf.SnapshotID() != snapshotID || mf.ManifestContent() != content ||
							mf.AddedDataFiles() != 1 || mf.ExistingDataFiles() != 1 || mf.DeletedDataFiles() != 0 || mf.AddedRows() != 10 || mf.ExistingRows() != 11 || version > 1 && mf.MinSequenceNumber() != seq {
							t.Errorf("manifest file %+v of %d bytes", mf, len(data))
						}
						for i, summary := range mf.Partitions() {
							one, _, err := writeManifestWithContent("s3://b/t/metadata/one.avro", version, iceberg.NewPartitionSpecID(3, spec.Field(i)), schema, snapshotID, entries, content)
							if err != nil {
								t.Fatal(err)
							}
							if !reflect.DeepEqual(summary, one.Partitions()[0]) {
								t.Errorf("summary of %s is %+v, want %+v", names[i], summary, one.Partitions()[0])
							}
						}
						if entries, err = s3tables.ReadManifest(mf, data, false, map[int]iceberg.PartitionSpec{3: spec}, schema); err != nil {
							t.Fatal(err)
						}
						for i, entry := range entries {
							df := entry.DataFile()
							if got := df.Partition(); !reflect.DeepEqual(got, want[i]) {
								t.Errorf("partition of file %d is %v, want %v", i, got, want[i])
							}
							if df.Count() != int64(10+i) || df.ColumnSizes()[1] != 42 {
								t.Errorf("file %d has %d rows and column sizes %v", i, df.Count(), df.ColumnSizes())
							}
						}
						if entries[1].Status() != iceberg.EntryStatusEXISTING || entries[1].SnapshotID() != older || version > 1 && entries[1].DataSequenceNumber() != seq {
							t.Errorf("existing entry is %v", entries[1])
						}
						// its sequence number is the commit's, which this manifest does not have
						entries[0] = iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, nil, nil, entries[0].DataFile())
					}
				})
			}
		}
	}
}

// A table partitioned by two uuids, or two decimals, takes rows and is
// maintained, and every engine can read the manifests. Those maintenance reads
// are like the ones of another engine, which refer to one type twice.
func TestFixedPartitionFieldsAreIngestedAndMaintained(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  iceberg.Type
		a, b [2]string
	}{
		{"uuid", iceberg.PrimitiveTypes.UUID,
			[2]string{"00112233-4455-6677-8899-aabbccddeeff", "ffffffff-4455-6677-8899-aabbccddeeff"}, [2]string{"10112233-4455-6677-8899-aabbccddeeff", "20112233-4455-6677-8899-aabbccddeeff"}},
		{"decimal", decimalType(t, 9, 2), [2]string{"-0.05", "1.23"}, [2]string{"7.00", "700.01"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
				iceberg.NestedField{ID: 2, Name: "a", Type: tc.typ}, iceberg.NestedField{ID: 3, Name: "b", Type: tc.typ})
			spec := iceberg.NewPartitionSpecID(0,
				iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "a", Transform: iceberg.IdentityTransform{}},
				iceberg.PartitionField{SourceIDs: []int{3}, FieldID: 1001, Name: "b", Transform: iceberg.IdentityTransform{}})
			f := newRowIngestFixtureWith(t, schema, spec, rowchannel.Limits{})
			v, err := rowingest.NewValidator(schema)
			if err != nil {
				t.Fatal(err)
			}
			setup := tableSetup{BucketName: riBucket, Namespace: "ns", TableName: "t"}
			requireTable := func(step string, wantManifests, wantFiles int) {
				t.Helper()
				ids, files := f.committed(t)
				manifests := currentManifests(t, f.fs.Client, setup)
				if !slices.Equal(ids, idRange(1, 4)) || len(manifests) != wantManifests || len(files) != wantFiles {
					t.Fatalf("%s: rows %v in %d manifests and %d files, want %d and %d", step, ids, len(manifests), len(files), wantManifests, wantFiles)
				}
				for _, df := range files {
					got := fmt.Sprintf("%v %v", df.Partition()[1000], df.Partition()[1001])
					for _, id := range f.fileIDs(t, f.metadata(t).DataPath, df.FilePath()) {
						if want := tc.a[id%2] + " " + tc.b[id%2]; got != want {
							t.Errorf("%s: row %d is in partition %s, want %s", step, id, got, want)
						}
					}
				}
				for _, mf := range manifests {
					requireInlineTypes(t, f.manifest(t, mf))
				}
			}

			for id := 1; id <= 4; id++ {
				b, err := v.Decode(rowingest.FormatJSON, []byte(fmt.Sprintf("{\"id\":%d,\"a\":%q,\"b\":%q}\n", id, tc.a[id%2], tc.b[id%2])))
				if err != nil {
					t.Fatal(err)
				}
				f.admitBatch(t, schema, spec, b)
				b.Release()
				f.mustRun(t)
			}
			f.requireCommitted(t, idRange(1, 4))
			requireTable("ingested", 4, 4)

			for _, mf := range currentManifests(t, f.fs.Client, setup) {
				if err := saveFilerFile(t.Context(), f.fs.Client, path.Join(riWarehouse, "metadata"), path.Base(mf.FilePath()), referToFirstType(t, f.manifest(t, mf))); err != nil {
					t.Fatal(err)
				}
			}
			h := NewHandler(nil)
			config := Config{TargetFileSizeBytes: 1 << 20, MinInputFiles: 2, MinManifestsToRewrite: 2, MaxCommitRetries: 3}
			if result, _, err := h.rewriteManifests(t.Context(), f.fs.Client, riBucket, riTablePath, config); err != nil {
				t.Fatal(result, err)
			}
			requireTable("manifests rewritten", 1, 4)
			if result, _, err := h.compactDataFiles(t.Context(), f.fs.Client, riBucket, riTablePath, config, nil); err != nil {
				t.Fatal(result, err)
			}
			requireTable("compacted", 1, 2)
		})
	}
}

func (f *rowIngestFixture) manifest(t *testing.T, mf iceberg.ManifestFile) []byte {
	t.Helper()
	data, err := loadFileByIcebergPath(t.Context(), f.fs.Client, riBucket, f.metadata(t).DataPath, mf.FilePath())
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// referToFirstType replaces the type of a manifest's second partition field by
// a reference to the type of the first one.
func referToFirstType(t *testing.T, manifest []byte) []byte {
	t.Helper()
	reader, err := ocf.NewReader(bytes.NewReader(manifest))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	meta := reader.Metadata()
	var schema map[string]any
	if err := json.Unmarshal(meta["avro.schema"], &schema); err != nil {
		t.Fatal(err)
	}
	fields := avroFieldType(avroFieldType(schema, "data_file"), "partition")["fields"].([]any)
	branches := func(i int) []any { return fields[i].(map[string]any)["type"].([]any) }
	branches(1)[1] = branches(0)[1].(map[string]any)["name"]
	schemaJSON, err := json.Marshal(schema)
	if err != nil {
		t.Fatal(err)
	}
	delete(meta, "avro.schema")
	delete(meta, "avro.codec")
	marker := [16]byte(manifest[len(manifest)-16:]) // ends the header, and every block
	var out bytes.Buffer
	if _, err := ocf.NewWriter(&out, avro.MustParse(`"null"`), ocf.WithSchema(string(schemaJSON)), ocf.WithMetadata(meta),
		ocf.WithCodec(ocf.DeflateCodec(-1)), ocf.WithSyncMarker(marker)); err != nil {
		t.Fatal(err)
	}
	_, blocks, _ := bytes.Cut(manifest, marker[:])
	return append(out.Bytes(), blocks...)
}
