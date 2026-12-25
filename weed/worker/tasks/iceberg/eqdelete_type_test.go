package iceberg

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"path"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/apache/iceberg-go"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/parquet-go/parquet-go"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// An equality delete names rows by value, whatever Parquet type each file
// stores the value in. The two differ once a column's type is widened (the
// files written before keep the narrower type), and between writers that store
// one decimal differently. A delete compaction does not match is lost for
// good: its rows go into the merged file, whose sequence number is above the
// delete's.

// storedAs is how one file stores the key column.
type storedAs struct {
	node  parquet.Node
	value func(v any) parquet.Value
}

var (
	storedInt32  = storedAs{parquet.Leaf(parquet.Int32Type), func(v any) parquet.Value { return parquet.Int32Value(int32(v.(int64))) }}
	storedInt64  = storedAs{parquet.Leaf(parquet.Int64Type), func(v any) parquet.Value { return parquet.Int64Value(v.(int64)) }}
	storedFloat  = storedAs{parquet.Leaf(parquet.FloatType), func(v any) parquet.Value { return parquet.FloatValue(float32(v.(float64))) }}
	storedDate   = storedAs{parquet.Date(), storedInt32.value}
	storedMicros = storedAs{parquet.TimestampAdjusted(parquet.Microsecond, false), storedInt64.value}
	storedNanos  = storedAs{parquet.TimestampAdjusted(parquet.Nanosecond, false), storedInt64.value}
	storedDouble = storedAs{parquet.Leaf(parquet.DoubleType), func(v any) parquet.Value { return parquet.DoubleValue(v.(float64)) }}
)

// decimals are named by their unscaled value, an int64 or a *big.Int, at scale 2
func decimalInt32(precision int) storedAs {
	return storedAs{parquet.Decimal(2, precision, parquet.Int32Type), storedInt32.value}
}

func decimalInt64(precision int) storedAs {
	return storedAs{parquet.Decimal(2, precision, parquet.Int64Type), storedInt64.value}
}

func decimalFixed(precision, width int) storedAs {
	return storedAs{parquet.Decimal(2, precision, parquet.FixedLenByteArrayType(width)), func(v any) parquet.Value {
		return parquet.FixedLenByteArrayValue(twosComplement(v, width))
	}}
}

func decimalBinary(precision int) storedAs {
	return storedAs{parquet.Decimal(2, precision, parquet.ByteArrayType), func(v any) parquet.Value {
		return parquet.ByteArrayValue(twosComplement(v, 0))
	}}
}

// twosComplement is big-endian, in as few bytes as the value takes if width is 0.
func twosComplement(v any, width int) []byte {
	n, ok := v.(*big.Int)
	if !ok {
		n = big.NewInt(v.(int64))
	}
	if width == 0 {
		width = n.BitLen()/8 + 1
	}
	if n.Sign() < 0 {
		n = new(big.Int).Add(n, new(big.Int).Lsh(big.NewInt(1), uint(8*width)))
	}
	return n.FillBytes(make([]byte, width))
}

func longKeys(values ...int64) []any {
	var out []any
	for _, v := range values {
		out = append(out, v)
	}
	return out
}

type eqTypeCase struct {
	name          string
	before, after iceberg.Type // the key column's type when the data files were written, and now
	data, delete  storedAs
	rows          []any // the data files' keys, half in each file; nil is null
	deleted       []any // the keys the equality delete names
	gone          []int // the rows, by index, that the deletes remove
	later         []eqTypeCommit
	newestFirst   bool // how the writer lists the manifests
}

// eqTypeCommit is one file committed after the delete: more rows, numbered on
// from the ones before, or another equality delete.
type eqTypeCommit struct {
	deletes bool
	as      storedAs
	keys    []any
}

const (
	eqTypeKeyField  = 1
	eqTypeNameField = 2
)

var eqTypeSetup = tableSetup{BucketName: "test-bucket", Namespace: "ns", TableName: "tbl"}

func eqTypeRowName(i int) string { return fmt.Sprintf("row %d", i) }

func eqTypeParquet(t *testing.T, as storedAs, keys []any, names []string) []byte {
	t.Helper()
	columns := parquet.Group{"key": parquet.FieldID(parquet.Optional(as.node), eqTypeKeyField)}
	if names != nil {
		columns["name"] = parquet.FieldID(parquet.String(), eqTypeNameField)
	}
	var buf bytes.Buffer
	w := parquet.NewWriter(&buf, parquet.NewSchema("table", columns))
	for i, key := range keys {
		row := parquet.Row{parquet.NullValue().Level(0, 0, 0)}
		if key != nil {
			row[0] = as.value(key).Level(0, 1, 0)
		}
		if names != nil {
			row = append(row, parquet.ByteArrayValue([]byte(names[i])).Level(0, 0, 1))
		}
		if _, err := w.WriteRows([]parquet.Row{row}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// populateEqTypeTable commits two data files, changes the key column's type,
// and commits an equality delete and what comes later.
func populateEqTypeTable(t *testing.T, fs *fakeFilerServer, tc eqTypeCase, eqFields []int, version int, order table.SortOrder) {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	setup, spec := eqTypeSetup, *iceberg.UnpartitionedSpec
	bucketPath := path.Join(s3tables.TablesPath, setup.BucketName)
	put := func(dir, name string, content []byte) {
		fs.putEntry(path.Join(bucketPath, setup.dataPath(), dir), name, &filer_pb.Entry{Name: name, Content: content,
			Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Unix(), FileSize: uint64(len(content))}})
	}
	schemaOf := func(id int, key iceberg.Type) *iceberg.Schema {
		return iceberg.NewSchema(id,
			iceberg.NestedField{ID: eqTypeKeyField, Name: "key", Type: key},
			iceberg.NestedField{ID: eqTypeNameField, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: true})
	}

	location := "s3://" + setup.BucketName + "/" + setup.dataPath()
	meta, err := table.NewMetadata(schemaOf(0, tc.before), &spec, order, location, iceberg.Properties{"format-version": fmt.Sprint(version)})
	must(err)
	builder, err := table.MetadataBuilderFromBase(meta, location)
	must(err)

	// as a writer commits: the new manifest is listed with the ones so far
	var listed []iceberg.ManifestFile
	var parent *int64
	commit := func(seq int64, manifest iceberg.ManifestFile) {
		t.Helper()
		snapshot := table.Snapshot{SnapshotID: seq, ParentSnapshotID: parent, SequenceNumber: seq, TimestampMs: time.Now().UnixMilli() - 10_000 + seq,
			ManifestList: setup.fileRef("metadata", fmt.Sprintf("snap-%d.avro", seq))}
		firstRowID := rowLineageFirstRowID(meta)
		manifests := append(listed, manifest)
		if tc.newestFirst {
			manifests = append([]iceberg.ManifestFile{manifest}, listed...)
		}
		var list bytes.Buffer
		addedRows, err := writeManifestList(version, &list, seq, parent, &seq, firstRowID, manifests)
		must(err)
		put("metadata", fmt.Sprintf("snap-%d.avro", seq), list.Bytes())
		setRowLineage(&snapshot, version, firstRowID, addedRows)
		must(builder.AddSnapshot(&snapshot))
		must(builder.SetSnapshotRef(table.MainBranch, seq, table.BranchRef))
		meta, err = builder.Build()
		must(err)
		listed, err = s3tables.ReadManifestList(list.Bytes())
		must(err)
		parent = &seq
	}
	entry := func(seq int64, content iceberg.ManifestEntryContent, name string, file []byte, rows int) iceberg.ManifestEntry {
		t.Helper()
		put("data", name, file)
		df, err := iceberg.NewDataFileBuilder(spec, content, setup.fileRef("data", name), iceberg.ParquetFile, map[int]any{}, nil, nil, int64(rows), int64(len(file)))
		must(err)
		if content == iceberg.EntryContentEqDeletes {
			df.EqualityFieldIDs(eqFields)
		}
		return iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &seq, nil, nil, df.Build())
	}
	commitData := func(seq int64, entries ...iceberg.ManifestEntry) {
		t.Helper()
		name := fmt.Sprintf("data-%d.avro", seq)
		var manifest bytes.Buffer
		written, err := iceberg.WriteManifest(setup.fileRef("metadata", name), &manifest, version, spec, meta.CurrentSchema(), seq, entries)
		must(err)
		put("metadata", name, manifest.Bytes())
		commit(seq, written)
	}
	commitDelete := func(seq int64, entry iceberg.ManifestEntry) {
		t.Helper()
		name := fmt.Sprintf("delete-%d.avro", seq)
		written, content := writeDeleteManifestForTest(t, setup.fileRef("metadata", name), version, spec, meta.CurrentSchema(), seq, []iceberg.ManifestEntry{entry})
		put("metadata", name, content)
		commit(seq, written)
	}

	var data []iceberg.ManifestEntry
	half := len(tc.rows) / 2
	for i, span := range [][2]int{{0, half}, {half, len(tc.rows)}} {
		var names []string
		for row := span[0]; row < span[1]; row++ {
			names = append(names, eqTypeRowName(row))
		}
		data = append(data, entry(1, iceberg.EntryContentData, fmt.Sprintf("d%d.parquet", i), eqTypeParquet(t, tc.data, tc.rows[span[0]:span[1]], names), len(names)))
	}
	commitData(1, data...)

	if !tc.after.Equals(tc.before) {
		must(builder.AddSchema(schemaOf(1, tc.after)))
		must(builder.SetCurrentSchemaID(-1))
		meta, err = builder.Build()
		must(err)
	}

	var names []string
	if slices.Contains(eqFields, eqTypeNameField) {
		for _, row := range tc.gone {
			names = append(names, eqTypeRowName(row))
		}
	}
	commitDelete(2, entry(2, iceberg.EntryContentEqDeletes, "eq.parquet", eqTypeParquet(t, tc.delete, tc.deleted, names), len(tc.deleted)))

	rows := len(tc.rows)
	for i, later := range tc.later {
		seq, name := int64(3+i), fmt.Sprintf("later%d.parquet", i)
		if later.deletes {
			commitDelete(seq, entry(seq, iceberg.EntryContentEqDeletes, name, eqTypeParquet(t, later.as, later.keys, nil), len(later.keys)))
			continue
		}
		var names []string
		for range later.keys {
			names = append(names, eqTypeRowName(rows))
			rows++
		}
		commitData(seq, entry(seq, iceberg.EntryContentData, name, eqTypeParquet(t, later.as, later.keys, names), len(names)))
	}

	full, err := json.Marshal(meta)
	must(err)
	xattr, err := json.Marshal(map[string]any{"metadataVersion": 1, "metadataLocation": setup.fileRef("metadata", "v1.metadata.json"),
		"metadata": map[string]any{"fullMetadata": json.RawMessage(full)}})
	must(err)
	fs.putEntry(s3tables.TablesPath, setup.BucketName, &filer_pb.Entry{Name: setup.BucketName, IsDirectory: true,
		Extended: map[string][]byte{s3tables.ExtendedKeyTableBucket: []byte("true")}})
	fs.putEntry(bucketPath, setup.Namespace, &filer_pb.Entry{Name: setup.Namespace, IsDirectory: true})
	fs.putEntry(path.Join(bucketPath, setup.Namespace), setup.TableName, &filer_pb.Entry{Name: setup.TableName, IsDirectory: true,
		Extended: map[string][]byte{s3tables.ExtendedKeyMetadata: xattr}})
}

// eqTypeIO opens the table's files for iceberg-go.
type eqTypeIO struct{ client filer_pb.SeaweedFilerClient }

func (f eqTypeIO) Open(ctx context.Context, name string) (icebergio.File, error) {
	content, err := loadFileByIcebergPath(ctx, f.client, eqTypeSetup.BucketName, eqTypeSetup.dataPath(), name)
	if err != nil {
		return nil, err
	}
	file, err := fstest.MapFS{"file": {Data: content}}.Open("file")
	if err != nil {
		return nil, err
	}
	return file.(icebergio.File), nil
}

func (eqTypeIO) Remove(context.Context, string) error { return errors.ErrUnsupported }

// readEqTypeTable names the rows iceberg-go's own reader sees in the table.
func readEqTypeTable(t *testing.T, client filer_pb.SeaweedFilerClient) []string {
	t.Helper()
	state, err := loadCurrentMetadata(t.Context(), client, eqTypeSetup.BucketName, eqTypeSetup.tablePath())
	if err != nil {
		t.Fatal(err)
	}
	files := func(context.Context) (icebergio.IO, error) { return eqTypeIO{client}, nil }
	rows, err := table.New(table.Identifier{"ns", "tbl"}, state.Metadata, state.MetadataFileName, files, nil).
		Scan(table.WithSelectedFields("name")).ToArrowTable(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Release()
	var seen []string
	for _, chunk := range rows.Column(0).Data().Chunks() {
		for i := range chunk.Len() {
			seen = append(seen, chunk.ValueStr(i))
		}
	}
	slices.Sort(seen)
	return seen
}

// checkEqTypeCompaction compacts the table and requires a reader to see the
// same rows before and after.
func checkEqTypeCompaction(t *testing.T, tc eqTypeCase, eqFields []int, version int, strategy string) (*fakeFilerServer, filer_pb.SeaweedFilerClient) {
	t.Helper()
	fs, client := startFakeFiler(t)
	order := table.UnsortedSortOrder
	if strategy == "sort" {
		var err error
		if order, err = table.NewSortOrder(1, []table.SortField{{SourceIDs: []int{eqTypeNameField}, Transform: iceberg.IdentityTransform{}, Direction: table.SortASC, NullOrder: table.NullsFirst}}); err != nil {
			t.Fatal(err)
		}
	}
	populateEqTypeTable(t, fs, tc, eqFields, version, order)
	rows, files, merged := len(tc.rows), 2, 1
	for _, later := range tc.later {
		if !later.deletes {
			rows, files = rows+len(later.keys), files+1
		}
	}
	var want []string
	for i := range rows {
		if !slices.Contains(tc.gone, i) {
			want = append(want, eqTypeRowName(i))
		}
	}
	if len(want) == 0 {
		merged = 0
	}
	if got := readEqTypeTable(t, client); !slices.Equal(got, want) {
		t.Fatalf("precondition: a reader sees %q before compaction, want %q", got, want)
	}

	config := Config{TargetFileSizeBytes: 256 * 1024 * 1024, MinInputFiles: 2, MaxCommitRetries: 3, ApplyDeletes: true,
		RewriteStrategy: strategy, SortBufferRows: minSortBufferRows}
	result, _, err := NewHandler(nil).compactDataFiles(t.Context(), client, eqTypeSetup.BucketName, eqTypeSetup.tablePath(), config, nil)
	if err != nil {
		t.Fatalf("compactDataFiles: %v", err)
	}
	if !strings.Contains(result, fmt.Sprintf("compacted %d files into %d ", files, merged)) || strings.Contains(result, "using sort") != (strategy == "sort") {
		t.Fatalf("result %q, want %d files compacted into %d by %s", result, files, merged, strategy)
	}
	if got := readEqTypeTable(t, client); !slices.Equal(got, want) {
		t.Errorf("a reader sees %q after compaction, want %q", got, want)
	}
	return fs, client
}

var intToLong = eqTypeCase{name: "int to long", before: iceberg.PrimitiveTypes.Int32, after: iceberg.PrimitiveTypes.Int64, data: storedInt32, delete: storedInt64,
	rows: longKeys(1, 2, -7, 40), deleted: longKeys(1, -7), gone: []int{0, 2}}

// Rows deleted before compaction stay deleted after it, though the delete
// stores their key in another Parquet type than the data files do.
func TestCompactionAppliesEqualityDeletesStoredInAnotherType(t *testing.T) {
	skipIfEqualityDeleteAvroUnsupported(t)
	long, decimal := iceberg.PrimitiveTypes.Int64, func(precision int) iceberg.Type { return iceberg.MustDecimalTypeOf(precision, 2) }
	prices, deletedPrices := longKeys(105, 250, -199, 0), longKeys(105, -199)
	huge := new(big.Int).Exp(big.NewInt(10), big.NewInt(30), nil)
	negative, low64 := new(big.Int).Neg(huge), new(big.Int).SetUint64(huge.Uint64())
	nan := float64(float32(math.NaN())) // the NaN writers store: iceberg-go's reader compares the bits
	for _, tc := range []eqTypeCase{
		intToLong,
		// 0.1 has no exact float: the delete names the double the float widens to
		{name: "float to double", before: iceberg.PrimitiveTypes.Float32, after: iceberg.PrimitiveTypes.Float64, data: storedFloat, delete: storedDouble,
			rows: []any{0.1, 0.25, -2.5, 3.0}, deleted: []any{float64(float32(0.1)), -2.5}, gone: []int{0, 2}},
		{name: "NaN and infinity", before: iceberg.PrimitiveTypes.Float32, after: iceberg.PrimitiveTypes.Float64, data: storedFloat, delete: storedDouble,
			rows: []any{nan, math.Inf(1), math.Inf(-1), 3.0}, deleted: []any{nan, math.Inf(1)}, gone: []int{0, 1}},
		{name: "decimal INT32 to INT64", before: decimal(9), after: decimal(18), data: decimalInt32(9), delete: decimalInt64(18),
			rows: prices, deleted: deletedPrices, gone: []int{0, 2}},
		{name: "decimal INT64 to FIXED", before: decimal(18), after: decimal(38), data: decimalInt64(18), delete: decimalFixed(38, 16),
			rows: prices, deleted: deletedPrices, gone: []int{0, 2}},
		{name: "decimal to a longer FIXED", before: decimal(10), after: decimal(20), data: decimalFixed(10, 5), delete: decimalFixed(20, 9),
			rows: prices, deleted: deletedPrices, gone: []int{0, 2}},
		// no type change: Spark stores a small decimal as an integer, pyarrow as FIXED
		{name: "one decimal by two writers", before: decimal(10), after: decimal(10), data: decimalInt64(10), delete: decimalFixed(10, 5),
			rows: prices, deleted: deletedPrices, gone: []int{0, 2}},
		{name: "decimal as BYTE_ARRAY", before: decimal(10), after: decimal(10), data: decimalBinary(10), delete: decimalFixed(10, 5),
			rows: prices, deleted: deletedPrices, gone: []int{0, 2}},
		// the second row shares the first one's low 64 bits
		{name: "decimal beyond 64 bits", before: decimal(32), after: decimal(38), data: decimalFixed(32, 14), delete: decimalFixed(38, 16),
			rows: []any{huge, low64, negative, int64(1)}, deleted: []any{huge, negative}, gone: []int{0, 2}},
		// a writer that loaded the table before the change
		{name: "delete in the narrower type", before: long, after: long, data: storedInt64, delete: storedInt32,
			rows: longKeys(1, 2, -7, 1<<40), deleted: longKeys(1, -7), gone: []int{0, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkEqTypeCompaction(t, tc, []int{eqTypeKeyField}, 2, "binpack")
		})
	}
	t.Run("two delete columns", func(t *testing.T) {
		checkEqTypeCompaction(t, intToLong, []int{eqTypeKeyField, eqTypeNameField}, 2, "binpack")
	})
}

// Only a v3 table may turn a date into a timestamp.
func TestCompactionAppliesEqualityDeletesOfADateTurnedTimestamp(t *testing.T) {
	skipIfEqualityDeleteAvroUnsupported(t)
	for _, to := range []struct {
		typ iceberg.Type
		as  storedAs
		day int64
	}{
		{iceberg.PrimitiveTypes.Timestamp, storedMicros, 24 * time.Hour.Microseconds()},
		{iceberg.PrimitiveTypes.TimestampNs, storedNanos, 24 * time.Hour.Nanoseconds()},
	} {
		t.Run(to.typ.String(), func(t *testing.T) {
			checkEqTypeCompaction(t, eqTypeCase{before: iceberg.PrimitiveTypes.Date, after: to.typ, data: storedDate, delete: to.as,
				rows: longKeys(20_000, 20_001, -7, 40), deleted: longKeys(20_000*to.day, -7*to.day, 40), gone: []int{0, 2}}, []int{eqTypeKeyField}, 3, "binpack")
		})
	}
}

// A date reaches further than a timestamp. One beyond the timestamp's range
// equals no timestamp, and still equals itself.
func TestEqualityKeyOfADateBeyondTheTimestampRange(t *testing.T) {
	const day = int64(24 * time.Hour)
	for _, tc := range []struct {
		typ       iceberg.Type
		timestamp storedAs
		perDay    int64
		last      int64 // the last date in range
	}{
		{iceberg.PrimitiveTypes.TimestampNs, storedNanos, day, 106_751},
		{iceberg.PrimitiveTypes.Timestamp, storedMicros, day / 1000, 106_751_991},
	} {
		key := func(as storedAs, v int64) string {
			return buildEqualityKey(parquet.Row{as.value(v)}, []int{0}, []iceberg.Type{tc.typ})
		}
		for _, days := range []int64{tc.last, -tc.last} {
			if key(storedDate, days) != key(tc.timestamp, days*tc.perDay) {
				t.Errorf("%s: date %d does not match its own timestamp", tc.typ, days)
			}
		}
		for _, days := range []int64{tc.last + 1, -tc.last - 1, math.MaxInt32, math.MinInt32} {
			for _, timestamp := range []int64{days * tc.perDay, days} { // wrapped, and the bare number
				if key(storedDate, days) == key(tc.timestamp, timestamp) {
					t.Errorf("%s: date %d matches the timestamp %d", tc.typ, days, timestamp)
				}
			}
			next := days + 1
			if days > 0 {
				next = days - 1
			}
			if key(storedDate, days) == key(storedDate, next) {
				t.Errorf("%s: date %d matches the date %d", tc.typ, days, next)
			}
		}
	}
}

// The sorted merge and the row-lineage merge of a v3 table read the deletes too.
func TestEveryMergeAppliesEqualityDeletesStoredInAnotherType(t *testing.T) {
	skipIfEqualityDeleteAvroUnsupported(t)
	for _, merge := range []struct {
		version  int
		strategy string
	}{{2, "sort"}, {3, "binpack"}, {3, "sort"}} {
		t.Run(fmt.Sprintf("v%d %s", merge.version, merge.strategy), func(t *testing.T) {
			checkEqTypeCompaction(t, intToLong, []int{eqTypeKeyField}, merge.version, merge.strategy)
		})
	}
}

// Keys that differ in value stay apart, however alike they look in the two
// types: matching them would delete live rows.
func TestCompactionKeepsRowsOfUnequalKeysStoredInAnotherType(t *testing.T) {
	skipIfEqualityDeleteAvroUnsupported(t)
	for _, tc := range []eqTypeCase{
		{name: "one type", before: iceberg.PrimitiveTypes.Int32, after: iceberg.PrimitiveTypes.Int32, data: storedInt32, delete: storedInt32,
			rows: longKeys(1, 2, -7, 40), deleted: longKeys(1, -7), gone: []int{0, 2}},
		// a null key equals a null, and no value
		{name: "null", before: iceberg.PrimitiveTypes.Int32, after: iceberg.PrimitiveTypes.Int64, data: storedInt32, delete: storedInt64,
			rows: []any{int64(0), nil, int64(1), nil}, deleted: []any{nil}, gone: []int{1, 3}},
		// 1 and -1 once cut to 32 bits
		{name: "long above int", before: iceberg.PrimitiveTypes.Int32, after: iceberg.PrimitiveTypes.Int64, data: storedInt32, delete: storedInt64,
			rows: longKeys(1, 2, -1, 40), deleted: longKeys(1<<32+1, 1<<32-1)},
		// the float 0.1 widens to 0.10000000149011612, yet both print as 0.1
		{name: "double beside float", before: iceberg.PrimitiveTypes.Float32, after: iceberg.PrimitiveTypes.Float64, data: storedFloat, delete: storedDouble,
			rows: []any{0.1, 0.25, 0.3, 3.0}, deleted: []any{0.1, 0.3}},
		{name: "zero of the other sign", before: iceberg.PrimitiveTypes.Float32, after: iceberg.PrimitiveTypes.Float64, data: storedFloat, delete: storedDouble,
			rows: []any{0.0, math.Copysign(0, -1), 1.0, 2.0}, deleted: []any{math.Copysign(0, -1)}, gone: []int{1}},
		// -0.01 in 5 bytes is the low 5 bytes of this one
		{name: "decimal of the other sign", before: iceberg.MustDecimalTypeOf(10, 2), after: iceberg.MustDecimalTypeOf(20, 2), data: decimalFixed(10, 5), delete: decimalFixed(20, 9),
			rows: longKeys(-1, 2, 3, 4), deleted: longKeys(1<<40 - 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkEqTypeCompaction(t, tc, []int{eqTypeKeyField}, 2, "binpack")
		})
	}
}

// A key is deleted up to the latest delete that names it, in whatever type and
// order the deletes are read, and a row written after that one is live.
func TestCompactionOrdersEqualityDeletesStoredInAnotherType(t *testing.T) {
	skipIfEqualityDeleteAvroUnsupported(t)
	again := eqTypeCommit{as: storedInt32, keys: longKeys(1, 5)}
	for _, tc := range []struct {
		name  string
		first storedAs // the delete before the key is written again
		later []eqTypeCommit
		gone  []int
	}{
		{"deleted again", storedInt32, []eqTypeCommit{again, {deletes: true, as: storedInt64, keys: longKeys(1)}}, []int{0, 2, 4}},
		{"written again", storedInt64, []eqTypeCommit{again}, []int{0, 2}},
	} {
		for _, newestFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, newest manifest first %v", tc.name, newestFirst), func(t *testing.T) {
				c := intToLong
				c.delete, c.later, c.gone, c.newestFirst = tc.first, tc.later, tc.gone, newestFirst
				checkEqTypeCompaction(t, c, []int{eqTypeKeyField}, 2, "binpack")
			})
		}
	}
}

// Files whose every row is deleted leave the table with the deletes, and no
// empty file takes their place.
func TestCompactionDropsFilesWhoseRowsAreAllDeleted(t *testing.T) {
	skipIfEqualityDeleteAvroUnsupported(t)
	tc := intToLong
	tc.deleted, tc.gone = tc.rows, []int{0, 1, 2, 3}
	for _, version := range []int{2, 3} {
		for _, strategy := range []string{"binpack", "sort"} {
			t.Run(fmt.Sprintf("v%d %s", version, strategy), func(t *testing.T) {
				fs, client := checkEqTypeCompaction(t, tc, []int{eqTypeKeyField}, version, strategy)
				if data, deletes := liveFiles(t, client, eqTypeSetup); len(data) != 0 || len(deletes) != 0 {
					t.Errorf("%d data files and %d deletes are left, want none", len(data), len(deletes))
				}
				for _, file := range fs.listDir(path.Join(s3tables.TablesPath, eqTypeSetup.BucketName, eqTypeSetup.dataPath(), "data")) {
					if strings.HasPrefix(file.Name, "compact-") {
						t.Errorf("%s was written for no rows", file.Name)
					}
				}
			})
		}
	}
}
