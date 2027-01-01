package dash

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
)

func previewBytes(ctx context.Context, data []byte, want int) (*parquetPreviewRows, error) {
	return readParquetPreview(ctx, bytes.NewReader(data), int64(len(data)), want)
}

// The preview shows what reading whole rows gives, for every codec, page
// version and encoding.
func TestParquetPreviewMatchesRowReader(t *testing.T) {
	type item struct {
		Key  string  `parquet:"key,dict"`
		Nums []int64 `parquet:"nums,list"`
	}
	type record struct {
		ID      int64            `parquet:"id,delta"`
		Small   int32            `parquet:"small,delta"`
		Flag    bool             `parquet:"flag"`
		Plain   string           `parquet:"plain,plain"`
		Lengths string           `parquet:"lengths,delta"`
		Shared  string           `parquet:"shared"`
		Dict    *string          `parquet:"dict,dict,optional"`
		Score   float64          `parquet:"score,split"`
		UUID    [16]byte         `parquet:"uuid,uuid"`
		Tags    []string         `parquet:"tags,list" parquet-element:",dict"`
		Items   []item           `parquet:"items,list"`
		Props   map[string]int32 `parquet:"props"`
	}
	var records []record
	for i := range 700 {
		r := record{ID: int64(i * i), Small: int32(-i), Flag: i%3 == 0, Plain: strings.Repeat("p", i%250),
			Lengths: fmt.Sprint("value-", i), Shared: fmt.Sprintf("common/prefix/%04d", i), Score: float64(i) / 3,
			UUID: [16]byte{byte(i)}, Props: map[string]int32{"one": int32(i)}}
		if i%5 != 0 {
			name := fmt.Sprint("name", i%7)
			r.Dict = &name
		}
		for j := range i % 4 {
			r.Tags = append(r.Tags, fmt.Sprint("tag", j))
			r.Items = append(r.Items, item{Key: fmt.Sprint("k", j), Nums: make([]int64, i%3)})
		}
		records = append(records, r)
	}

	deltaShared := parquet.DefaultEncodingFor(parquet.ByteArray, &parquet.DeltaByteArray)
	for _, codec := range []compress.Codec{&parquet.Uncompressed, &parquet.Snappy, &parquet.Gzip, &parquet.Brotli, &parquet.Zstd, &parquet.Lz4Raw} {
		for _, version := range []int{1, 2} {
			t.Run(fmt.Sprint(codec, "-v", version), func(t *testing.T) {
				var buf bytes.Buffer
				if err := parquet.Write(&buf, records, parquet.Compression(codec), parquet.DataPageVersion(version),
					parquet.PageBufferSize(2000), parquet.MaxRowsPerRowGroup(300), deltaShared); err != nil {
					t.Fatal(err)
				}
				pf, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
				if err != nil {
					t.Fatal(err)
				}
				reader := parquet.NewReader(pf)
				defer reader.Close()
				var want [][]string
				rows := make([]parquet.Row, 50)
				for {
					n, err := reader.ReadRows(rows)
					for _, row := range rows[:n] {
						cells := make([][]string, len(pf.Schema().Columns()))
						for _, v := range row {
							cells[v.Column()] = append(cells[v.Column()], formatParquetValue(v))
						}
						line := make([]string, len(cells))
						for i := range cells {
							line[i] = truncateCell(strings.Join(cells[i], ", "))
						}
						want = append(want, line)
					}
					if err == io.EOF {
						break
					}
					if err != nil {
						t.Fatal(err)
					}
				}
				for _, limit := range []int{10, 200, 650, 1000} {
					got, err := previewBytes(t.Context(), buf.Bytes(), limit)
					if err != nil {
						t.Fatal(err)
					}
					if expected := want[:min(limit, len(want))]; !slices.EqualFunc(got.rows, expected, slices.Equal[[]string]) {
						t.Errorf("limit %d: the rows differ", limit)
					}
				}
			})
		}
	}
}

func TestParquetPreviewOfLongLists(t *testing.T) {
	type record struct {
		Tags []string `parquet:"tags,list" parquet-element:",dict"`
		ID   int64    `parquet:"id"`
	}
	full := strings.Repeat("A", icebergPreviewMaxCellChars)
	const long = 100_000
	write := func(records ...record) []byte {
		var buf bytes.Buffer
		if err := parquet.Write(&buf, records, parquet.MaxRowsPerRowGroup(3)); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}

	data := write(
		record{[]string{"a", "b", "c"}, 1},
		record{slices.Repeat([]string{full}, long), 2},
		record{nil, 3},
		record{make([]string, long), 4},
		record{[]string{"d"}, 5},
		record{[]string{"e"}, 6})
	got, err := previewBytes(t.Context(), data, 5)
	if err != nil {
		t.Fatal(err)
	}
	want := [][]string{
		{"a, b, c", "1"},
		{full + "…", "2"},
		{"", "3"},
		{strings.Repeat(", ", icebergPreviewMaxCellChars/2) + "…", "4"},
		{"d", "5"},
	}
	if !slices.EqualFunc(got.rows, want, slices.Equal[[]string]) {
		t.Errorf("rows = %.250q, want %q", got.rows, want)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := previewBytes(ctx, data, 5); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled: %v", err)
	}
	if _, err := previewBytes(t.Context(), write(record{make([]string, parquetPreviewMaxFileValues+1), 1}), 5); !errors.Is(err, errParquetPreviewTooLarge) {
		t.Errorf("more values than the limit: %v", err)
	}
}

func TestParquetPreviewShowsFirstColumns(t *testing.T) {
	group := parquet.Group{}
	for i := range parquetPreviewMaxColumns + 20 {
		group[fmt.Sprintf("c%04d", i)] = parquet.Int(64)
	}
	var buf bytes.Buffer
	w := parquet.NewWriter(&buf, parquet.NewSchema("wide", group))
	row := parquet.Row{}
	for i := range len(group) {
		row = append(row, parquet.Int64Value(int64(i)).Level(0, 0, i))
	}
	if _, err := w.WriteRows([]parquet.Row{row}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := previewBytes(t.Context(), buf.Bytes(), 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.columns) != parquetPreviewMaxColumns || got.hiddenColumns != 20 || len(got.rows[0]) != parquetPreviewMaxColumns || got.rows[0][3] != "3" {
		t.Errorf("%d columns, %d hidden, rows %v", len(got.columns), got.hiddenColumns, got.rows)
	}
}

// Names that are cut to the same label are still different columns.
func TestParquetPreviewLayoutHasFullNames(t *testing.T) {
	var previews []*parquetPreviewRows
	for _, last := range []string{"a", "b"} {
		var buf bytes.Buffer
		name := strings.Repeat("x", icebergPreviewMaxCellChars) + last
		w := parquet.NewWriter(&buf, parquet.NewSchema("long", parquet.Group{name: parquet.Int(64)}))
		if _, err := w.WriteRows([]parquet.Row{{parquet.Int64Value(1).Level(0, 0, 0)}}); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		preview, err := previewBytes(t.Context(), buf.Bytes(), 1)
		if err != nil {
			t.Fatal(err)
		}
		previews = append(previews, preview)
	}
	if a, b := previews[0], previews[1]; !slices.Equal(a.columns, b.columns) || slices.Equal(a.layout, b.layout) {
		t.Errorf("columns %q and %q, layouts %q and %q", a.columns, b.columns, a.layout, b.layout)
	}
}

func marshalThrift(t *testing.T, v any) []byte {
	t.Helper()
	data, err := thrift.Marshal(new(thrift.CompactProtocol), v)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func withParquetFooter(pages, footer []byte) []byte {
	data := append([]byte("PAR1"), pages...)
	data = append(data, footer...)
	data = binary.LittleEndian.AppendUint32(data, uint32(len(footer)))
	return append(data, "PAR1"...)
}

type testPage struct {
	header format.PageHeader
	body   []byte
	raw    []byte // in place of both
}

// testParquetFile has one list<leaf> column with the given pages. A page size
// that is not set is that of the body.
func testParquetFile(t *testing.T, leaf format.SchemaElement, codec format.CompressionCodec, pages ...testPage) []byte {
	t.Helper()
	var data []byte
	for _, page := range pages {
		if page.raw != nil {
			data = append(data, page.raw...)
			continue
		}
		if page.header.CompressedPageSize == 0 {
			page.header.CompressedPageSize = int32(len(page.body))
		}
		if page.header.UncompressedPageSize == 0 {
			page.header.UncompressedPageSize = int32(len(page.body))
		}
		data = append(append(data, marshalThrift(t, &page.header)...), page.body...)
	}
	leaf.Name = "c"
	leaf.RepetitionType = thrift.New(format.Repeated)
	return withParquetFooter(data, marshalThrift(t, &format.FileMetaData{
		Version: 1,
		NumRows: 1,
		Schema:  thrift.Slice[format.SchemaElement]{{Name: "root", NumChildren: thrift.New[int32](1)}, leaf},
		RowGroups: thrift.Slice[format.RowGroup]{{NumRows: 1, Columns: thrift.Slice[format.ColumnChunk]{{MetaData: format.ColumnMetaData{
			Type: leaf.Type.V, Codec: codec, PathInSchema: []string{"c"}, NumValues: 1,
			TotalCompressedSize: int64(len(data)), TotalUncompressedSize: int64(len(data)), DataPageOffset: 4,
		}}}}},
	}))
}

func block(data []byte) []byte {
	return append(binary.LittleEndian.AppendUint32(nil, uint32(len(data))), data...)
}

func uvarints(values ...uint64) (data []byte) {
	for _, v := range values {
		data = binary.AppendUvarint(data, v)
	}
	return data
}

func TestParquetPreviewRefusesWhatExpands(t *testing.T) {
	leafOf := func(kind format.Type, length int32) format.SchemaElement {
		element := format.SchemaElement{Type: thrift.New(kind)}
		if length > 0 {
			element.TypeLength = thrift.New(length)
		}
		return element
	}
	text, number := leafOf(format.ByteArray, 0), leafOf(format.Int64, 0)
	one := block([]byte{2, 1}) // a run with the level 1
	firstRow := block([]byte{2, 0})
	v1 := func(count int32, encoding format.Encoding, body ...[]byte) testPage {
		return testPage{header: format.PageHeader{Type: format.DataPage, DataPageHeader: thrift.New(format.DataPageHeader{
			NumValues: count, Encoding: encoding, RepetitionLevelEncoding: format.RLE, DefinitionLevelEncoding: format.RLE,
		})}, body: bytes.Join(body, nil)}
	}
	v2 := func(count int32, encoding format.Encoding, repetition, definition, values []byte) testPage {
		return testPage{header: format.PageHeader{Type: format.DataPageV2, DataPageHeaderV2: thrift.New(format.DataPageHeaderV2{
			NumValues: count, NumRows: 1, Encoding: encoding,
			RepetitionLevelsByteLength: int32(len(repetition)), DefinitionLevelsByteLength: int32(len(definition)),
		})}, body: bytes.Join([][]byte{repetition, definition, values}, nil)}
	}
	dictionary := func(count int32, encoding format.Encoding, body []byte) testPage {
		return testPage{header: format.PageHeader{Type: format.DictionaryPage, DictionaryPageHeader: thrift.New(format.DictionaryPageHeader{
			NumValues: count, Encoding: encoding})}, body: body}
	}
	sized := func(page testPage, compressed, uncompressed int32) testPage {
		page.header.CompressedPageSize, page.header.UncompressedPageSize = compressed, uncompressed
		return page
	}
	const huge = 1 << 30
	hugeRun := uvarints(huge << 1)
	deltaList := func(total, first uint64) []byte { return uvarints(128, 4, total, first<<1, 0, 0) }

	bomb := make([]byte, 40<<20)
	compressed := func(codec compress.Codec) []byte {
		out, err := codec.Encode(nil, bomb)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	lz4Frames := func() []byte {
		raw := compressed(&parquet.Lz4Raw)
		return slices.Concat(binary.BigEndian.AppendUint32(nil, uint32(len(bomb))), binary.BigEndian.AppendUint32(nil, uint32(len(raw))), raw)
	}

	nested := func(depth int) []byte {
		// Field 100 holds a struct that holds a struct ...
		data := []byte{0x0c, 0xc8, 0x01}
		return append(bytes.Repeat(data, depth), make([]byte, depth+1)...)
	}
	schema := func(elements []format.SchemaElement, rowGroups int) []byte {
		return withParquetFooter(nil, marshalThrift(t, &format.FileMetaData{Version: 1, Schema: elements, RowGroups: make([]format.RowGroup, rowGroups)}))
	}
	deep := make([]format.SchemaElement, 5000)
	for i := range deep {
		deep[i] = format.SchemaElement{Name: "g", NumChildren: thrift.New[int32](1)}
	}
	wide := []format.SchemaElement{{Name: "root", NumChildren: thrift.New[int32](10_000)}}
	for range 10_000 {
		wide = append(wide, format.SchemaElement{Name: "c", Type: thrift.New(format.Int32)})
	}

	bigDictionary := sized(dictionary(int32(len(bomb)/8), format.Plain, compressed(&parquet.Snappy)), 0, int32(len(bomb)))

	for name, data := range map[string][]byte{
		"many dictionaries":          testParquetFile(t, number, format.Snappy, slices.Repeat([]testPage{bigDictionary}, 10)...),
		"values in a page v1":        testParquetFile(t, number, format.Uncompressed, v1(huge, format.Plain, one, one)),
		"values in a page v2":        testParquetFile(t, number, format.Uncompressed, v2(huge, format.Plain, hugeRun, hugeRun, nil)),
		"values in a dictionary":     testParquetFile(t, number, format.Uncompressed, dictionary(huge, format.Plain, nil)),
		"levels v1":                  testParquetFile(t, number, format.Uncompressed, v1(1, format.Plain, block(append(hugeRun, 0)), one, make([]byte, 8))),
		"levels v2":                  testParquetFile(t, number, format.Uncompressed, v2(1, format.Plain, append(hugeRun, 0), []byte{2, 1}, make([]byte, 8))),
		"many runs":                  testParquetFile(t, number, format.Uncompressed, v1(1, format.Plain, block(bytes.Repeat(append(uvarints(1<<22<<1), 0), 1000)), one)),
		"dictionary indexes":         testParquetFile(t, text, format.Uncompressed, dictionary(1, format.Plain, block([]byte("a"))), v1(1, format.RLEDictionary, firstRow, one, []byte{1}, hugeRun, []byte{0})),
		"dictionary indexes of zero": testParquetFile(t, text, format.Uncompressed, dictionary(1, format.Plain, block([]byte("a"))), v1(1, format.RLEDictionary, firstRow, one, []byte{0}, uvarints(1<<27<<1|1))),
		"booleans":                   testParquetFile(t, leafOf(format.Boolean, 0), format.Uncompressed, v1(1, format.RLE, firstRow, one, block(append(hugeRun, 1)))),
		"delta integers":             testParquetFile(t, number, format.Uncompressed, v1(1, format.DeltaBinaryPacked, firstRow, one, deltaList(huge, 0))),
		"delta lengths":              testParquetFile(t, text, format.Uncompressed, v1(1, format.DeltaLengthByteArray, firstRow, one, deltaList(huge, 0))),
		"delta suffixes":             testParquetFile(t, text, format.Uncompressed, v1(1, format.DeltaByteArray, firstRow, one, deltaList(1, 0), deltaList(huge, 0))),
		"alp":                        testParquetFile(t, leafOf(format.Double, 0), format.Uncompressed, v1(1, format.ALP, firstRow, one, []byte{0, 0, 15, 0, 0, 0, 64, 0})),
		"fixed length values":        testParquetFile(t, leafOf(format.FixedLenByteArray, 1<<20), format.Uncompressed, v1(1<<20, format.DeltaByteArray, firstRow, one, deltaList(1, 0), deltaList(1, 0))),
		"compressed page size":       testParquetFile(t, number, format.Uncompressed, sized(v1(1, format.Plain, firstRow, one), huge, 8)),
		"uncompressed page size":     testParquetFile(t, number, format.Snappy, sized(v1(1, format.Plain, firstRow, one), 0, huge)),
		"snappy":                     testParquetFile(t, number, format.Snappy, sized(v1(1, format.Plain, compressed(&parquet.Snappy)), 0, 100)),
		"gzip":                       testParquetFile(t, number, format.Gzip, sized(v1(1, format.Plain, compressed(&parquet.Gzip)), 0, 100)),
		"brotli":                     testParquetFile(t, number, format.Brotli, sized(v1(1, format.Plain, compressed(&parquet.Brotli)), 0, 100)),
		"zstd":                       testParquetFile(t, number, format.Zstd, sized(v1(1, format.Plain, compressed(&parquet.Zstd)), 0, 100)),
		"lz4 raw":                    testParquetFile(t, number, format.Lz4Raw, sized(v1(1, format.Plain, compressed(&parquet.Lz4Raw)), 0, 100)),
		"lz4":                        testParquetFile(t, number, format.Lz4, sized(v1(1, format.Plain, lz4Frames()), 0, 100)),
		"two headers": testParquetFile(t, number, format.Uncompressed, func() testPage {
			page := v1(1, format.RLEDictionary, firstRow, one, []byte{1, 2, 0})
			page.header.DictionaryPageHeader = thrift.New(format.DictionaryPageHeader{NumValues: huge})
			return page
		}()),
		"deep page header":   testParquetFile(t, number, format.Uncompressed, testPage{raw: nested(1 << 20)}),
		"deep metadata":      withParquetFooter(nil, nested(1<<20)),
		"deep schema":        schema(deep, 0),
		"many row groups":    schema(wide, 100),
		"metadata elements":  withParquetFooter(nil, append([]byte{0x49, 0xfc}, append(uvarints(huge), make([]byte, 4<<20)...)...)),
		"size of metadata":   withParquetFooter(nil, make([]byte, parquetPreviewMaxFooter+1)),
		"metadata cut short": []byte("PAR1\xff\xff\xff\x7fPAR1"),
	} {
		t.Run(name, func(t *testing.T) {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			_, err := previewBytes(t.Context(), data, 10)
			runtime.ReadMemStats(&after)
			if !errors.Is(err, errParquetPreviewTooLarge) && !errors.Is(err, errParquetPreviewCorrupt) {
				t.Errorf("got %v", err)
			}
			if used := after.TotalAlloc - before.TotalAlloc; used > 64<<20 {
				t.Errorf("allocated %d MB", used>>20)
			}
			t.Log(len(data), err)
		})
	}
}

func TestDeltaByteArraySizeIsLimited(t *testing.T) {
	// Each value repeats the one before and adds a byte.
	const count = 20_000
	values, offsets := []byte(nil), []uint32{0}
	for i := range count {
		values = append(values, bytes.Repeat([]byte("x"), min(i, 8000))...)
		offsets = append(offsets, uint32(len(values)))
	}
	data, err := parquet.DeltaByteArray.EncodeByteArray(nil, values, offsets)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkDeltaByteArray(data, count); !errors.Is(err, errParquetPreviewTooLarge) {
		t.Errorf("%d bytes for %d: %v", len(data), len(values), err)
	}
	if data, err = parquet.DeltaByteArray.EncodeByteArray(nil, values[:offsets[5000]], offsets[:5001]); err != nil {
		t.Fatal(err)
	}
	if err := checkDeltaByteArray(data, 5000); err != nil {
		t.Error(err)
	}
}

func TestIcebergMetadataEntriesAreLimited(t *testing.T) {
	for _, item := range []string{"{},", "null,"} {
		data := []byte(`{"snapshots":[` + strings.Repeat(item, icebergMetadataMaxObjects+1) + `{}]}`)
		if _, err := parseIcebergFullMetadata(data); err == nil {
			t.Errorf("list of %s should be refused", item)
		}
	}
	full, err := parseIcebergFullMetadata([]byte(`{"snapshots":[{"snapshot-id":1},{"snapshot-id":2}]}`))
	if err != nil || len(full.Snapshots) != 2 {
		t.Errorf("got %v, %v", full.Snapshots, err)
	}
}
