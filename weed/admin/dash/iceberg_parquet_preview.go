package dash

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"strings"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
)

// A Parquet file can be tiny and still declare, or expand to, any amount of
// data, and the decoder allocates what the file says. So each part is measured
// before the decoder sees it. Files of common writers stay far below this.
const (
	parquetPreviewMaxFooter     = 8 << 20
	parquetPreviewMaxPageHeader = 1 << 20
	parquetPreviewMaxPage       = 64 << 20
	parquetPreviewMaxPageValues = 8 << 20
	parquetPreviewMaxFileValues = 16 << 20
	parquetPreviewMaxColumns    = 500
	parquetPreviewMaxStructs    = 1 << 18
	parquetPreviewMaxSchema     = 1 << 15
	parquetPreviewMaxDepth      = 100
	parquetPreviewReadAhead     = 256 << 10
)

var (
	errParquetPreviewTooLarge = errors.New("too large to preview")
	errParquetPreviewCorrupt  = errors.New("the file is damaged")
)

func parquetTooLarge(what string, got, limit int64) error {
	return fmt.Errorf("%w: %s is %d, the limit is %d", errParquetPreviewTooLarge, what, got, limit)
}

// parquetPreviewRows is what one file adds to the preview.
type parquetPreviewRows struct {
	layout        []string // the full name of every column
	columns       []string
	hiddenColumns int
	rows          [][]string
}

// readParquetPreview renders the first want rows, one leaf column at a time:
// a repeated column can put millions of values into one row.
func readParquetPreview(ctx context.Context, file io.ReaderAt, size int64, want int) (*parquetPreviewRows, error) {
	window := &parquetWindow{file: file, size: size}
	if err := checkParquetFooter(window); err != nil {
		return nil, err
	}
	pf, err := parquet.OpenFile(window, size, parquet.SkipPageIndex(true), parquet.SkipBloomFilters(true),
		parquet.FileCompressionCodecs(parquetPreviewCodecs...))
	if err != nil {
		return nil, fmt.Errorf("open parquet: %w", err)
	}

	leafColumns := pf.Schema().Columns()
	result := &parquetPreviewRows{hiddenColumns: max(0, len(leafColumns)-parquetPreviewMaxColumns)}
	for _, c := range leafColumns {
		result.layout = append(result.layout, strings.Join(c, "."))
	}
	leafColumns = leafColumns[:len(leafColumns)-result.hiddenColumns]
	for _, name := range result.layout[:len(leafColumns)] {
		result.columns = append(result.columns, truncateCell(name))
	}

	remaining := parquetPreviewMaxFileValues
	for ci := range leafColumns {
		cells, err := readParquetColumn(ctx, pf, window, ci, want, &remaining)
		if err != nil {
			return nil, fmt.Errorf("column %s: %w", result.columns[ci], err)
		}
		for i, cell := range cells {
			if i == len(result.rows) {
				result.rows = append(result.rows, make([]string, len(leafColumns)))
			}
			result.rows[i][ci] = cell
		}
	}
	return result, nil
}

// readParquetColumn renders the cells of one column for the first want rows.
// Every value it passes over, shown or not, is taken off remaining.
func readParquetColumn(ctx context.Context, pf *parquet.File, window *parquetWindow, columnIndex, want int, remaining *int) ([]string, error) {
	var cells []string
	for i, rowGroup := range pf.RowGroups() {
		if len(cells) == want {
			// The last row can not go on in another row group.
			break
		}
		chunk, ok := rowGroup.ColumnChunks()[columnIndex].(*parquet.FileColumnChunk)
		if !ok {
			return nil, errParquetPreviewCorrupt
		}
		metadata := &pf.Metadata().RowGroups[i].Columns[columnIndex].MetaData
		if metadata.NumValues == 0 {
			continue
		}
		var err error
		if cells, err = readParquetChunk(ctx, chunk, metadata, window, cells, want, remaining); err != nil {
			return nil, err
		}
	}
	return cells, nil
}

func readParquetChunk(ctx context.Context, chunk *parquet.FileColumnChunk, metadata *format.ColumnMetaData, window *parquetWindow, cells []string, want int, remaining *int) ([]string, error) {
	column, ok := chunk.Node().(*parquet.Column)
	if !ok {
		return nil, errParquetPreviewCorrupt
	}
	checker, err := newParquetPageChecker(column, metadata, window)
	if err != nil {
		return nil, err
	}
	pages := chunk.PagesFrom(window)
	defer pages.Close()
	values := make([]parquet.Value, 256)
	for {
		if err := checker.next(ctx); err == io.EOF {
			return cells, nil
		} else if err != nil {
			return nil, err
		}
		page, err := pages.ReadPage()
		if err != nil {
			return nil, err
		}
		var full bool
		cells, full, err = appendParquetCells(ctx, page.Values(), values, cells, want, remaining)
		parquet.Release(page)
		if err != nil || full {
			return cells, err
		}
	}
}

// appendParquetCells returns true once it has come to a row after the last one
// that is wanted.
func appendParquetCells(ctx context.Context, reader parquet.ValueReader, values []parquet.Value, cells []string, want int, remaining *int) ([]string, bool, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		n, err := reader.ReadValues(values)
		for _, v := range values[:n] {
			last := len(cells) - 1
			if v.RepetitionLevel() == 0 || last < 0 {
				if len(cells) == want {
					return cells, true, nil
				}
				cells = append(cells, formatParquetValue(v))
			} else if len(cells[last]) <= icebergPreviewMaxCellChars {
				cells[last] = truncateCell(cells[last] + ", " + formatParquetValue(v))
			}
			if *remaining--; *remaining < 0 {
				return nil, false, fmt.Errorf("%w: the rows hold more than %d values", errParquetPreviewTooLarge, parquetPreviewMaxFileValues)
			}
		}
		if err == io.EOF {
			return cells, false, nil
		}
		if err != nil {
			return nil, false, err
		}
	}
}

// parquetWindow keeps the part of the file that was checked last, so that the
// decoder does not fetch it again.
type parquetWindow struct {
	file  io.ReaderAt
	size  int64
	start int64
	data  []byte
}

func (w *parquetWindow) load(off, n int64) ([]byte, error) {
	if off < 0 || n < 0 || off > w.size || n > w.size-off {
		return nil, fmt.Errorf("%w: it ends early", errParquetPreviewCorrupt)
	}
	if off < w.start || off+n > w.start+int64(len(w.data)) {
		w.data = nil
		data := make([]byte, min(max(n, parquetPreviewReadAhead), w.size-off))
		if _, err := io.ReadFull(io.NewSectionReader(w.file, off, int64(len(data))), data); err != nil {
			return nil, err
		}
		w.start, w.data = off, data
	}
	return w.data[off-w.start:][:n:n], nil
}

func (w *parquetWindow) ReadAt(p []byte, off int64) (int, error) {
	n := 0
	if off >= w.start && off < w.start+int64(len(w.data)) {
		n = copy(p, w.data[off-w.start:])
	}
	if n == len(p) {
		return n, nil
	}
	m, err := w.file.ReadAt(p[n:], off+int64(n))
	return n + m, err
}

func checkParquetFooter(window *parquetWindow) error {
	const trailer = 8
	if _, err := window.load(max(0, window.size-parquetPreviewReadAhead), min(window.size, parquetPreviewReadAhead)); err != nil {
		return err
	}
	tail, err := window.load(window.size-trailer, trailer)
	if err != nil {
		return err
	}
	if string(tail[4:]) != "PAR1" {
		return errors.New("not a readable Parquet file")
	}
	footerSize := int64(binary.LittleEndian.Uint32(tail))
	if footerSize > parquetPreviewMaxFooter {
		return parquetTooLarge("the size of the file metadata", footerSize, parquetPreviewMaxFooter)
	}
	footer, err := window.load(window.size-trailer-footerSize, footerSize)
	if err != nil {
		return err
	}
	if err := checkParquetThrift(footer); err != nil {
		return err
	}

	var shape struct {
		Schema []struct {
			NumChildren int32 `thrift:"5"`
		} `thrift:"2"`
		RowGroups []struct{} `thrift:"4"`
	}
	if err := thrift.NewDecoder(new(thrift.CompactProtocol).NewReaderFromBytes(footer)).Decode(&shape); err != nil {
		return fmt.Errorf("%w: %v", errParquetPreviewCorrupt, err)
	}
	elements := int64(len(shape.Schema))
	if elements > parquetPreviewMaxSchema {
		return parquetTooLarge("the number of columns", elements, parquetPreviewMaxSchema)
	}
	// The decoder has a slot for each column of each row group.
	if slots := elements * int64(len(shape.RowGroups)); slots > parquetPreviewMaxStructs {
		return parquetTooLarge("the number of column chunks", slots, parquetPreviewMaxStructs)
	}
	var open []int32
	for _, element := range shape.Schema {
		if element.NumChildren > 0 {
			if open = append(open, element.NumChildren); len(open) > parquetPreviewMaxDepth {
				return parquetTooLarge("the depth of the schema", int64(len(open)), parquetPreviewMaxDepth)
			}
			continue
		}
		for len(open) > 0 {
			if open[len(open)-1]--; open[len(open)-1] > 0 {
				break
			}
			open = open[:len(open)-1]
		}
	}
	return nil
}

// checkParquetThrift bounds what the structs in data take once decoded, and how
// deep they nest: the decoder recurses, also through fields it does not know.
func checkParquetThrift(data []byte) error {
	structs := parquetPreviewMaxStructs
	reader := new(thrift.CompactProtocol).NewReaderFromBytes(data)
	return checkThriftValue(reader, thrift.STRUCT, 0, &structs)
}

func checkThriftValue(r thrift.Reader, t thrift.Type, depth int, structs *int) (err error) {
	const maxDepth = 32
	if depth > maxDepth {
		return parquetTooLarge("the depth of the metadata", int64(depth), maxDepth)
	}
	switch t {
	case thrift.TRUE, thrift.FALSE:
		_, err = r.ReadBool()
	case thrift.I8:
		_, err = r.ReadInt8()
	case thrift.I16:
		_, err = r.ReadInt16()
	case thrift.I32:
		_, err = r.ReadInt32()
	case thrift.I64:
		_, err = r.ReadInt64()
	case thrift.DOUBLE:
		_, err = r.ReadFloat64()
	case thrift.BINARY:
		_, err = r.ReadBytes()
	case thrift.LIST, thrift.SET:
		var list thrift.List
		if list, err = r.ReadList(); err != nil {
			return err
		}
		for range list.Size {
			if err = checkThriftValue(r, list.Type, depth+1, structs); err != nil {
				return err
			}
		}
	case thrift.STRUCT:
		if *structs--; *structs < 0 {
			return fmt.Errorf("%w: the metadata has more than %d parts", errParquetPreviewTooLarge, parquetPreviewMaxStructs)
		}
		for {
			field, err := r.ReadField()
			if err != nil || field.Type == thrift.STOP {
				return err
			}
			if field.Type == thrift.TRUE || field.Type == thrift.FALSE {
				// The type of a boolean field is its value.
				continue
			}
			if err := checkThriftValue(r, field.Type, depth+1, structs); err != nil {
				return err
			}
		}
	default:
		return fmt.Errorf("%w: unknown metadata type %d", errParquetPreviewCorrupt, t)
	}
	return err
}

// parquetPageChecker goes through the pages of a column chunk one step ahead of
// the decoder.
type parquetPageChecker struct {
	column        *parquet.Column
	window        *parquetWindow
	pos, end      int64
	hasDictionary bool
}

func newParquetPageChecker(column *parquet.Column, metadata *format.ColumnMetaData, window *parquetWindow) (*parquetPageChecker, error) {
	start := metadata.DataPageOffset
	if metadata.DictionaryPageOffset != 0 {
		start = metadata.DictionaryPageOffset
	}
	if start < 0 || start > window.size || metadata.TotalCompressedSize < 0 {
		return nil, errParquetPreviewCorrupt
	}
	end := start + min(metadata.TotalCompressedSize, window.size-start)
	return &parquetPageChecker{column: column, window: window, pos: start, end: end}, nil
}

// next checks the pages up to the next data page, and that page.
func (c *parquetPageChecker) next(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		header, err := c.readHeader()
		if err != nil {
			return err
		}
		if header.Type == format.DictionaryPage {
			if c.hasDictionary {
				return fmt.Errorf("%w: a column chunk has two dictionaries", errParquetPreviewCorrupt)
			}
			c.hasDictionary = true
		}
		for _, size := range []int32{header.CompressedPageSize, header.UncompressedPageSize} {
			if size < 0 {
				return errParquetPreviewCorrupt
			}
			if size > parquetPreviewMaxPage {
				return parquetTooLarge("the size of a page", int64(size), parquetPreviewMaxPage)
			}
		}
		page, err := c.window.load(c.pos, int64(header.CompressedPageSize))
		if err != nil {
			return err
		}
		c.pos += int64(header.CompressedPageSize)
		if err := c.checkPage(header, page); err != nil {
			return err
		}
		if header.Type != format.DictionaryPage {
			return nil
		}
	}
}

func (c *parquetPageChecker) readHeader() (*format.PageHeader, error) {
	if c.pos >= c.end {
		return nil, io.EOF
	}
	for limit := int64(parquetPreviewReadAhead / 4); ; limit = parquetPreviewMaxPageHeader {
		size := min(limit, c.end-c.pos)
		data, err := c.window.load(c.pos, size)
		if err != nil {
			return nil, err
		}
		header := new(format.PageHeader)
		reader := new(thrift.CompactProtocol).NewReaderFromBytes(data)
		if err = checkParquetThrift(data); err == nil {
			err = thrift.NewDecoder(reader).Decode(header)
		}
		if err == nil {
			c.pos += int64(reader.BytesRead())
			return header, nil
		}
		if limit == parquetPreviewMaxPageHeader || size < limit || errors.Is(err, errParquetPreviewTooLarge) {
			return nil, fmt.Errorf("page header: %w", err)
		}
	}
}

func (c *parquetPageChecker) checkPage(header *format.PageHeader, page []byte) (err error) {
	// The decoder can take the first page for the dictionary, so a page must
	// not have a second header that was not looked at.
	v1, v2, dictionary := header.DataPageHeader, header.DataPageHeaderV2, header.DictionaryPageHeader
	if v1.Valid != (header.Type == format.DataPage) || v2.Valid != (header.Type == format.DataPageV2) ||
		dictionary.Valid != (header.Type == format.DictionaryPage) {
		return fmt.Errorf("%w: page of type %s", errParquetPreviewCorrupt, header.Type)
	}
	numValues := int64(max(v1.V.NumValues, v2.V.NumValues, dictionary.V.NumValues))
	if min(v1.V.NumValues, v2.V.NumValues, dictionary.V.NumValues, v2.V.NumNulls) < 0 {
		return errParquetPreviewCorrupt
	}
	if numValues > parquetPreviewMaxPageValues {
		return parquetTooLarge("the number of values in a page", numValues, parquetPreviewMaxPageValues)
	}

	repetition, definition := c.column.MaxRepetitionLevel(), c.column.MaxDefinitionLevel()
	size := int(header.UncompressedPageSize)
	switch header.Type {
	case format.DictionaryPage:
		if page, err = c.decompress(page, size); err != nil {
			return err
		}
		encoding := dictionary.V.Encoding
		if encoding == format.PlainDictionary {
			encoding = format.Plain
		}
		if encoding == format.RLEDictionary {
			return errParquetPreviewCorrupt
		}
		return c.checkValues(encoding, numValues, page)

	case format.DataPage:
		if page, err = c.decompress(page, size); err != nil {
			return err
		}
		for _, levels := range []struct {
			max      int
			encoding format.Encoding
		}{{repetition, v1.V.RepetitionLevelEncoding}, {definition, v1.V.DefinitionLevelEncoding}} {
			if levels.max == 0 {
				continue
			}
			var data []byte
			if data, page, err = cutParquetBlock(page); err != nil {
				return err
			}
			if err = checkParquetLevels(levels.encoding, levels.max, data); err != nil {
				return err
			}
		}
		return c.checkValues(v1.V.Encoding, numValues, page)

	default:
		for _, levels := range []struct {
			max  int
			size int32
		}{{repetition, v2.V.RepetitionLevelsByteLength}, {definition, v2.V.DefinitionLevelsByteLength}} {
			if levels.size < 0 || int(levels.size) > len(page) {
				return errParquetPreviewCorrupt
			}
			if levels.max > 0 {
				if err = checkParquetLevels(format.RLE, levels.max, page[:levels.size]); err != nil {
					return err
				}
			}
			page = page[levels.size:]
		}
		if !v2.V.IsCompressed.Valid || v2.V.IsCompressed.V {
			if page, err = c.decompress(page, size); err != nil {
				return err
			}
		}
		return c.checkValues(v2.V.Encoding, numValues, page)
	}
}

func (c *parquetPageChecker) decompress(page []byte, size int) ([]byte, error) {
	codec := c.column.Compression()
	if codec == nil || codec.CompressionCodec() == format.Uncompressed {
		return page, nil
	}
	return codec.Decode(make([]byte, size), page)
}

// checkValues bounds what the values of a page decode to.
func (c *parquetPageChecker) checkValues(encoding format.Encoding, numValues int64, data []byte) error {
	if encoding == format.RLEDictionary || encoding == format.PlainDictionary {
		if len(data) == 0 {
			return nil
		}
		return checkParquetRuns(data[1:], int(data[0]))
	}

	kind := c.column.Type().Kind()
	if kind == parquet.FixedLenByteArray {
		if size := numValues * int64(c.column.Type().Length()); size < 0 || size > parquetPreviewMaxPage {
			return parquetTooLarge("the size of the values in a page", size, parquetPreviewMaxPage)
		}
	}
	switch encoding {
	case format.Plain, format.ByteStreamSplit:
		return nil
	case format.RLE:
		if kind != parquet.Boolean {
			break
		}
		if len(data) == 4 {
			return nil
		}
		runs, _, err := cutParquetBlock(data)
		if err != nil {
			return err
		}
		return checkParquetRuns(runs, 1)
	case format.DeltaBinaryPacked, format.DeltaLengthByteArray:
		_, err := cutDeltaIntegers(data, numValues)
		return err
	case format.DeltaByteArray:
		return checkDeltaByteArray(data, numValues)
	case format.ALP:
		if len(data) >= 7 && int64(binary.LittleEndian.Uint32(data[3:])) > numValues {
			return errParquetPreviewCorrupt
		}
		return nil
	}
	return fmt.Errorf("%s values in %s are not supported", kind, encoding)
}

// cutParquetBlock splits off a block that starts with its length.
func cutParquetBlock(data []byte) (block, rest []byte, err error) {
	if len(data) < 4 {
		return nil, nil, errParquetPreviewCorrupt
	}
	size := int64(binary.LittleEndian.Uint32(data))
	if data = data[4:]; size > int64(len(data)) {
		return nil, nil, errParquetPreviewCorrupt
	}
	return data[:size], data[size:], nil
}

func checkParquetLevels(encoding format.Encoding, maxLevel int, data []byte) error {
	width := bits.Len(uint(maxLevel))
	switch encoding {
	case format.RLE:
		return checkParquetRuns(data, width)
	case format.BitPacked:
		if count := int64(len(data)) * 8 / int64(width); count > parquetPreviewMaxPageValues+8 {
			return parquetTooLarge("the number of levels in a page", count, parquetPreviewMaxPageValues)
		}
		return nil
	}
	return fmt.Errorf("levels in %s are not supported", encoding)
}

// checkParquetRuns adds up the runs: the decoder expands all of them, whatever
// number of values the page has.
func checkParquetRuns(data []byte, width int) error {
	if width > 32 {
		return errParquetPreviewCorrupt
	}
	total := uint64(0)
	for len(data) > 0 {
		run, n := binary.Uvarint(data)
		if n <= 0 {
			return errParquetPreviewCorrupt
		}
		data = data[n:]
		count, size := run>>1, uint64(width+7)/8
		if count == 0 {
			continue
		}
		if count <= parquetPreviewMaxPageValues && run&1 != 0 {
			size = count * uint64(width)
			count *= 8
		}
		// The last run can be padded to eight values.
		if total += count; count > parquetPreviewMaxPageValues+8 || total > parquetPreviewMaxPageValues+8 {
			return fmt.Errorf("%w: a page holds more than %d values", errParquetPreviewTooLarge, parquetPreviewMaxPageValues)
		}
		// Some writers cut the padding of the last run.
		data = data[min(size, uint64(len(data))):]
	}
	return nil
}

// cutDeltaIntegers returns what follows a DELTA_BINARY_PACKED list, which must
// not have more than limit values.
func cutDeltaIntegers(data []byte, limit int64) ([]byte, error) {
	var header [3]uint64
	for i := range header {
		value, n := binary.Uvarint(data)
		if n <= 0 {
			return nil, errParquetPreviewCorrupt
		}
		header[i], data = value, data[n:]
	}
	_, n := binary.Varint(data)
	if n <= 0 {
		return nil, errParquetPreviewCorrupt
	}
	data = data[n:]
	blockSize, blocks, total := header[0], header[1], header[2]
	if total > uint64(limit) || blocks == 0 || blocks > blockSize || blockSize > 1<<16 {
		return nil, errParquetPreviewCorrupt
	}
	perBlock := blockSize / blocks
	if total > 0 {
		total--
	}
	for total > 0 && len(data) > 0 {
		if _, n = binary.Varint(data); n <= 0 {
			return nil, errParquetPreviewCorrupt
		}
		data = data[n:]
		widths := data[:min(uint64(len(data)), blocks)]
		data = data[len(widths):]
		for _, width := range widths {
			data = data[min(uint64(len(data)), perBlock*uint64(width)/8):]
			if total -= min(total, perBlock); total == 0 {
				break
			}
		}
	}
	return data, nil
}

// checkDeltaByteArray adds up the values, each of which can repeat the one
// before it.
func checkDeltaByteArray(data []byte, numValues int64) error {
	rest, err := cutDeltaIntegers(data, numValues)
	if err != nil {
		return err
	}
	if _, err = cutDeltaIntegers(rest, numValues); err != nil {
		return err
	}
	// Both lists are short enough to decode now.
	prefixes, err := parquet.DeltaBinaryPacked.DecodeInt32(nil, data)
	if err != nil {
		return err
	}
	suffixes, err := parquet.DeltaBinaryPacked.DecodeInt32(nil, rest)
	if err != nil {
		return err
	}
	if len(prefixes) != len(suffixes) {
		return errParquetPreviewCorrupt
	}
	size := int64(0)
	for i, prefix := range prefixes {
		if prefix < 0 || suffixes[i] < 0 {
			return errParquetPreviewCorrupt
		}
		if size += int64(prefix) + int64(suffixes[i]); size > parquetPreviewMaxPage {
			return parquetTooLarge("the size of the values in a page", size, parquetPreviewMaxPage)
		}
	}
	return nil
}
