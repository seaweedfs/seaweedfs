package iceberg

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"

	"github.com/parquet-go/parquet-go"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// A spatial merge sorts by a key that is not a column of the output (spatial_order.go): the key travels as an extra
// last column through parquet-go's sorting writer into a temporary file, and a plain writer then writes the output
// from it in the same order without the key.

type sortSpool struct {
	file *os.File
}

func newSortSpool(dir string) (*sortSpool, error) {
	f, err := os.CreateTemp(dir, "seaweedfs-iceberg-sorted-*.parquet")
	if err != nil {
		return nil, fmt.Errorf("create sort spool: %w", err)
	}
	return &sortSpool{file: f}, nil
}

func (s *sortSpool) remove() {
	if s == nil || s.file == nil {
		return
	}
	name := s.file.Name()
	_ = s.file.Close()
	_ = os.Remove(name)
	s.file = nil
}

// copyTo writes the spooled rows, in their order and with schema, dropping the last value of each row (the key: it is the
// spool's last leaf, so its value ends every row). They go to one file, or with pieceSize to as many as make each about
// that large, cut between row groups; emit gets each file as it is complete.
func (s *sortSpool) copyTo(ctx context.Context, schema *parquet.Schema, rowGroupRows, pieceSize int64, emit func(mergedPiece) error) error {
	info, err := s.file.Stat()
	if err != nil {
		return fmt.Errorf("stat sort spool: %w", err)
	}
	spooled, err := parquet.OpenFile(s.file, info.Size())
	if err != nil {
		return fmt.Errorf("open sort spool: %w", err)
	}
	keyColumn := len(schema.Columns())
	if got, want := len(spooled.Schema().Columns()), keyColumn+1; got != want {
		return fmt.Errorf("sort spool has %d columns, want %d", got, want)
	}

	// The spool holds the output's rows in the output's encodings: its size without the key is the output's.
	pieces, cutAt := int64(1), int64(0)
	if pieceSize > 0 && rowGroupRows > 0 { // without a row group limit there is nowhere to cut
		var size int64
		for _, rg := range spooled.Metadata().RowGroups {
			for i, column := range rg.Columns {
				if i != keyColumn {
					size += column.MetaData.TotalCompressedSize
				}
			}
		}
		pieces = max(1, (size+pieceSize/2)/pieceSize)
		cutAt = size / pieces
	}

	var out *bytes.Buffer
	var writer *parquet.Writer
	var piece mergedPiece
	inGroup := int64(0) // rows of the open row group
	finish := func() error {
		if err := writer.Close(); err != nil {
			return fmt.Errorf("close writer: %w", err)
		}
		piece.data = out.Bytes()
		writer, out = nil, nil
		pieces--
		return emit(piece)
	}
	write := func(batch []parquet.Row) error {
		if writer == nil {
			out = new(bytes.Buffer)
			writer = parquet.NewWriter(out, schema, parquet.MaxRowsPerRowGroup(rowGroupRows))
			piece, inGroup = mergedPiece{lo: spatialKeyNone, hi: spatialKeyNone}, 0
		}
		for i, row := range batch {
			// rows without a key come last: they do not widen the range
			if key := row[len(row)-1].Int64(); key != spatialKeyNone {
				if piece.lo == spatialKeyNone {
					piece.lo = key
				}
				piece.hi = key
			}
			batch[i] = row[:len(row)-1]
		}
		if _, err := writer.WriteRows(batch); err != nil {
			return fmt.Errorf("write sorted rows: %w", err)
		}
		piece.rows += int64(len(batch))
		if inGroup += int64(len(batch)); inGroup < rowGroupRows || pieces <= 1 {
			return nil
		}
		inGroup = 0
		if err := writer.Flush(); err != nil {
			return fmt.Errorf("write row group: %w", err)
		}
		if int64(out.Len()) >= cutAt {
			return finish()
		}
		return nil
	}
	defer func() {
		if writer != nil {
			writer.Close()
		}
	}()

	rows := make([]parquet.Row, 256)
	for _, rg := range spooled.RowGroups() {
		reader := rg.Rows()
		for {
			select {
			case <-ctx.Done():
				reader.Close()
				return ctx.Err()
			default:
			}
			limit := int64(len(rows))
			if pieces > 1 {
				limit = min(limit, rowGroupRows-inGroup) // end a batch where a row group ends
			}
			n, readErr := reader.ReadRows(rows[:limit])
			if n > 0 {
				if err := write(rows[:n]); err != nil {
					reader.Close()
					return err
				}
			}
			if readErr != nil {
				reader.Close()
				if readErr == io.EOF {
					break
				}
				return fmt.Errorf("read sort spool: %w", readErr)
			}
		}
	}
	if writer != nil {
		return finish()
	}
	return nil
}

// mergeInputs opens a merge's input files one at a time. A file larger than maxInMemory (0 = no limit) is copied to a
// temporary file and read from there.
type mergeInputs struct {
	dir         string
	maxInMemory int64
	file        *os.File
}

// maxInMemoryMergeInput: what the largest input of a merge into one file is with the default target size
const maxInMemoryMergeInput = defaultTargetFileSizeMB * bytesPerMB

func (m *mergeInputs) close() {
	if m.file != nil {
		_ = m.file.Close()
		_ = os.Remove(m.file.Name())
		m.file = nil
	}
}

// open returns a reader over the file. The reader of the file before it must no longer be used.
func (m *mergeInputs) open(ctx context.Context, client filer_pb.SeaweedFilerClient, bucketName, dataPath, icebergPath string) (*parquet.Reader, error) {
	m.close()
	entry, err := lookupFileByIcebergPath(ctx, client, bucketName, dataPath, icebergPath)
	if err != nil {
		return nil, fmt.Errorf("read parquet file %s: %w", icebergPath, err)
	}
	if size := int64(filer.FileSize(entry)); m.maxInMemory <= 0 || size <= m.maxInMemory || len(entry.Chunks) == 0 {
		data, err := readEntryContent(ctx, client, entry, icebergPath)
		if err != nil {
			return nil, fmt.Errorf("read parquet file %s: %w", icebergPath, err)
		}
		return newParquetReader(data, icebergPath)
	}
	if m.file, err = os.CreateTemp(m.dir, "seaweedfs-iceberg-input-*.parquet"); err != nil {
		return nil, fmt.Errorf("create merge input file: %w", err)
	}
	size, err := copyEntryContent(ctx, m.file, client, entry)
	if err != nil {
		return nil, fmt.Errorf("read parquet file %s: %w", icebergPath, err)
	}
	f, err := parquet.OpenFile(m.file, size)
	if err != nil {
		return nil, fmt.Errorf("open parquet file %s: %w", icebergPath, err)
	}
	return parquet.NewReader(f), nil
}
