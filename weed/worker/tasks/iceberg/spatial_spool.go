package iceberg

import (
	"context"
	"fmt"
	"io"
	"os"

	"github.com/parquet-go/parquet-go"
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

// copyTo writes the spooled rows, in their order, to out with schema, dropping the last value of each row (the key: it is
// the spool's last leaf, so its value ends every row).
func (s *sortSpool) copyTo(ctx context.Context, out io.Writer, schema *parquet.Schema, rowGroupRows int64) error {
	info, err := s.file.Stat()
	if err != nil {
		return fmt.Errorf("stat sort spool: %w", err)
	}
	spooled, err := parquet.OpenFile(s.file, info.Size())
	if err != nil {
		return fmt.Errorf("open sort spool: %w", err)
	}
	if got, want := len(spooled.Schema().Columns()), len(schema.Columns())+1; got != want {
		return fmt.Errorf("sort spool has %d columns, want %d", got, want)
	}
	writer := parquet.NewWriter(out, schema, parquet.MaxRowsPerRowGroup(rowGroupRows))
	rows := make([]parquet.Row, 256)
	for _, rg := range spooled.RowGroups() {
		reader := rg.Rows()
		for {
			select {
			case <-ctx.Done():
				reader.Close()
				writer.Close()
				return ctx.Err()
			default:
			}
			n, readErr := reader.ReadRows(rows)
			if n > 0 {
				batch := rows[:n]
				for i, row := range batch {
					batch[i] = row[:len(row)-1]
				}
				if _, err := writer.WriteRows(batch); err != nil {
					reader.Close()
					writer.Close()
					return fmt.Errorf("write sorted rows: %w", err)
				}
			}
			if readErr != nil {
				reader.Close()
				if readErr == io.EOF {
					break
				}
				writer.Close()
				return fmt.Errorf("read sort spool: %w", readErr)
			}
		}
	}
	if err := writer.Close(); err != nil {
		return fmt.Errorf("close writer: %w", err)
	}
	return nil
}
