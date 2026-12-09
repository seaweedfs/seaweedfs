// Package rowingest decodes a PutRows payload, validates every row against an
// Iceberg v2 table schema and returns the rows as one Arrow record batch whose
// fields carry the table's field IDs, with each row's partition tuple.
package rowingest

import (
	"fmt"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
)

// Format is a payload format as named by the x-amz-payload-format header.
type Format string

const (
	FormatJSON Format = "JSON"
	FormatAvro Format = "AVRO"
)

const (
	MaxRows                 = 500_000
	MaxPartitionTuples      = 1_000
	MaxPartitionValueLength = 1_024
	MaxDepth                = 32
)

// Error is a rejected payload. Row is 1-based and 0 when the problem is not
// one row's; Path names the field. Neither it nor Reason holds a value.
type Error struct {
	Row    int
	Path   string
	Reason string
}

func (e *Error) Error() string {
	var b strings.Builder
	if e.Row > 0 {
		fmt.Fprintf(&b, "row %d: ", e.Row)
	}
	if e.Path != "" {
		fmt.Fprintf(&b, "field %s: ", e.Path)
	}
	b.WriteString(e.Reason)
	return b.String()
}

func rowError(row int, path, format string, args ...any) *Error {
	return &Error{Row: row, Path: path, Reason: fmt.Sprintf(format, args...)}
}

// Batch is a validated payload.
type Batch struct {
	Record arrow.RecordBatch
	Rows   int
	// Bytes is the decoded payload size.
	Bytes int64
}

// Release frees the record batch.
func (b *Batch) Release() {
	if b.Record != nil {
		b.Record.Release()
		b.Record = nil
	}
}
