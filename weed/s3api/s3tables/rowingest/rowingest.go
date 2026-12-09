// Package rowingest decodes a PutRows payload, validates every row against an
// Iceberg v2 table schema and returns the rows as one Arrow record batch whose
// fields carry the table's field IDs, with each row's partition tuple.
package rowingest

import (
	"fmt"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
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
	MaxDecodedBytes         = 50 << 20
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
	// Partitions are the distinct partition tuples, in order of first
	// appearance, and RowPartition indexes each row's tuple in them.
	Partitions   []Partition
	RowPartition []int
}

// Release frees the record batch.
func (b *Batch) Release() {
	if b.Record != nil {
		b.Record.Release()
		b.Record = nil
	}
}

// Decode validates payload, already checksum-verified and decompressed, as
// rows of the validator's schema. One invalid row rejects the whole payload.
func (v *Validator) Decode(format Format, payload []byte) (*Batch, error) {
	return v.decode(format, payload, v.compileAvroPlan)
}

func (v *Validator) decode(format Format, payload []byte, avroPlanFor func([]byte) (*avroPlan, error)) (*Batch, error) {
	if len(payload) > MaxDecodedBytes {
		return nil, &Error{Reason: fmt.Sprintf("decoded payload exceeds %d bytes", MaxDecodedBytes)}
	}
	builder := array.NewRecordBuilder(memory.DefaultAllocator, v.arrowSchema)
	defer builder.Release()
	var rows int
	var err error
	switch format {
	case FormatJSON:
		rows, err = v.decodeJSON(payload, builder)
	case FormatAvro:
		rows, err = v.decodeAvro(payload, builder, avroPlanFor)
	default:
		return nil, &Error{Reason: fmt.Sprintf("payload format %q is not supported", format)}
	}
	if err != nil {
		return nil, err
	}
	return &Batch{Record: builder.NewRecordBatch(), Rows: rows, Bytes: int64(len(payload))}, nil
}
