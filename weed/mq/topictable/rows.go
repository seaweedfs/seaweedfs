package topictable

import (
	"bytes"
	"fmt"
	"math/big"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"google.golang.org/protobuf/proto"
)

// Rows collects a topic's messages as rows of its table, columns in the
// table's current schema with its field ids, ready to write as one data file.
type Rows struct {
	schema     *arrow.Schema
	builder    *array.RecordBuilder
	columns    []columnAppender
	schemaless bool
	size       int64
}

type columnAppender struct {
	name     string
	required bool
	append   valueAppender
}

// valueAppender appends one value, nil for null, to its column.
type valueAppender func(*schema_pb.Value) error

// NewRows lays rows out for a table with columns tableSchema. A schemaless
// topic's message goes into _value whole; a schematized one is a RecordValue
// whose fields fill the columns of the same name.
func NewRows(tableSchema *iceberg.Schema, schemaless bool) (*Rows, error) {
	arrowSchema, err := table.SchemaToArrowSchema(tableSchema, nil, true, false)
	if err != nil {
		return nil, err
	}
	r := &Rows{schema: arrowSchema, builder: array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema), schemaless: schemaless}
	for i, field := range tableSchema.Fields() {
		appendValue, err := newAppender(field.Type, r.builder.Field(i))
		if err != nil {
			r.builder.Release()
			return nil, fmt.Errorf("column %s: %w", field.Name, err)
		}
		r.columns = append(r.columns, columnAppender{name: field.Name, required: field.Required, append: appendValue})
	}
	return r, nil
}

// Append adds the row of entry, a message of the partition named partition.
func (r *Rows) Append(partition string, entry *filer_pb.LogEntry) error {
	values := map[string]*schema_pb.Value{
		PartitionColumn: {Kind: &schema_pb.Value_StringValue{StringValue: partition}},
		OffsetColumn:    {Kind: &schema_pb.Value_Int64Value{Int64Value: entry.Offset}},
		TsNsColumn:      {Kind: &schema_pb.Value_Int64Value{Int64Value: entry.TsNs}},
		TsColumn:        {Kind: &schema_pb.Value_TimestampValue{TimestampValue: &schema_pb.TimestampValue{TimestampMicros: TsMicros(entry.TsNs), IsUtc: true}}},
	}
	if len(entry.Key) > 0 {
		values[KeyColumn] = &schema_pb.Value{Kind: &schema_pb.Value_BytesValue{BytesValue: entry.Key}}
	}
	if r.schemaless {
		values[ValueColumn] = &schema_pb.Value{Kind: &schema_pb.Value_BytesValue{BytesValue: entry.Data}}
	} else {
		record := &schema_pb.RecordValue{}
		if err := proto.Unmarshal(entry.Data, record); err != nil {
			return fmt.Errorf("offset %d: not a record value: %w", entry.Offset, err)
		}
		for name, value := range record.Fields {
			if _, system := values[name]; !system && !isReservedName(name) {
				values[name] = value
			}
		}
	}
	for _, column := range r.columns {
		if column.required && isNull(values[column.name]) {
			return fmt.Errorf("offset %d: required column %s has no value", entry.Offset, column.name)
		}
	}
	for _, column := range r.columns {
		if err := column.append(values[column.name]); err != nil {
			return fmt.Errorf("offset %d: column %s: %w", entry.Offset, column.name, err)
		}
	}
	r.size += int64(len(entry.Data) + len(entry.Key) + len(partition) + 32)
	return nil
}

// TsMicros is a broker timestamp as the micros of the _ts column.
func TsMicros(tsNs int64) int64 {
	micros := tsNs / 1000
	if tsNs%1000 < 0 {
		micros--
	}
	return micros
}

// Len is how many rows are held.
func (r *Rows) Len() int {
	if len(r.columns) == 0 {
		return 0
	}
	return r.builder.Field(0).Len()
}

// Size approximates the bytes the held rows take.
func (r *Rows) Size() int64 { return r.size }

// WriteParquet writes the held rows as a Parquet data file and starts over.
func (r *Rows) WriteParquet() ([]byte, error) {
	record := r.builder.NewRecordBatch()
	defer record.Release()
	r.size = 0
	var buf bytes.Buffer
	writer, err := pqarrow.NewFileWriter(r.schema, &buf,
		parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Zstd), parquet.WithStats(true)),
		pqarrow.DefaultWriterProps())
	if err != nil {
		return nil, err
	}
	if err := writer.Write(record); err != nil {
		writer.Close()
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// Release frees the rows held.
func (r *Rows) Release() {
	r.builder.Release()
}

func isNull(v *schema_pb.Value) bool {
	return v == nil || v.Kind == nil
}

func newAppender(t iceberg.Type, b array.Builder) (valueAppender, error) {
	switch t := t.(type) {
	case *iceberg.StructType:
		sb := b.(*array.StructBuilder)
		children := make([]columnAppender, len(t.FieldList))
		for i, field := range t.FieldList {
			child, err := newAppender(field.Type, sb.FieldBuilder(i))
			if err != nil {
				return nil, fmt.Errorf("%s: %w", field.Name, err)
			}
			children[i] = columnAppender{name: field.Name, required: field.Required, append: child}
		}
		return func(v *schema_pb.Value) error {
			if isNull(v) {
				sb.AppendNull()
				return nil
			}
			record := v.GetRecordValue()
			if record == nil {
				return fmt.Errorf("%T is not a record", v.Kind)
			}
			for _, child := range children {
				if child.required && isNull(record.Fields[child.name]) {
					return fmt.Errorf("required field %s has no value", child.name)
				}
			}
			sb.Append(true)
			for _, child := range children {
				if err := child.append(record.Fields[child.name]); err != nil {
					return fmt.Errorf("%s: %w", child.name, err)
				}
			}
			return nil
		}, nil
	case *iceberg.ListType:
		lb := b.(*array.ListBuilder)
		element, err := newAppender(t.Element, lb.ValueBuilder())
		if err != nil {
			return nil, err
		}
		return func(v *schema_pb.Value) error {
			if isNull(v) {
				lb.AppendNull()
				return nil
			}
			list := v.GetListValue()
			if list == nil {
				return fmt.Errorf("%T is not a list", v.Kind)
			}
			for _, item := range list.Values {
				if t.ElementRequired && isNull(item) {
					return fmt.Errorf("list holds a null element")
				}
			}
			lb.Append(true)
			for _, item := range list.Values {
				if err := element(item); err != nil {
					return err
				}
			}
			return nil
		}, nil
	}
	convert, err := primitiveAppender(t, b)
	if err != nil {
		return nil, err
	}
	return func(v *schema_pb.Value) error {
		if isNull(v) {
			b.AppendNull()
			return nil
		}
		return convert(v)
	}, nil
}

// primitiveAppender takes the value kinds a field of a topic's record type
// holds for t, plus the widenings Iceberg's own type promotion allows.
func primitiveAppender(t iceberg.Type, b array.Builder) (valueAppender, error) {
	mismatch := func(v *schema_pb.Value) error { return fmt.Errorf("%T does not fit %s", v.Kind, t) }
	switch t.(type) {
	case iceberg.BooleanType:
		bb := b.(*array.BooleanBuilder)
		return func(v *schema_pb.Value) error {
			if k, ok := v.Kind.(*schema_pb.Value_BoolValue); ok {
				bb.Append(k.BoolValue)
				return nil
			}
			return mismatch(v)
		}, nil
	case iceberg.Int32Type:
		ib := b.(*array.Int32Builder)
		return func(v *schema_pb.Value) error {
			if k, ok := v.Kind.(*schema_pb.Value_Int32Value); ok {
				ib.Append(k.Int32Value)
				return nil
			}
			return mismatch(v)
		}, nil
	case iceberg.Int64Type:
		ib := b.(*array.Int64Builder)
		return func(v *schema_pb.Value) error {
			switch k := v.Kind.(type) {
			case *schema_pb.Value_Int64Value:
				ib.Append(k.Int64Value)
			case *schema_pb.Value_Int32Value:
				ib.Append(int64(k.Int32Value))
			default:
				return mismatch(v)
			}
			return nil
		}, nil
	case iceberg.Float32Type:
		fb := b.(*array.Float32Builder)
		return func(v *schema_pb.Value) error {
			if k, ok := v.Kind.(*schema_pb.Value_FloatValue); ok {
				fb.Append(k.FloatValue)
				return nil
			}
			return mismatch(v)
		}, nil
	case iceberg.Float64Type:
		fb := b.(*array.Float64Builder)
		return func(v *schema_pb.Value) error {
			switch k := v.Kind.(type) {
			case *schema_pb.Value_DoubleValue:
				fb.Append(k.DoubleValue)
			case *schema_pb.Value_FloatValue:
				fb.Append(float64(k.FloatValue))
			default:
				return mismatch(v)
			}
			return nil
		}, nil
	case iceberg.StringType:
		sb := b.(*array.StringBuilder)
		return func(v *schema_pb.Value) error {
			switch k := v.Kind.(type) {
			case *schema_pb.Value_StringValue:
				sb.Append(k.StringValue)
			case *schema_pb.Value_BytesValue:
				sb.Append(string(k.BytesValue))
			default:
				return mismatch(v)
			}
			return nil
		}, nil
	case iceberg.BinaryType:
		bb := b.(*array.BinaryBuilder)
		return func(v *schema_pb.Value) error {
			switch k := v.Kind.(type) {
			case *schema_pb.Value_BytesValue:
				bb.Append(k.BytesValue)
			case *schema_pb.Value_StringValue:
				bb.AppendString(k.StringValue)
			default:
				return mismatch(v)
			}
			return nil
		}, nil
	case iceberg.TimestampTzType, iceberg.TimestampType:
		tb := b.(*array.TimestampBuilder)
		return func(v *schema_pb.Value) error {
			switch k := v.Kind.(type) {
			case *schema_pb.Value_TimestampValue:
				tb.Append(arrow.Timestamp(k.TimestampValue.GetTimestampMicros()))
			case *schema_pb.Value_Int64Value:
				tb.Append(arrow.Timestamp(k.Int64Value))
			default:
				return mismatch(v)
			}
			return nil
		}, nil
	case iceberg.DateType:
		db := b.(*array.Date32Builder)
		return func(v *schema_pb.Value) error {
			switch k := v.Kind.(type) {
			case *schema_pb.Value_DateValue:
				db.Append(arrow.Date32(k.DateValue.GetDaysSinceEpoch()))
			case *schema_pb.Value_Int32Value:
				db.Append(arrow.Date32(k.Int32Value))
			default:
				return mismatch(v)
			}
			return nil
		}, nil
	case iceberg.TimeType:
		tb := b.(*array.Time64Builder)
		return func(v *schema_pb.Value) error {
			switch k := v.Kind.(type) {
			case *schema_pb.Value_TimeValue:
				tb.Append(arrow.Time64(k.TimeValue.GetTimeMicros()))
			case *schema_pb.Value_Int64Value:
				tb.Append(arrow.Time64(k.Int64Value))
			default:
				return mismatch(v)
			}
			return nil
		}, nil
	case iceberg.DecimalType:
		scale := t.(iceberg.DecimalType).Scale()
		db := b.(*array.Decimal128Builder)
		return func(v *schema_pb.Value) error {
			k, ok := v.Kind.(*schema_pb.Value_DecimalValue)
			if !ok {
				return mismatch(v)
			}
			n, err := rescaleDecimal(k.DecimalValue, scale)
			if err != nil {
				return err
			}
			db.Append(n)
			return nil
		}, nil
	}
	return nil, fmt.Errorf("type %s is not a topic column type", t)
}

// rescaleDecimal reads a DecimalValue the way the rest of MQ does, its bytes
// a big-endian magnitude at its own scale, and moves it to the column's scale.
func rescaleDecimal(d *schema_pb.DecimalValue, scale int) (decimal128.Num, error) {
	n := new(big.Int).SetBytes(d.GetValue())
	switch shift := scale - int(d.GetScale()); {
	case shift > 0:
		n.Mul(n, new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(shift)), nil))
	case shift < 0:
		divisor := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(-shift)), nil)
		if new(big.Int).Rem(n, divisor).Sign() != 0 {
			return decimal128.Num{}, fmt.Errorf("decimal at scale %d loses digits at scale %d", d.GetScale(), scale)
		}
		n.Quo(n, divisor)
	}
	if n.BitLen() > 127 {
		return decimal128.Num{}, fmt.Errorf("decimal does not fit 128 bits")
	}
	return decimal128.FromBigInt(n), nil
}
