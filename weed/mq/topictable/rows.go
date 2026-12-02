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
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Rows collects a topic's messages as rows of its table, columns in the
// table's current schema with its field ids, ready to write as one data file.
type Rows struct {
	schema     *arrow.Schema
	builder    *array.RecordBuilder
	columns    []columnAppender
	byName     map[string]bool
	schemaless bool
	size       int64
}

type columnAppender struct {
	name     string
	required bool
	append   valueAppender
}

// valueAppender checks one value, nil for null, against its column and
// returns what appends it, so a row that does not fit leaves no partial row.
type valueAppender func(*schema_pb.Value) (func(), error)

// NewRows lays rows out for a table with columns tableSchema. A schemaless
// topic's message goes into _value whole; a schematized one is a RecordValue
// whose fields fill the columns of the same name.
func NewRows(tableSchema *iceberg.Schema, schemaless bool) (*Rows, error) {
	arrowSchema, err := table.SchemaToArrowSchema(tableSchema, nil, true, false)
	if err != nil {
		return nil, err
	}
	r := &Rows{schema: arrowSchema, builder: array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema), byName: map[string]bool{}, schemaless: schemaless}
	for i, field := range tableSchema.Fields() {
		appendValue, err := newAppender(field.Type, r.builder.Field(i))
		if err != nil {
			r.builder.Release()
			return nil, fmt.Errorf("column %s: %w", field.Name, err)
		}
		r.columns = append(r.columns, columnAppender{name: field.Name, required: field.Required, append: appendValue})
		r.byName[field.Name] = true
	}
	if !r.byName[ValueColumn] {
		r.builder.Release()
		return nil, fmt.Errorf("table has no %s column for a message its columns cannot hold", ValueColumn)
	}
	return r, nil
}

// Append adds the row of entry, a message of the partition named partition.
// A schematized message whose value is empty or does not decode into the
// table's columns keeps its row: null record columns and its bytes in _value.
// A decoded one leaves _value null.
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
	commits, err := r.decoded(values, entry.Data)
	if err != nil {
		values[ValueColumn] = &schema_pb.Value{Kind: &schema_pb.Value_BytesValue{BytesValue: entry.Data}}
		if commits, err = r.prepare(values); err != nil {
			return fmt.Errorf("offset %d: %w", entry.Offset, err)
		}
	}
	for _, commit := range commits {
		commit()
	}
	r.size += int64(len(entry.Data) + len(entry.Key) + len(partition) + 32)
	return nil
}

// decoded prepares the row of a schematized message whose value is a
// RecordValue of the table's columns, every byte of it understood.
func (r *Rows) decoded(system map[string]*schema_pb.Value, data []byte) ([]func(), error) {
	if r.schemaless || len(data) == 0 {
		return nil, fmt.Errorf("no record")
	}
	record := &schema_pb.RecordValue{}
	if err := proto.Unmarshal(data, record); err != nil {
		return nil, err
	}
	if hasUnknownFields(record.ProtoReflect()) {
		return nil, fmt.Errorf("value holds fields a record does not")
	}
	values := make(map[string]*schema_pb.Value, len(system)+len(record.Fields))
	for name, value := range system {
		values[name] = value
	}
	for name, value := range record.Fields {
		// a row read back from mq.topic.compact's parquet keeps that file's system columns
		if name == TsNsColumn || name == KeyColumn || name == OffsetColumn {
			continue
		}
		if isReservedName(name) || !r.byName[name] {
			return nil, fmt.Errorf("record field %s is not a column", name)
		}
		values[name] = value
	}
	return r.prepare(values)
}

func (r *Rows) prepare(values map[string]*schema_pb.Value) ([]func(), error) {
	commits := make([]func(), 0, len(r.columns))
	for _, column := range r.columns {
		value := values[column.name]
		if column.required && isNull(value) {
			return nil, fmt.Errorf("required column %s has no value", column.name)
		}
		commit, err := column.append(value)
		if err != nil {
			return nil, fmt.Errorf("column %s: %w", column.name, err)
		}
		commits = append(commits, commit)
	}
	return commits, nil
}

// hasUnknownFields reports bytes a message parsed without understanding,
// which a value that only happens to parse as a RecordValue leaves.
func hasUnknownFields(m protoreflect.Message) bool {
	if len(m.GetUnknown()) > 0 {
		return true
	}
	found := false
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsMap():
			if fd.MapValue().Message() != nil {
				v.Map().Range(func(_ protoreflect.MapKey, mv protoreflect.Value) bool {
					found = hasUnknownFields(mv.Message())
					return !found
				})
			}
		case fd.IsList():
			if fd.Message() != nil {
				for i := 0; i < v.List().Len() && !found; i++ {
					found = hasUnknownFields(v.List().Get(i).Message())
				}
			}
		case fd.Message() != nil:
			found = hasUnknownFields(v.Message())
		}
		return !found
	})
	return found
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
		names := map[string]bool{}
		for i, field := range t.FieldList {
			child, err := newAppender(field.Type, sb.FieldBuilder(i))
			if err != nil {
				return nil, fmt.Errorf("%s: %w", field.Name, err)
			}
			children[i] = columnAppender{name: field.Name, required: field.Required, append: child}
			names[field.Name] = true
		}
		return func(v *schema_pb.Value) (func(), error) {
			if isNull(v) {
				return sb.AppendNull, nil
			}
			record := v.GetRecordValue()
			if record == nil {
				return nil, fmt.Errorf("%T is not a record", v.Kind)
			}
			for name := range record.Fields {
				if !names[name] {
					return nil, fmt.Errorf("record field %s is not in the struct", name)
				}
			}
			commits := make([]func(), len(children))
			for i, child := range children {
				value := record.Fields[child.name]
				if child.required && isNull(value) {
					return nil, fmt.Errorf("required field %s has no value", child.name)
				}
				commit, err := child.append(value)
				if err != nil {
					return nil, fmt.Errorf("%s: %w", child.name, err)
				}
				commits[i] = commit
			}
			return func() {
				sb.Append(true)
				for _, commit := range commits {
					commit()
				}
			}, nil
		}, nil
	case *iceberg.ListType:
		lb := b.(*array.ListBuilder)
		element, err := newAppender(t.Element, lb.ValueBuilder())
		if err != nil {
			return nil, err
		}
		return func(v *schema_pb.Value) (func(), error) {
			if isNull(v) {
				return lb.AppendNull, nil
			}
			list := v.GetListValue()
			if list == nil {
				return nil, fmt.Errorf("%T is not a list", v.Kind)
			}
			commits := make([]func(), len(list.Values))
			for i, item := range list.Values {
				if t.ElementRequired && isNull(item) {
					return nil, fmt.Errorf("list holds a null element")
				}
				commit, err := element(item)
				if err != nil {
					return nil, err
				}
				commits[i] = commit
			}
			return func() {
				lb.Append(true)
				for _, commit := range commits {
					commit()
				}
			}, nil
		}, nil
	}
	convert, err := primitiveAppender(t, b)
	if err != nil {
		return nil, err
	}
	return func(v *schema_pb.Value) (func(), error) {
		if isNull(v) {
			return b.AppendNull, nil
		}
		return convert(v)
	}, nil
}

// primitiveAppender takes the value kinds a field of a topic's record type
// holds for t, plus the widenings Iceberg's own type promotion allows.
func primitiveAppender(t iceberg.Type, b array.Builder) (valueAppender, error) {
	mismatch := func(v *schema_pb.Value) (func(), error) { return nil, fmt.Errorf("%T does not fit %s", v.Kind, t) }
	switch t.(type) {
	case iceberg.BooleanType:
		bb := b.(*array.BooleanBuilder)
		return func(v *schema_pb.Value) (func(), error) {
			if k, ok := v.Kind.(*schema_pb.Value_BoolValue); ok {
				return func() { bb.Append(k.BoolValue) }, nil
			}
			return mismatch(v)
		}, nil
	case iceberg.Int32Type:
		ib := b.(*array.Int32Builder)
		return func(v *schema_pb.Value) (func(), error) {
			if k, ok := v.Kind.(*schema_pb.Value_Int32Value); ok {
				return func() { ib.Append(k.Int32Value) }, nil
			}
			return mismatch(v)
		}, nil
	case iceberg.Int64Type:
		ib := b.(*array.Int64Builder)
		return func(v *schema_pb.Value) (func(), error) {
			switch k := v.Kind.(type) {
			case *schema_pb.Value_Int64Value:
				return func() { ib.Append(k.Int64Value) }, nil
			case *schema_pb.Value_Int32Value:
				return func() { ib.Append(int64(k.Int32Value)) }, nil
			}
			return mismatch(v)
		}, nil
	case iceberg.Float32Type:
		fb := b.(*array.Float32Builder)
		return func(v *schema_pb.Value) (func(), error) {
			if k, ok := v.Kind.(*schema_pb.Value_FloatValue); ok {
				return func() { fb.Append(k.FloatValue) }, nil
			}
			return mismatch(v)
		}, nil
	case iceberg.Float64Type:
		fb := b.(*array.Float64Builder)
		return func(v *schema_pb.Value) (func(), error) {
			switch k := v.Kind.(type) {
			case *schema_pb.Value_DoubleValue:
				return func() { fb.Append(k.DoubleValue) }, nil
			case *schema_pb.Value_FloatValue:
				return func() { fb.Append(float64(k.FloatValue)) }, nil
			}
			return mismatch(v)
		}, nil
	case iceberg.StringType:
		sb := b.(*array.StringBuilder)
		return func(v *schema_pb.Value) (func(), error) {
			switch k := v.Kind.(type) {
			case *schema_pb.Value_StringValue:
				return func() { sb.Append(k.StringValue) }, nil
			case *schema_pb.Value_BytesValue:
				return func() { sb.Append(string(k.BytesValue)) }, nil
			}
			return mismatch(v)
		}, nil
	case iceberg.BinaryType:
		bb := b.(*array.BinaryBuilder)
		return func(v *schema_pb.Value) (func(), error) {
			switch k := v.Kind.(type) {
			case *schema_pb.Value_BytesValue:
				return func() { bb.Append(k.BytesValue) }, nil
			case *schema_pb.Value_StringValue:
				return func() { bb.AppendString(k.StringValue) }, nil
			}
			return mismatch(v)
		}, nil
	case iceberg.TimestampTzType, iceberg.TimestampType:
		tb := b.(*array.TimestampBuilder)
		return func(v *schema_pb.Value) (func(), error) {
			switch k := v.Kind.(type) {
			case *schema_pb.Value_TimestampValue:
				return func() { tb.Append(arrow.Timestamp(k.TimestampValue.GetTimestampMicros())) }, nil
			case *schema_pb.Value_Int64Value:
				return func() { tb.Append(arrow.Timestamp(k.Int64Value)) }, nil
			}
			return mismatch(v)
		}, nil
	case iceberg.DateType:
		db := b.(*array.Date32Builder)
		return func(v *schema_pb.Value) (func(), error) {
			switch k := v.Kind.(type) {
			case *schema_pb.Value_DateValue:
				return func() { db.Append(arrow.Date32(k.DateValue.GetDaysSinceEpoch())) }, nil
			case *schema_pb.Value_Int32Value:
				return func() { db.Append(arrow.Date32(k.Int32Value)) }, nil
			}
			return mismatch(v)
		}, nil
	case iceberg.TimeType:
		tb := b.(*array.Time64Builder)
		return func(v *schema_pb.Value) (func(), error) {
			switch k := v.Kind.(type) {
			case *schema_pb.Value_TimeValue:
				return func() { tb.Append(arrow.Time64(k.TimeValue.GetTimeMicros())) }, nil
			case *schema_pb.Value_Int64Value:
				return func() { tb.Append(arrow.Time64(k.Int64Value)) }, nil
			}
			return mismatch(v)
		}, nil
	case iceberg.DecimalType:
		decimalType := t.(iceberg.DecimalType)
		db := b.(*array.Decimal128Builder)
		return func(v *schema_pb.Value) (func(), error) {
			k, ok := v.Kind.(*schema_pb.Value_DecimalValue)
			if !ok {
				return mismatch(v)
			}
			n, err := rescaleDecimal(k.DecimalValue, decimalType.Precision(), decimalType.Scale())
			if err != nil {
				return nil, err
			}
			return func() { db.Append(n) }, nil
		}, nil
	}
	return nil, fmt.Errorf("type %s is not a topic column type", t)
}

// maxDecimalBytes holds 38 digits and the 20 zeros a scale of 38 drops,
// the most a value that fits decimal(38, 18) can arrive as.
const maxDecimalBytes = 32

// rescaleDecimal reads a DecimalValue the way the rest of MQ does, its bytes
// a big-endian magnitude at its own scale, and moves it to the column's
// precision and scale. A publisher sets scale, precision and length, so they
// are bounded before any arithmetic sized by them.
func rescaleDecimal(d *schema_pb.DecimalValue, precision, scale int) (decimal128.Num, error) {
	if s := int(d.GetScale()); s > precision || s < -precision {
		return decimal128.Num{}, fmt.Errorf("decimal scale %d is beyond %d", s, precision)
	}
	if p := int(d.GetPrecision()); p > precision || p < 0 {
		return decimal128.Num{}, fmt.Errorf("decimal precision %d is beyond %d", p, precision)
	}
	if len(d.GetValue()) > maxDecimalBytes {
		return decimal128.Num{}, fmt.Errorf("decimal of %d bytes does not fit decimal(%d, %d)", len(d.GetValue()), precision, scale)
	}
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
	if n.CmpAbs(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(precision)), nil)) >= 0 {
		return decimal128.Num{}, fmt.Errorf("decimal has more than %d digits at scale %d", precision, scale)
	}
	return decimal128.FromBigInt(n), nil
}
