package rowingest

import (
	"fmt"
	"net/url"
	"strings"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/iceberg-go"
)

// Partition is one distinct partition tuple of a batch.
type Partition struct {
	// Values maps each partition field ID to its transformed value, nil
	// for null.
	Values map[int]any
	// Path is the tuple as the spec's partition path, name=value per field.
	Path string
}

// Partitioner computes partition tuples with one spec bound to one schema.
type Partitioner struct {
	spec   iceberg.PartitionSpec
	fields []partitionSource
}

type partitionSource struct {
	field      iceberg.PartitionField
	path       []int // column index, then struct child indexes
	sourcePath string
	resultType iceberg.Type
}

// NewPartitioner binds spec's source fields and transforms to schema. A
// source must be a primitive reached through structs only.
func NewPartitioner(schema *iceberg.Schema, spec iceberg.PartitionSpec) (*Partitioner, error) {
	p := &Partitioner{spec: spec}
	for _, pf := range spec.Fields() {
		if len(pf.SourceIDs) > 1 {
			return nil, &Error{Reason: fmt.Sprintf("partition field %s has more than one source, which needs Iceberg v3", pf.Name)}
		}
		path, names, typ, ok := structPath(schema.Fields(), pf.FirstSourceID())
		if !ok {
			return nil, &Error{Reason: fmt.Sprintf("partition field %s has no source column outside lists and maps", pf.Name)}
		}
		sourcePath := strings.Join(names, ".")
		if !pf.Transform.CanTransform(typ) {
			return nil, &Error{Path: sourcePath, Reason: fmt.Sprintf("partition transform %s does not apply to %s", pf.Transform, typ)}
		}
		p.fields = append(p.fields, partitionSource{field: pf, path: path, sourcePath: sourcePath, resultType: pf.Transform.ResultType(typ)})
	}
	return p, nil
}

func structPath(fields []iceberg.NestedField, id int) ([]int, []string, iceberg.Type, bool) {
	for i, f := range fields {
		if f.ID == id {
			return []int{i}, []string{f.Name}, f.Type, isPrimitive(f.Type)
		}
		if st, ok := f.Type.(*iceberg.StructType); ok {
			if path, names, typ, ok := structPath(st.FieldList, id); ok {
				return append([]int{i}, path...), append([]string{f.Name}, names...), typ, true
			}
		}
	}
	return nil, nil, nil, false
}

// Assign sets each row's partition tuple, rejecting a batch with more than
// MaxPartitionTuples distinct tuples or a formatted value longer than
// MaxPartitionValueLength characters.
func (p *Partitioner) Assign(b *Batch) error {
	b.Partitions, b.RowPartition = nil, make([]int, b.Rows)
	index := map[string]int{}
	var key strings.Builder
	values := make([]any, len(p.fields))
	human := make([]string, len(p.fields))
	for row := 0; row < b.Rows; row++ {
		key.Reset()
		for i, src := range p.fields {
			value, err := src.value(b.Record, row)
			if err != nil {
				return rowError(row+1, src.sourcePath, "%s", err.Error())
			}
			values[i] = nil
			if value == nil {
				key.WriteString("n;")
				human[i] = "null"
				continue
			}
			values[i] = value.Any()
			human[i] = src.field.Transform.ToHumanString(src.resultType, values[i])
			if utf8.RuneCountInString(human[i]) > MaxPartitionValueLength {
				return rowError(row+1, src.sourcePath, "partition field %s has a value longer than %d characters", src.field.Name, MaxPartitionValueLength)
			}
			encoded, err := value.MarshalBinary()
			if err != nil {
				return rowError(row+1, src.sourcePath, "partition field %s: %s", src.field.Name, err.Error())
			}
			fmt.Fprintf(&key, "v%d:%s;", len(encoded), encoded)
		}
		k := key.String()
		i, ok := index[k]
		if !ok {
			if len(b.Partitions) == MaxPartitionTuples {
				return rowError(row+1, "", "payload spans more than %d partitions", MaxPartitionTuples)
			}
			i = len(b.Partitions)
			index[k] = i
			b.Partitions = append(b.Partitions, p.partition(values, human))
		}
		b.RowPartition[row] = i
	}
	return nil
}

func (p *Partitioner) partition(values []any, human []string) Partition {
	out := Partition{Values: make(map[int]any, len(p.fields))}
	parts := make([]string, len(p.fields))
	for i, src := range p.fields {
		out.Values[src.field.FieldID] = values[i]
		parts[i] = src.field.EscapedName() + "=" + url.QueryEscape(human[i])
	}
	out.Path = strings.Join(parts, "/")
	return out
}

// value is the transformed partition value of row, nil when null.
func (src *partitionSource) value(rec arrow.RecordBatch, row int) (iceberg.Literal, error) {
	switch src.field.Transform.(type) {
	case iceberg.VoidTransform, *iceberg.VoidTransform:
		return nil, nil
	}
	arr := rec.Column(src.path[0])
	for _, child := range src.path[1:] {
		if arr.IsNull(row) {
			return nil, nil
		}
		arr = arr.(*array.Struct).Field(child)
	}
	if arr.IsNull(row) {
		return nil, nil
	}
	out := src.field.Transform.Apply(iceberg.Optional[iceberg.Literal]{Val: literalAt(arr, row), Valid: true})
	if !out.Valid {
		return nil, fmt.Errorf("partition transform %s does not apply", src.field.Transform)
	}
	return out.Val, nil
}

func literalAt(arr arrow.Array, i int) iceberg.Literal {
	switch a := arr.(type) {
	case *array.Boolean:
		return iceberg.NewLiteral(a.Value(i))
	case *array.Int32:
		return iceberg.NewLiteral(a.Value(i))
	case *array.Int64:
		return iceberg.NewLiteral(a.Value(i))
	case *array.Float32:
		return iceberg.NewLiteral(a.Value(i))
	case *array.Float64:
		return iceberg.NewLiteral(a.Value(i))
	case *array.Date32:
		return iceberg.NewLiteral(iceberg.Date(a.Value(i)))
	case *array.Time64:
		return iceberg.NewLiteral(iceberg.Time(a.Value(i)))
	case *array.Timestamp:
		return iceberg.NewLiteral(iceberg.Timestamp(a.Value(i)))
	case *array.String:
		return iceberg.NewLiteral(a.Value(i))
	case *array.Binary:
		return iceberg.NewLiteral(a.Value(i))
	case *array.FixedSizeBinary:
		return iceberg.FixedLiteral(a.Value(i))
	case *extensions.UUIDArray:
		return iceberg.NewLiteral(a.Value(i))
	case *array.Decimal128:
		return iceberg.NewLiteral(iceberg.Decimal{Val: a.Value(i), Scale: int(a.DataType().(*arrow.Decimal128Type).Scale)})
	}
	panic(fmt.Sprintf("rowingest: no partition literal for %T", arr))
}
