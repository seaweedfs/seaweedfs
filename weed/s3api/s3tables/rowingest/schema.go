package rowingest

import (
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

// Validator checks payloads against one schema of one table. It is
// immutable, so a cache shares it between requests.
type Validator struct {
	schema      *iceberg.Schema
	arrowSchema *arrow.Schema
	root        *field
}

// field is one Iceberg field with what its values need: index is its
// position among its parent's children, which is also its Arrow child.
type field struct {
	id       int
	index    int
	name     string
	path     string
	required bool
	typ      iceberg.Type

	// writeDefault appends the field's write-default; nil when it has none.
	// defaultBytes is what it adds beyond the field's slot.
	writeDefault func(array.Builder)
	defaultBytes int64
	// slot is the bytes one value takes in fixed-width and offset buffers,
	// null or not: a struct's is the sum of its children's.
	slot int64
	// width is slot plus every slot inside the field's lists and maps.
	width int64
	// variable marks a string or binary field, whose value bytes add to it.
	variable bool

	children []*field
	byName   map[string]*field
	byID     map[int]*field
	elem     *field
	key      *field
	value    *field
}

// NewValidator compiles schema, rejecting types an Iceberg v2 table cannot
// hold, nesting deeper than MaxDepth and columns wider than MaxSchemaWidth.
func NewValidator(schema *iceberg.Schema) (*Validator, error) {
	if schema.NumFields() == 0 {
		return nil, &Error{Reason: "schema has no columns"}
	}
	st := schema.AsStruct()
	root, err := compileStruct(&field{typ: &st}, schema.Fields(), 0)
	if err != nil {
		return nil, err
	}
	arrowSchema, err := table.SchemaToArrowSchema(schema, nil, true, false)
	if err != nil {
		return nil, err
	}
	return &Validator{schema: schema, arrowSchema: arrowSchema, root: root}, nil
}

// Schema is the Iceberg schema the validator checks against.
func (v *Validator) Schema() *iceberg.Schema { return v.schema }

// ArrowSchema is the schema of every batch Decode returns.
func (v *Validator) ArrowSchema() *arrow.Schema { return v.arrowSchema }

func compileStruct(f *field, fields []iceberg.NestedField, depth int) (*field, error) {
	f.byName = make(map[string]*field, len(fields))
	f.byID = make(map[int]*field, len(fields))
	for i, nf := range fields {
		child, err := compileField(nf, i, joinPath(f.path, nf.Name), depth+1)
		if err != nil {
			return nil, err
		}
		f.children = append(f.children, child)
		f.byName[child.name] = child
		f.byID[child.id] = child
		f.slot += child.slot
		if f.width += child.width; f.width > MaxSchemaWidth {
			return nil, &Error{Path: child.path, Reason: fmt.Sprintf("columns are wider than %d bytes in total", MaxSchemaWidth)}
		}
	}
	return f, nil
}

func compileField(nf iceberg.NestedField, index int, path string, depth int) (*field, error) {
	if depth > MaxDepth {
		return nil, &Error{Path: path, Reason: fmt.Sprintf("schema nests deeper than %d levels", MaxDepth)}
	}
	f := &field{id: nf.ID, index: index, name: nf.Name, path: path, required: nf.Required, typ: nf.Type}
	switch t := nf.Type.(type) {
	case *iceberg.StructType:
		if len(t.FieldList) == 0 {
			return nil, &Error{Path: path, Reason: "struct has no fields, which Parquet cannot store"}
		}
		if _, err := compileStruct(f, t.FieldList, depth); err != nil {
			return nil, err
		}
	case *iceberg.ListType:
		elem, err := compileField(t.ElementField(), 0, path+".element", depth+1)
		if err != nil {
			return nil, err
		}
		f.elem = elem
		f.slot, f.width = offsetBytes, offsetBytes+elem.width
	case *iceberg.MapType:
		key, err := compileField(t.KeyField(), 0, path+".key", depth+1)
		if err != nil {
			return nil, err
		}
		if !isPrimitive(key.typ) {
			return nil, &Error{Path: path, Reason: "a map key must be a primitive type"}
		}
		value, err := compileField(t.ValueField(), 1, path+".value", depth+1)
		if err != nil {
			return nil, err
		}
		f.key, f.value = key, value
		f.slot, f.width = offsetBytes, offsetBytes+key.width+value.width
	default:
		if err := checkPrimitive(nf.Type); err != nil {
			return nil, &Error{Path: path, Reason: err.Error()}
		}
		f.slot, f.variable = primitiveSlot(nf.Type)
		f.width = f.slot
	}
	if nf.WriteDefault != nil {
		appendDefault, size, err := defaultAppender(f, nf.WriteDefault)
		if err != nil {
			return nil, &Error{Path: path, Reason: "write-default: " + err.Error()}
		}
		f.writeDefault, f.defaultBytes = appendDefault, size
	}
	return f, nil
}

func checkPrimitive(t iceberg.Type) error {
	switch t := t.(type) {
	case iceberg.FixedType:
		if t.Len() == 0 {
			return fmt.Errorf("type %s has no bytes, which Parquet cannot store", t)
		}
		if t.Len() > MaxSchemaWidth {
			return fmt.Errorf("type %s is wider than %d bytes", t, MaxSchemaWidth)
		}
		return nil
	case iceberg.BooleanType, iceberg.Int32Type, iceberg.Int64Type, iceberg.Float32Type, iceberg.Float64Type,
		iceberg.DecimalType, iceberg.DateType, iceberg.TimeType, iceberg.TimestampType, iceberg.TimestampTzType,
		iceberg.StringType, iceberg.UUIDType, iceberg.BinaryType:
		return nil
	case iceberg.TimestampNsType, iceberg.TimestampTzNsType, iceberg.VariantType, iceberg.GeometryType,
		iceberg.GeographyType, iceberg.UnknownType:
		return fmt.Errorf("type %s needs an Iceberg v3 table and is not supported yet", t)
	}
	return fmt.Errorf("type %s is not supported", t)
}

const offsetBytes = 4

// primitiveSlot is a primitive's fixed width in its Arrow buffer, a boolean
// rounded up to a byte, and whether its value bytes come on top.
func primitiveSlot(t iceberg.Type) (int64, bool) {
	switch t := t.(type) {
	case iceberg.BooleanType:
		return 1, false
	case iceberg.Int32Type, iceberg.Float32Type, iceberg.DateType:
		return 4, false
	case iceberg.DecimalType, iceberg.UUIDType:
		return 16, false
	case iceberg.FixedType:
		return int64(t.Len()), false
	case iceberg.StringType, iceberg.BinaryType:
		return offsetBytes, true
	}
	return 8, false
}

// valueBytes is what a parsed value of f adds beyond its slot.
func valueBytes(f *field, v any) int64 {
	if !f.variable {
		return 0
	}
	switch v := v.(type) {
	case string:
		return int64(len(v))
	case []byte:
		return int64(len(v))
	}
	return 0
}

func isPrimitive(t iceberg.Type) bool {
	switch t.(type) {
	case *iceberg.StructType, *iceberg.ListType, *iceberg.MapType:
		return false
	}
	return true
}

func joinPath(parent, name string) string {
	if parent == "" {
		return name
	}
	return parent + "." + name
}

// appendAbsent fills a field a row leaves out: its write-default, otherwise
// null when it is optional. Its slot is charged with its parent's.
func appendAbsent(f *field, b array.Builder, row int, out *output) error {
	switch {
	case f.writeDefault != nil:
		if err := out.charge(f.defaultBytes, row, f.path); err != nil {
			return err
		}
		f.writeDefault(b)
	case f.required:
		return rowError(row, f.path, "required field is missing")
	default:
		b.AppendNull()
	}
	return nil
}
