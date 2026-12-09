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
	writeDefault func(array.Builder)

	children []*field
	byName   map[string]*field
	byID     map[int]*field
	elem     *field
	key      *field
	value    *field
}

// NewValidator compiles schema, rejecting types an Iceberg v2 table cannot
// hold and nesting deeper than MaxDepth.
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
	default:
		if err := checkPrimitive(nf.Type); err != nil {
			return nil, &Error{Path: path, Reason: err.Error()}
		}
	}
	if nf.WriteDefault != nil {
		appendDefault, err := defaultAppender(f, nf.WriteDefault)
		if err != nil {
			return nil, &Error{Path: path, Reason: "write-default: " + err.Error()}
		}
		f.writeDefault = appendDefault
	}
	return f, nil
}

func checkPrimitive(t iceberg.Type) error {
	switch t := t.(type) {
	case iceberg.FixedType:
		if t.Len() == 0 {
			return fmt.Errorf("type %s has no bytes, which Parquet cannot store", t)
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
// null when it is optional.
func appendAbsent(f *field, b array.Builder, row int) error {
	switch {
	case f.writeDefault != nil:
		f.writeDefault(b)
	case f.required:
		return rowError(row, f.path, "required field is missing")
	default:
		b.AppendNull()
	}
	return nil
}
