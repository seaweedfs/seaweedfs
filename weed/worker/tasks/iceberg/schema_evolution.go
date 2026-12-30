package iceberg

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"

	"github.com/apache/iceberg-go"
	"github.com/parquet-go/parquet-go"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// The bin-pack merge of a v1/v2 table whose data files spell its schema
// differently. A bin used to take the first file's Parquet schema as the
// writer's and refuse every file whose schema was not structurally identical
// ("cannot merge files with different schemas"). That refused:
//   - schema evolution: a column added to the table after some files were
//     written;
//   - one Iceberg schema written REQUIRED by one engine and OPTIONAL by another.
//
// The writer's schema is now the union of the bin's files' schemas, matched
// by Iceberg field id and computed before any row is written (schemaUnion),
// so every file converts into it in a single pass:
//   - the same field id carries the same name and type;
//   - the writer's column may be optional where the file's is required, never
//     the reverse;
//   - a writer column the file lacks must be optional, and reads as null.
//
// Anything else (a rename, a type change, the same name under different field
// ids, nested columns, no field ids) is refused as before.

// flatColumnsByFieldID is the schema's columns by Iceberg field id when every
// column is a top-level, non-repeated leaf with a field id of its own; ok is
// false otherwise.
func flatColumnsByFieldID(s *parquet.Schema) (map[int]parquet.Field, bool) {
	if s == nil {
		return nil, false
	}
	out := make(map[int]parquet.Field)
	for _, f := range s.Fields() {
		if !f.Leaf() || f.Repeated() || f.ID() <= 0 {
			return nil, false
		}
		if _, dup := out[f.ID()]; dup {
			return nil, false
		}
		out[f.ID()] = f
	}
	return out, true
}

// schemaCovers reports whether every row of a file written in source converts
// to target without losing or inventing a value (the rules above).
func schemaCovers(target, source *parquet.Schema) bool {
	targetCols, ok := flatColumnsByFieldID(target)
	if !ok {
		return false
	}
	sourceCols, ok := flatColumnsByFieldID(source)
	if !ok {
		return false
	}
	for id, s := range sourceCols {
		t, ok := targetCols[id]
		if !ok || t.Name() != s.Name() || !parquet.EqualTypes(t.Type(), s.Type()) {
			return false
		}
		if t.Required() && !s.Required() {
			return false
		}
	}
	for id, t := range targetCols {
		if _, ok := sourceCols[id]; !ok && !t.Optional() {
			return false
		}
	}
	return true
}

// schemaUnion folds a bin's file schemas into the writer schema the merge
// needs: every field id any file carries, in the order first seen, under the
// name and type all of its files agree on. A column is REQUIRED only when
// every file has it and spells it so; a file that lacks it or spells it
// optional reads and writes nulls there. A shared field id with a different
// name or type, or the same name under different field ids (a column dropped
// and re-added), is a conflict the merge refuses.
type schemaUnion struct {
	fields []unionField
	byID   map[int]int
	byName map[string]int
	folds  int
}

type unionField struct {
	field        parquet.Field // the field as first seen
	required     bool          // required in every file that carries it
	presentInAll bool          // present in every file folded so far
}

func (u *schemaUnion) fold(s *parquet.Schema, path string) error {
	cols, ok := flatColumnsByFieldID(s)
	if !ok {
		return fmt.Errorf("schema of %s does not key flat columns by field id", path)
	}
	if u.byID == nil {
		u.byID, u.byName = make(map[int]int), make(map[string]int)
	}
	for _, f := range s.Fields() {
		id, name := f.ID(), f.Name()
		if j, ok := u.byID[id]; ok {
			e := &u.fields[j]
			if e.field.Name() != name || !parquet.EqualTypes(e.field.Type(), f.Type()) {
				return fmt.Errorf("field id %d is %q in one file but %q in %s", id, e.field.Name(), name, path)
			}
			e.required = e.required && f.Required()
			continue
		}
		if _, ok := u.byName[name]; ok {
			return fmt.Errorf("column %q carries different field ids in %s", name, path)
		}
		u.byID[id], u.byName[name] = len(u.fields), id
		// A field folded in after the first schema is absent from every
		// file seen before it.
		u.fields = append(u.fields, unionField{field: f, required: f.Required(), presentInAll: u.folds == 0})
	}
	for i := range u.fields {
		if _, ok := cols[u.fields[i].field.ID()]; !ok {
			u.fields[i].presentInAll = false
		}
	}
	u.folds++
	return nil
}

// schema is the union as a writer schema; name and group give the root node
// (their Go type is never read: the merge writes parquet.Row values).
func (u *schemaUnion) schema(name string, group parquet.Node) *parquet.Schema {
	fields := make([]parquet.Field, len(u.fields))
	for i, e := range u.fields {
		fields[i] = e.field
		if !e.field.Optional() && !(e.required && e.presentInAll) {
			fields[i] = unionOptionalField{Node: parquet.Optional(e.field), name: e.field.Name()}
		}
	}
	return parquet.NewSchema(name, &orderedGroup{Node: group, fields: fields})
}

// unionOptionalField spells a field optional in the union schema when the
// file it came from wrote it required.
type unionOptionalField struct {
	parquet.Node
	name string
}

func (f unionOptionalField) Name() string                           { return f.name }
func (f unionOptionalField) Value(base reflect.Value) reflect.Value { return reflect.Value{} }

// widerSchemaError stops a merge that met a file whose schema covers the
// writer's: the bin is merged again with it.
type widerSchemaError struct {
	schema *parquet.Schema
	path   string
}

func (e *widerSchemaError) Error() string {
	return fmt.Sprintf("schema of %s is wider than the bin's writer schema", e.path)
}

// evolvedFileConversion is how a file of schema source joins a merge written
// in target: nil when they are equal, a conversion when target covers it, a
// *widerSchemaError when it covers target, else the merge's mismatch error.
func evolvedFileConversion(target, source *parquet.Schema, path string) (parquet.Conversion, error) {
	if schemasEqual(target, source) {
		return nil, nil
	}
	if schemaCovers(target, source) {
		conv, err := parquet.Convert(target, source)
		if err != nil {
			return nil, fmt.Errorf("schema of %s: %w", path, err)
		}
		return conv, nil
	}
	if schemaCovers(source, target) {
		return nil, &widerSchemaError{schema: source, path: path}
	}
	return nil, fmt.Errorf("schema mismatch in %s: cannot merge files with different schemas", path)
}

// errDifferentSchemas is a bin whose files the merge does not take as they are.
var errDifferentSchemas = errors.New("cannot merge files with different schemas")

// identitySources is the source columns of a spec's identity partition fields. A data file may leave such a column out
// (a migrated Hive table): readers then take its value from the file's partition, so a merge must not write null for it.
func identitySources(spec iceberg.PartitionSpec) []int {
	var out []int
	for _, field := range spec.Fields() {
		if _, ok := field.Transform.(iceberg.IdentityTransform); ok {
			out = append(out, field.SourceIDs...)
		}
	}
	return out
}

// evolvedLayoutFor is the layout of a merge whose files spell the table's columns in ways the merge otherwise refuses:
// a column renamed, moved, dropped (and its name taken by another) after some of them were written, on a v3 table also
// one added. It is nil when the merge takes the files as they are; those merges are unchanged. An error says why the
// files cannot be merged at all.
//
// Every value goes to the column that carries its file's field id, under the name and in the order the table's current
// schema gives it. A column the table no longer has is not written: no reader of the current schema can reach it. What
// could change a value is refused: a type that differs between files, a nested column its files do not all spell the
// same (or that some leave out and others require), a column without a field id, and a null standing in for a value the
// file leaves to its reader (an initial default, an identity partition's value).
func evolvedLayoutFor(ctx context.Context, client filer_pb.SeaweedFilerClient, bucketName, dataPath string,
	entries []iceberg.ManifestEntry, icebergSchema *iceberg.Schema, lineage bool, identity []int) (*lineageLayout, error) {
	schemas := make([]*parquet.Schema, 0, len(entries))
	for _, entry := range entries {
		source := entry.DataFile().FilePath()
		schema, err := parquetSchemaByIcebergPath(ctx, client, bucketName, dataPath, source)
		if err != nil {
			return nil, fmt.Errorf("schema of %s: %w", source, err)
		}
		if schema == nil {
			return nil, fmt.Errorf("no parquet schema found in %s", source)
		}
		schemas = append(schemas, schema)
	}
	mismatch := ""
	if lineage {
		layout, err := newLineageLayout(schemas[0])
		if err != nil {
			return nil, fmt.Errorf("schema of %s: %w", entries[0].DataFile().FilePath(), err)
		}
		for i, schema := range schemas {
			if _, err := layout.mapperFor(schema, lineageSource{}); err != nil {
				mismatch = entries[i].DataFile().FilePath()
				break
			}
		}
	} else {
		for i, schema := range schemas {
			if !schemasEqual(schemas[0], schema) {
				mismatch = entries[i].DataFile().FilePath()
				break
			}
		}
	}
	if mismatch == "" {
		return nil, nil
	}
	layout, err := newEvolvedLayout(schemas, icebergSchema, lineage, identity)
	if err != nil {
		return nil, fmt.Errorf("schema mismatch in %s: cannot merge files with different schemas: %w", mismatch, err)
	}
	return layout, nil
}

// newEvolvedLayout is evolvedLayoutFor's layout for files of these schemas, the first one the bin's first file's.
func newEvolvedLayout(schemas []*parquet.Schema, icebergSchema *iceberg.Schema, lineage bool, identity []int) (*lineageLayout, error) {
	if icebergSchema == nil {
		return nil, fmt.Errorf("the table's schema is not known")
	}
	files := make([]map[int]parquet.Field, len(schemas))
	for i, schema := range schemas {
		files[i] = make(map[int]parquet.Field)
		for _, f := range schema.Fields() {
			if lineage {
				kind, err := lineageKind(f)
				if err != nil {
					return nil, err
				}
				if kind != 0 {
					continue
				}
			}
			if f.Repeated() {
				return nil, fmt.Errorf("column %q is repeated", f.Name())
			}
			if f.ID() <= 0 {
				return nil, fmt.Errorf("column %q has no field id", f.Name())
			}
			if _, dup := files[i][f.ID()]; dup {
				return nil, fmt.Errorf("two columns have field id %d", f.ID())
			}
			files[i][f.ID()] = f
		}
	}
	var base []parquet.Field
	for _, column := range icebergSchema.Fields() {
		var first parquet.Field
		required, absent := true, false
		for _, file := range files {
			f, ok := file[column.ID]
			if !ok {
				absent = true
				continue
			}
			if first == nil {
				first = f
			} else if !first.Leaf() || !f.Leaf() {
				if !sameNested(first, f) {
					return nil, fmt.Errorf("the nested column %q is not the same in every file", column.Name)
				}
			} else if !parquet.EqualTypes(first.Type(), f.Type()) {
				return nil, fmt.Errorf("column %q has the type %s in one file and %s in another", column.Name, first.Type(), f.Type())
			}
			required = required && f.Required()
		}
		if first == nil {
			continue // no file has it: the merged file leaves it out as they do
		}
		if absent {
			if column.Required {
				return nil, fmt.Errorf("a file lacks the required column %q", column.Name)
			}
			if column.InitialDefault != nil {
				return nil, fmt.Errorf("a file lacks the column %q, which has an initial default", column.Name)
			}
			if holdsAnyField(column, identity) {
				return nil, fmt.Errorf("a file lacks the column %q, whose value is in its partition", column.Name)
			}
		}
		if absent && !first.Leaf() && !first.Optional() {
			return nil, fmt.Errorf("a file lacks the nested column %q, which others require", column.Name)
		}
		node := parquet.Node(first)
		if !first.Leaf() {
			// as its files spell it
		} else if !first.Optional() && (absent || !required) {
			node = parquet.Optional(first)
		}
		base = append(base, evolvedField{Node: node, name: column.Name})
	}
	if len(base) == 0 {
		return nil, fmt.Errorf("the files share no column with the table")
	}
	layout := layoutOf(schemas[0], base, lineage)
	layout.byID = make(map[int]int, len(base))
	for i, f := range base {
		layout.byID[f.ID()] = i
	}
	return layout, nil
}

// sameNested: two spellings of a nested column whose values and levels mean the same. A field id only one of them has
// is a difference: the merged file would lose it, or take in a field that was dropped and its name used again.
func sameNested(a, b parquet.Field) bool {
	return !a.Leaf() && !b.Leaf() && a.Optional() == b.Optional() && parquet.EqualNodes(a, b) && sameFieldIDs(a, b)
}

// sameFieldIDs: two nodes of one structure have the same field ids, and lack them at the same places.
func sameFieldIDs(a, b parquet.Node) bool {
	if max(a.ID(), 0) != max(b.ID(), 0) {
		return false
	}
	if a.Leaf() || b.Leaf() {
		return a.Leaf() == b.Leaf()
	}
	return slices.EqualFunc(a.Fields(), b.Fields(), func(x, y parquet.Field) bool { return x.Name() == y.Name() && sameFieldIDs(x, y) })
}

// holdsAnyField: the column is one of the fields ids name, or a struct that holds one.
func holdsAnyField(column iceberg.NestedField, ids []int) bool {
	if slices.Contains(ids, column.ID) {
		return true
	}
	nested, ok := column.Type.(*iceberg.StructType)
	return ok && slices.ContainsFunc(nested.FieldList, func(f iceberg.NestedField) bool { return holdsAnyField(f, ids) })
}

// evolvedField is a column under the table's current name.
type evolvedField struct {
	parquet.Node
	name string
}

func (f evolvedField) Name() string                           { return f.name }
func (f evolvedField) Value(base reflect.Value) reflect.Value { return reflect.Value{} }
