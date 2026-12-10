package rowingest

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
)

// avroType is a parsed Avro writer schema node, with the attributes that
// matter for mapping it onto Iceberg fields.
type avroType struct {
	kind    string // a primitive name, record, enum, array, map, fixed or union
	logical string
	name    string
	// bareNull is a null written as the string "null", the only form a
	// union's null branch may take.
	bareNull    bool
	adjustToUTC *bool

	fields    []*avroField
	items     *avroType
	values    *avroType
	branches  []*avroType
	symbols   []string
	size      int
	precision int
	scale     int
}

type avroField struct {
	name  string
	typ   *avroType
	props map[string]any
}

var avroPrimitives = map[string]bool{
	"null": true, "boolean": true, "int": true, "long": true, "float": true, "double": true, "bytes": true, "string": true,
}

// maxAvroSchemaDepth bounds the writer schema's JSON nesting: a union and an
// array of key-value records each add levels to a field of the table.
const maxAvroSchemaDepth = 4*MaxDepth + 8

type avroSchemaParser struct {
	named map[string]*avroType
	// symbolBytes is what the enum symbols take, which a compiled plan
	// keeps whether or not a row uses them.
	symbolBytes int64
}

func parseAvroSchema(text []byte) (*avroType, int64, error) {
	dec := json.NewDecoder(bytes.NewReader(text))
	dec.UseNumber()
	var root any
	if err := dec.Decode(&root); err != nil {
		return nil, 0, errors.New("writer schema is not JSON")
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, 0, errors.New("writer schema has text after its JSON value")
	}
	p := &avroSchemaParser{named: map[string]*avroType{}}
	t, err := p.parse(root, "", 0)
	return t, p.symbolBytes, err
}

func (p *avroSchemaParser) parse(v any, namespace string, depth int) (*avroType, error) {
	if depth > maxAvroSchemaDepth {
		return nil, fmt.Errorf("writer schema nests deeper than %d levels", maxAvroSchemaDepth)
	}
	switch v := v.(type) {
	case string:
		if avroPrimitives[v] {
			return &avroType{kind: v, bareNull: v == "null"}, nil
		}
		return p.lookup(v, namespace)
	case []any:
		u := &avroType{kind: "union"}
		for _, branch := range v {
			t, err := p.parse(branch, namespace, depth+1)
			if err != nil {
				return nil, err
			}
			u.branches = append(u.branches, t)
		}
		return u, nil
	case map[string]any:
		return p.parseObject(v, namespace, depth)
	}
	return nil, errors.New("writer schema holds a value that is not a schema")
}

func (p *avroSchemaParser) lookup(name, namespace string) (*avroType, error) {
	if !strings.Contains(name, ".") && namespace != "" {
		if t, ok := p.named[namespace+"."+name]; ok {
			return t, nil
		}
	}
	if t, ok := p.named[name]; ok {
		return t, nil
	}
	return nil, fmt.Errorf("writer schema names undefined type %q", name)
}

func (p *avroSchemaParser) parseObject(m map[string]any, namespace string, depth int) (*avroType, error) {
	typeName, isName := m["type"].(string)
	if !isName {
		if _, ok := m["logicalType"]; ok {
			return nil, errors.New("writer schema puts a logical type on a nested type")
		}
		return p.parse(m["type"], namespace, depth+1)
	}
	t := &avroType{kind: typeName}
	if logical, ok := m["logicalType"]; ok {
		s, ok := logical.(string)
		if !ok {
			return nil, errors.New("writer schema has a logicalType that is not a string")
		}
		t.logical = s
	}
	if adjust, ok := m["adjust-to-utc"]; ok {
		b, ok := adjust.(bool)
		if !ok {
			return nil, errors.New("writer schema has an adjust-to-utc that is not a boolean")
		}
		t.adjustToUTC = &b
	}
	if t.logical == "decimal" {
		var err error
		if t.precision, err = schemaInt(m, "precision", -1); err != nil {
			return nil, err
		}
		if t.scale, err = schemaInt(m, "scale", 0); err != nil {
			return nil, err
		}
		if t.precision < 1 || t.scale < 0 || t.scale > t.precision {
			return nil, errors.New("writer schema has a decimal with an invalid precision or scale")
		}
	}
	switch typeName {
	case "null", "boolean", "int", "long", "float", "double", "bytes", "string":
		return t, nil
	case "array":
		items, err := p.parse(m["items"], namespace, depth+1)
		if err != nil {
			return nil, err
		}
		t.items = items
		return t, nil
	case "map":
		values, err := p.parse(m["values"], namespace, depth+1)
		if err != nil {
			return nil, err
		}
		t.values = values
		return t, nil
	case "record", "enum", "fixed":
		return p.parseNamed(t, m, namespace, depth)
	}
	if len(m) == 1 {
		return p.lookup(typeName, namespace)
	}
	return nil, fmt.Errorf("writer schema has unsupported type %q", typeName)
}

func (p *avroSchemaParser) parseNamed(t *avroType, m map[string]any, namespace string, depth int) (*avroType, error) {
	name, _ := m["name"].(string)
	if name == "" {
		return nil, fmt.Errorf("writer schema has a %s without a name", t.kind)
	}
	if i := strings.LastIndexByte(name, '.'); i >= 0 {
		namespace = name[:i]
	} else {
		if ns, ok := m["namespace"].(string); ok {
			namespace = ns
		}
		if namespace != "" {
			name = namespace + "." + name
		}
	}
	if _, dup := p.named[name]; dup {
		return nil, fmt.Errorf("writer schema defines %q twice", name)
	}
	t.name = name
	p.named[name] = t
	switch t.kind {
	case "fixed":
		size, err := schemaInt(m, "size", -1)
		if err != nil || size < 0 {
			return nil, errors.New("writer schema has a fixed without a valid size")
		}
		t.size = size
	case "enum":
		symbols, _ := m["symbols"].([]any)
		for _, s := range symbols {
			symbol, ok := s.(string)
			if !ok {
				return nil, errors.New("writer schema has an enum symbol that is not a string")
			}
			t.symbols = append(t.symbols, symbol)
			p.symbolBytes += int64(len(symbol)) + 16
		}
		if len(t.symbols) == 0 {
			return nil, errors.New("writer schema has an enum without symbols")
		}
	case "record":
		fields, ok := m["fields"].([]any)
		if !ok {
			return nil, errors.New("writer schema has a record without fields")
		}
		names := map[string]bool{}
		for _, raw := range fields {
			fm, ok := raw.(map[string]any)
			if !ok {
				return nil, errors.New("writer schema has a record field that is not an object")
			}
			fieldName, _ := fm["name"].(string)
			if fieldName == "" || names[fieldName] {
				return nil, errors.New("writer schema has a record field without a unique name")
			}
			names[fieldName] = true
			typ, err := p.parse(fm["type"], namespace, depth+1)
			if err != nil {
				return nil, err
			}
			t.fields = append(t.fields, &avroField{name: fieldName, typ: typ, props: fm})
		}
	}
	return t, nil
}

func schemaInt(m map[string]any, key string, missing int) (int, error) {
	v, ok := m[key]
	if !ok {
		if missing < 0 {
			return 0, fmt.Errorf("writer schema lacks %s", key)
		}
		return missing, nil
	}
	n, ok := v.(json.Number)
	if !ok {
		return 0, fmt.Errorf("writer schema has a %s that is not a number", key)
	}
	i, err := n.Int64()
	if err != nil || i < 0 || i > 1<<30 {
		return 0, fmt.Errorf("writer schema has an invalid %s", key)
	}
	return int(i), nil
}

func (t *avroType) String() string {
	if t.logical != "" {
		return t.kind + " (" + t.logical + ")"
	}
	return t.kind
}
