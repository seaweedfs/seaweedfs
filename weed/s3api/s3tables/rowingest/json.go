package rowingest

import (
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"io"
	"strconv"
	"strings"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
)

var utf8BOM = []byte{0xEF, 0xBB, 0xBF}

// decodeJSON reads UTF-8 NDJSON: one object per LF-terminated line, the last
// LF optional, each object a row whose keys are exact column names.
func (v *Validator) decodeJSON(payload []byte, builder *array.RecordBuilder) (int, error) {
	if bytes.HasPrefix(payload, utf8BOM) {
		return 0, rowError(1, "", "payload starts with a byte order mark")
	}
	if len(payload) == 0 {
		return 0, &Error{Reason: "payload holds no rows"}
	}
	body := bytes.TrimSuffix(payload, []byte{'\n'})
	rows := bytes.Count(body, []byte{'\n'}) + 1
	if rows > MaxRows {
		return 0, rowError(MaxRows+1, "", "payload holds more than %d rows", MaxRows)
	}
	if limit := maxOutputBytes / v.root.slot; int64(rows) > limit {
		return 0, rowError(int(limit)+1, "", "decoded rows exceed %d bytes; send fewer rows", maxOutputBytes)
	}
	r := &jsonRow{reader: bytes.NewReader(nil)}
	r.dec = jsontext.NewDecoder(r.reader)
	for {
		i := bytes.IndexByte(body, '\n')
		line := body
		if i >= 0 {
			line = body[:i]
		}
		if err := r.readLine(v.root, builder, line); err != nil {
			return 0, err
		}
		if i < 0 {
			break
		}
		body = body[i+1:]
	}
	return r.row, nil
}

type jsonRow struct {
	reader *bytes.Reader
	dec    *jsontext.Decoder
	row    int
	out    output
}

func (r *jsonRow) readLine(root *field, builder *array.RecordBuilder, line []byte) error {
	r.row++
	switch {
	case len(line) == 0:
		return rowError(r.row, "", "blank line")
	case line[len(line)-1] == '\r':
		return rowError(r.row, "", "row ends with a carriage return; separate rows with a line feed only")
	case line[0] != '{' || line[len(line)-1] != '}':
		return rowError(r.row, "", "row must be one JSON object with no whitespace before or after it")
	}
	if err := r.out.charge(root.slot, r.row, ""); err != nil {
		return err
	}
	r.reader.Reset(line)
	r.dec.Reset(r.reader)
	if err := r.expect('{', root.path); err != nil {
		return err
	}
	if err := r.readFields(root, func(i int) array.Builder { return builder.Field(i) }); err != nil {
		return err
	}
	if _, err := r.dec.ReadToken(); err != io.EOF {
		return rowError(r.row, "", "row holds more than one JSON value")
	}
	return nil
}

// readFields reads the members of an object, its '{' already read, into the
// children of f, then fills the children the object leaves out.
func (r *jsonRow) readFields(f *field, builderOf func(int) array.Builder) error {
	seen := make([]bool, len(f.children))
	for {
		tok, err := r.dec.ReadToken()
		if err != nil {
			return r.syntaxError(err, f.path)
		}
		if tok.Kind() == '}' {
			break
		}
		name := tok.String()
		child, ok := f.byName[name]
		if !ok {
			return r.unknownField(f, name)
		}
		if seen[child.index] {
			return rowError(r.row, child.path, "set more than once")
		}
		seen[child.index] = true
		if err := r.readValue(child, builderOf(child.index)); err != nil {
			return err
		}
	}
	for i, child := range f.children {
		if !seen[i] {
			if err := appendAbsent(child, builderOf(i), r.row, &r.out); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *jsonRow) unknownField(f *field, name string) error {
	for _, child := range f.children {
		if strings.EqualFold(child.name, name) {
			return rowError(r.row, child.path, "key differs in case from the column name")
		}
	}
	return rowError(r.row, f.path, "holds a key that is not in the table schema")
}

func (r *jsonRow) readValue(f *field, b array.Builder) error {
	if r.dec.PeekKind() == 'n' {
		if _, err := r.dec.ReadToken(); err != nil {
			return r.syntaxError(err, f.path)
		}
		if f.required {
			return rowError(r.row, f.path, "null for a required field")
		}
		b.AppendNull()
		return nil
	}
	switch f.typ.(type) {
	case *iceberg.StructType:
		if err := r.expect('{', f.path); err != nil {
			return err
		}
		sb := b.(*array.StructBuilder)
		sb.Append(true)
		return r.readFields(f, sb.FieldBuilder)
	case *iceberg.ListType:
		if err := r.expect('[', f.path); err != nil {
			return err
		}
		lb := b.(*array.ListBuilder)
		lb.Append(true)
		for r.dec.PeekKind() != ']' {
			if err := r.out.charge(f.elem.slot, r.row, f.path); err != nil {
				return err
			}
			if err := r.readValue(f.elem, lb.ValueBuilder()); err != nil {
				return err
			}
		}
		_, err := r.dec.ReadToken()
		return r.syntaxError(err, f.path)
	case *iceberg.MapType:
		return r.readMap(f, b.(*array.MapBuilder))
	}
	tok, err := r.dec.ReadToken()
	if err != nil {
		return r.syntaxError(err, f.path)
	}
	kind := textKind(tok.Kind())
	if kind != textString && kind != textNumber && kind != textTrue && kind != textFalse {
		return rowError(r.row, f.path, "expects a JSON scalar for %s", f.typ)
	}
	value, err := parseText(f.typ, kind, tok.String())
	if err != nil {
		return rowError(r.row, f.path, "%s", err.Error())
	}
	if err := r.out.charge(valueBytes(f, value), r.row, f.path); err != nil {
		return err
	}
	appendValue(b, value)
	return nil
}

// readMap reads a map written as an object, each member name a key in the
// string form of the key type. Keys equal in value are duplicates.
func (r *jsonRow) readMap(f *field, mb *array.MapBuilder) error {
	if err := r.expect('{', f.path); err != nil {
		return err
	}
	mb.Append(true)
	seen := map[any]struct{}{}
	for {
		tok, err := r.dec.ReadToken()
		if err != nil {
			return r.syntaxError(err, f.path)
		}
		if tok.Kind() == '}' {
			return nil
		}
		key, err := parseString(f.key.typ, tok.String())
		if err != nil {
			return rowError(r.row, f.key.path, "%s", err.Error())
		}
		id := keyIdentity(key)
		if _, dup := seen[id]; dup {
			return rowError(r.row, f.key.path, "duplicate map key")
		}
		seen[id] = struct{}{}
		if err := r.out.charge(f.key.slot+f.value.slot+valueBytes(f.key, key), r.row, f.path); err != nil {
			return err
		}
		appendValue(mb.KeyBuilder(), key)
		if err := r.readValue(f.value, mb.ItemBuilder()); err != nil {
			return err
		}
	}
}

func (r *jsonRow) expect(kind jsontext.Kind, path string) error {
	tok, err := r.dec.ReadToken()
	if err != nil {
		return r.syntaxError(err, path)
	}
	if tok.Kind() != kind {
		want := map[jsontext.Kind]string{'{': "an object", '[': "an array"}[kind]
		return rowError(r.row, path, "expects %s", want)
	}
	return nil
}

// syntaxError reports malformed JSON by its byte offset only: the decoder's
// own message can quote the payload.
func (r *jsonRow) syntaxError(err error, path string) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, jsontext.ErrDuplicateName) {
		return rowError(r.row, path, "duplicate key")
	}
	offset := ""
	var se *jsontext.SyntacticError
	if errors.As(err, &se) {
		offset = " at byte " + strconv.FormatInt(se.ByteOffset, 10)
	}
	if err == io.EOF || errors.Is(err, io.ErrUnexpectedEOF) {
		return rowError(r.row, path, "truncated JSON")
	}
	return rowError(r.row, path, "malformed JSON%s", offset)
}
