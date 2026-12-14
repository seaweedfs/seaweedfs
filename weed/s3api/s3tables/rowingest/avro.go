package rowingest

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
)

var avroMagic = []byte("Obj\x01")

// avroData is the decoding position within one block of an object container.
type avroData struct {
	buf []byte
	pos int
	row int
	// emptyItems counts items that took no bytes, which a declared count
	// could otherwise repeat without limit.
	emptyItems int
	out        *output
}

const maxEmptyItems = 1 << 20

var errAvroTruncated = errors.New("Avro data ends inside a value")

// avroRecord fills the children of a struct, through builderOf, from one
// record of the writer schema.
type avroRecord func(d *avroData, builderOf func(int) array.Builder) error

type avroReader func(d *avroData, b array.Builder) error

type avroValue func(d *avroData) (any, error)

// avroPlan reads records of one writer schema as rows of one table schema.
type avroPlan struct {
	read  avroRecord
	empty bool
	// symbolBytes is what the plan's enum readers keep. The rest of a plan
	// is one reader per table field the writer schema maps.
	symbolBytes int64
}

// decodeAvro reads one object container file: its header with the writer
// schema, then nonempty blocks up to the end of the payload.
func (v *Validator) decodeAvro(payload []byte, builder *array.RecordBuilder, planFor func([]byte) (*avroPlan, error)) (int, error) {
	d := &avroData{buf: payload}
	if !bytes.HasPrefix(payload, avroMagic) {
		return 0, &Error{Reason: "payload is not an Avro object container file"}
	}
	d.pos = len(avroMagic)
	meta, err := readAvroMetadata(d)
	if err != nil {
		return 0, err
	}
	codec := string(meta["avro.codec"])
	switch codec {
	case "", "null", "deflate":
	case "snappy":
		return 0, &Error{Reason: "Avro codec snappy is not supported yet; use null or deflate"}
	default:
		return 0, &Error{Reason: "Avro codec is not supported; use null or deflate"}
	}
	schemaText, ok := meta["avro.schema"]
	if !ok {
		return 0, &Error{Reason: "Avro file header has no writer schema"}
	}
	plan, err := planFor(schemaText)
	if err != nil {
		return 0, err
	}
	if len(payload)-d.pos < 16 {
		return 0, &Error{Reason: "Avro file header is truncated"}
	}
	sync := payload[d.pos : d.pos+16]
	d.pos += 16

	columns := func(i int) array.Builder { return builder.Field(i) }
	rows, decoded := 0, 0
	out := &output{}
	for d.pos < len(payload) {
		if bytes.HasPrefix(payload[d.pos:], avroMagic) {
			return 0, &Error{Reason: "payload holds more than one Avro object container file"}
		}
		count, err1 := d.readLong()
		size, err2 := d.readLong()
		if err1 != nil || err2 != nil || count < 0 || size < 0 || size > int64(len(payload)-d.pos) {
			return 0, rowError(rows+1, "", "malformed Avro block header")
		}
		if count == 0 {
			return 0, rowError(rows+1, "", "Avro block holds no rows")
		}
		if count > MaxRows-int64(rows) {
			return 0, rowError(MaxRows+1, "", "payload holds more than %d rows", MaxRows)
		}
		data := payload[d.pos : d.pos+int(size)]
		d.pos += int(size)
		if len(payload)-d.pos < 16 || !bytes.Equal(payload[d.pos:d.pos+16], sync) {
			return 0, rowError(rows+1, "", "Avro block is not followed by the file's sync marker")
		}
		d.pos += 16
		if codec == "deflate" {
			if data, err = inflate(data, MaxDecodedBytes-decoded); err != nil {
				return 0, rowError(rows+1, "", "%s", err.Error())
			}
		}
		decoded += len(data)
		if count > int64(len(data)) && !plan.empty {
			return 0, rowError(rows+1, "", "Avro block declares more rows than it holds")
		}
		if limit := (maxOutputBytes - out.bytes) / v.root.slot; count > limit {
			return 0, rowError(rows+int(limit)+1, "", "decoded rows exceed %d bytes; send fewer rows", maxOutputBytes)
		}
		block := &avroData{buf: data, emptyItems: d.emptyItems, out: out}
		for i := 0; i < int(count); i++ {
			block.row = rows + 1
			if err := out.charge(v.root.slot, block.row, ""); err != nil {
				return 0, err
			}
			start := block.pos
			if err := plan.read(block, columns); err != nil {
				return 0, avroRowError(err, block.row)
			}
			if block.pos == start {
				if block.emptyItems++; block.emptyItems > maxEmptyItems {
					return 0, rowError(block.row, "", "Avro block holds too many empty rows")
				}
			}
			rows++
		}
		if block.pos != len(block.buf) {
			return 0, rowError(rows, "", "Avro block has bytes after its last row")
		}
		d.emptyItems = block.emptyItems
	}
	if rows == 0 {
		return 0, &Error{Reason: "payload holds no rows"}
	}
	return rows, nil
}

func avroRowError(err error, row int) error {
	var e *Error
	if errors.As(err, &e) {
		return e
	}
	return rowError(row, "", "%s", err.Error())
}

func readAvroMetadata(d *avroData) (map[string][]byte, error) {
	meta := map[string][]byte{}
	bad := &Error{Reason: "malformed Avro file header"}
	for {
		count, err := d.readLong()
		if err != nil {
			return nil, bad
		}
		if count == 0 {
			return meta, nil
		}
		if count < 0 {
			if count == math.MinInt64 {
				return nil, bad
			}
			count = -count
			if _, err := d.readLong(); err != nil {
				return nil, bad
			}
		}
		if count > int64(len(d.buf)-d.pos) {
			return nil, bad
		}
		for ; count > 0; count-- {
			key, err1 := d.readBytes()
			value, err2 := d.readBytes()
			if err1 != nil || err2 != nil {
				return nil, bad
			}
			meta[string(key)] = value
		}
	}
}

func inflate(data []byte, limit int) ([]byte, error) {
	r := flate.NewReader(bytes.NewReader(data))
	defer r.Close()
	out, err := io.ReadAll(io.LimitReader(r, int64(limit)+1))
	if err != nil {
		return nil, errors.New("Avro block does not inflate")
	}
	if len(out) > limit {
		return nil, fmt.Errorf("decoded payload exceeds %d bytes", MaxDecodedBytes)
	}
	return out, nil
}

func (d *avroData) readLong() (int64, error) {
	var u uint64
	for shift := uint(0); shift < 70; shift += 7 {
		if d.pos >= len(d.buf) {
			return 0, errAvroTruncated
		}
		c := d.buf[d.pos]
		d.pos++
		if shift == 63 && c > 1 {
			return 0, errors.New("Avro varint overflows a long")
		}
		u |= uint64(c&0x7f) << shift
		if c < 0x80 {
			return int64(u>>1) ^ -int64(u&1), nil
		}
	}
	return 0, errors.New("Avro varint overflows a long")
}

func (d *avroData) readInt() (int32, error) {
	n, err := d.readLong()
	if err != nil {
		return 0, err
	}
	if n < math.MinInt32 || n > math.MaxInt32 {
		return 0, errors.New("Avro int is out of range")
	}
	return int32(n), nil
}

func (d *avroData) readFixed(n int) ([]byte, error) {
	if n > len(d.buf)-d.pos {
		return nil, errAvroTruncated
	}
	b := d.buf[d.pos : d.pos+n]
	d.pos += n
	return b, nil
}

func (d *avroData) readBytes() ([]byte, error) {
	n, err := d.readLong()
	if err != nil {
		return nil, err
	}
	if n < 0 || n > int64(len(d.buf)-d.pos) {
		return nil, errAvroTruncated
	}
	return d.readFixed(int(n))
}

func (d *avroData) readString() (string, error) {
	b, err := d.readBytes()
	if err != nil {
		return "", err
	}
	if !utf8.Valid(b) {
		return "", errors.New("Avro string is not valid UTF-8")
	}
	return string(b), nil
}

// readBlocks reads an array's or a map's blocks of items. Items that take no
// bytes count against maxEmptyItems, since only bytes bound the others.
func (d *avroData) readBlocks(empty bool, item func() error) error {
	for {
		count, err := d.readLong()
		if err != nil {
			return err
		}
		if count == 0 {
			return nil
		}
		if count < 0 {
			if count == math.MinInt64 {
				return errors.New("malformed Avro block count")
			}
			count = -count
			if _, err := d.readLong(); err != nil {
				return err
			}
		}
		if empty {
			if count > maxEmptyItems-int64(d.emptyItems) {
				return errors.New("Avro data holds too many empty items")
			}
			d.emptyItems += int(count)
		} else if count > int64(len(d.buf)-d.pos) {
			return errors.New("Avro block declares more items than it holds")
		}
		for ; count > 0; count-- {
			if err := item(); err != nil {
				return err
			}
		}
	}
}

// compileAvroPlan maps a writer schema onto the table's columns.
func (v *Validator) compileAvroPlan(schemaText []byte) (*avroPlan, error) {
	w, symbolBytes, err := parseAvroSchema(schemaText)
	if err != nil {
		return nil, &Error{Reason: err.Error()}
	}
	if w.kind != "record" {
		return nil, &Error{Reason: "writer schema must be a record"}
	}
	read, empty, err := compileAvroRecord(w, v.root)
	if err != nil {
		return nil, err
	}
	return &avroPlan{read: read, empty: empty, symbolBytes: symbolBytes}, nil
}

func schemaError(f *field, format string, args ...any) error {
	return &Error{Path: f.path, Reason: fmt.Sprintf(format, args...)}
}

// compileAvroRecord resolves each writer field by its field-id property,
// otherwise its iceberg-field-name property, otherwise its name. A column the
// writer schema leaves out takes its write-default or null in every row.
// Each step descends the table's finite schema, so a recursive writer
// schema cannot recurse without end.
func compileAvroRecord(w *avroType, f *field) (avroRecord, bool, error) {
	if w.logical != "" {
		return nil, false, schemaError(f, "Avro record with logical type %q does not fit %s", w.logical, f.typ)
	}
	type fieldRead struct {
		index int
		read  avroReader
	}
	reads := make([]fieldRead, 0, len(w.fields))
	mapped := make([]bool, len(f.children))
	empty := true
	for _, wf := range w.fields {
		child, err := resolveAvroField(wf, f)
		if err != nil {
			return nil, false, err
		}
		if mapped[child.index] {
			return nil, false, schemaError(child, "more than one writer field maps to this column")
		}
		mapped[child.index] = true
		read, childEmpty, err := compileAvroReader(wf.typ, child)
		if err != nil {
			return nil, false, err
		}
		empty = empty && childEmpty
		reads = append(reads, fieldRead{index: child.index, read: read})
	}
	var absent []*field
	for i, child := range f.children {
		if mapped[i] {
			continue
		}
		if child.required && child.writeDefault == nil {
			return nil, false, schemaError(child, "required field is missing from the writer schema")
		}
		absent = append(absent, child)
	}
	return func(d *avroData, builderOf func(int) array.Builder) error {
		for _, r := range reads {
			if err := r.read(d, builderOf(r.index)); err != nil {
				return err
			}
		}
		for _, child := range absent {
			if err := appendAbsent(child, builderOf(child.index), d.row, d.out); err != nil {
				return err
			}
		}
		return nil
	}, empty, nil
}

func resolveAvroField(wf *avroField, f *field) (*field, error) {
	if raw, ok := wf.props["field-id"]; ok {
		id, ok := propInt(raw)
		if !ok {
			return nil, &Error{Path: joinPath(f.path, wf.name), Reason: "writer field-id is not an integer"}
		}
		child, ok := f.byID[id]
		if !ok {
			return nil, &Error{Path: joinPath(f.path, wf.name), Reason: fmt.Sprintf("writer field-id %d is not a field here", id)}
		}
		return child, nil
	}
	name := wf.name
	if raw, ok := wf.props["iceberg-field-name"]; ok {
		if name, ok = raw.(string); !ok {
			return nil, &Error{Path: joinPath(f.path, wf.name), Reason: "writer iceberg-field-name is not a string"}
		}
	}
	child, ok := f.byName[name]
	if !ok {
		return nil, &Error{Path: joinPath(f.path, name), Reason: "writer field is not a column of the table"}
	}
	return child, nil
}

func propInt(v any) (int, bool) {
	n, ok := v.(json.Number)
	if !ok {
		return 0, false
	}
	i, err := n.Int64()
	return int(i), err == nil && i >= math.MinInt32 && i <= math.MaxInt32
}

// compileAvroReader reads a writer value of w into the builder of f. The
// second result reports a value that can take no bytes.
func compileAvroReader(w *avroType, f *field) (avroReader, bool, error) {
	if w.kind == "union" {
		return compileAvroUnion(w, f)
	}
	switch t := f.typ.(type) {
	case *iceberg.StructType:
		if w.kind != "record" {
			return nil, false, schemaError(f, "Avro %s does not fit %s", w, f.typ)
		}
		rec, empty, err := compileAvroRecord(w, f)
		if err != nil {
			return nil, false, err
		}
		return func(d *avroData, b array.Builder) error {
			sb := b.(*array.StructBuilder)
			sb.Append(true)
			return rec(d, sb.FieldBuilder)
		}, empty, nil
	case *iceberg.ListType:
		if w.kind != "array" || w.logical != "" {
			return nil, false, schemaError(f, "Avro %s does not fit %s", w, f.typ)
		}
		item, itemEmpty, err := compileAvroReader(w.items, f.elem)
		if err != nil {
			return nil, false, err
		}
		return func(d *avroData, b array.Builder) error {
			lb := b.(*array.ListBuilder)
			lb.Append(true)
			return d.readBlocks(itemEmpty, func() error {
				if err := d.out.charge(f.elem.slot, d.row, f.path); err != nil {
					return err
				}
				return item(d, lb.ValueBuilder())
			})
		}, false, nil
	case *iceberg.MapType:
		return compileAvroMap(w, f, t)
	}
	value, empty, err := compileAvroValue(w, f)
	if err != nil {
		return nil, false, err
	}
	return func(d *avroData, b array.Builder) error {
		v, err := value(d)
		if err != nil {
			return rowError(d.row, f.path, "%s", err.Error())
		}
		if err := d.out.charge(valueBytes(f, v), d.row, f.path); err != nil {
			return err
		}
		appendValue(b, v)
		return nil
	}, empty, nil
}

// compileAvroUnion takes only a union of "null" and one other type.
func compileAvroUnion(w *avroType, f *field) (avroReader, bool, error) {
	if len(w.branches) != 2 {
		return nil, false, schemaError(f, "Avro union must be of \"null\" and one other type")
	}
	nullIndex := -1
	for i, branch := range w.branches {
		if branch.kind == "null" {
			if !branch.bareNull {
				return nil, false, schemaError(f, "Avro union's null branch must be the string \"null\"")
			}
			nullIndex = i
		}
	}
	other := w.branches[1-max(nullIndex, 0)]
	if nullIndex < 0 || other.kind == "null" || other.kind == "union" {
		return nil, false, schemaError(f, "Avro union must be of \"null\" and one other type")
	}
	read, _, err := compileAvroReader(other, f)
	if err != nil {
		return nil, false, err
	}
	return func(d *avroData, b array.Builder) error {
		branch, err := d.readLong()
		if err != nil {
			return rowError(d.row, f.path, "%s", err.Error())
		}
		switch branch {
		case int64(nullIndex):
			if f.required {
				return rowError(d.row, f.path, "null for a required field")
			}
			b.AppendNull()
			return nil
		case int64(1 - nullIndex):
			return read(d, b)
		}
		return rowError(d.row, f.path, "Avro union branch is out of range")
	}, false, nil
}

// compileAvroMap takes an Avro map for string keys, or for any key type an
// array, with logical type map, of records whose first field is the key and
// second the value.
func compileAvroMap(w *avroType, f *field, t *iceberg.MapType) (avroReader, bool, error) {
	var key avroValue
	var valueType *avroType
	switch {
	case w.kind == "map" && w.logical == "":
		if _, ok := t.KeyType.(iceberg.StringType); !ok {
			return nil, false, schemaError(f, "an Avro map has string keys, which do not fit %s", t.KeyType)
		}
		key = func(d *avroData) (any, error) { return d.readString() }
		valueType = w.values
	case w.kind == "array" && w.logical == "map" && w.items.kind == "record" && len(w.items.fields) == 2:
		if w.items.fields[0].typ.kind == "union" {
			return nil, false, schemaError(f.key, "map key must not be nullable")
		}
		var err error
		if key, _, err = compileAvroValue(w.items.fields[0].typ, f.key); err != nil {
			return nil, false, err
		}
		valueType = w.items.fields[1].typ
	default:
		return nil, false, schemaError(f, "Avro %s does not fit %s", w, f.typ)
	}
	value, _, err := compileAvroReader(valueType, f.value)
	if err != nil {
		return nil, false, err
	}
	return func(d *avroData, b array.Builder) error {
		mb := b.(*array.MapBuilder)
		mb.Append(true)
		seen := map[any]struct{}{}
		return d.readBlocks(false, func() error {
			k, err := key(d)
			if err != nil {
				return rowError(d.row, f.key.path, "%s", err.Error())
			}
			id := keyIdentity(k)
			if _, dup := seen[id]; dup {
				return rowError(d.row, f.key.path, "duplicate map key")
			}
			seen[id] = struct{}{}
			if err := d.out.charge(f.key.slot+f.value.slot+valueBytes(f.key, k), d.row, f.path); err != nil {
				return err
			}
			appendValue(mb.KeyBuilder(), k)
			return value(d, mb.ItemBuilder())
		})
	}, false, nil
}

// compileAvroValue reads a primitive writer value as the value of f's type,
// accepting the Avro types and logical types the AWS mapping lists.
func compileAvroValue(w *avroType, f *field) (avroValue, bool, error) {
	mismatch := schemaError(f, "Avro %s does not fit %s", w, f.typ)
	plain := w.logical == ""
	switch t := f.typ.(type) {
	case iceberg.BooleanType:
		if w.kind == "boolean" && plain {
			return func(d *avroData) (any, error) {
				b, err := d.readFixed(1)
				if err != nil || b[0] > 1 {
					return nil, errors.New("Avro boolean is malformed")
				}
				return b[0] == 1, nil
			}, false, nil
		}
	case iceberg.Int32Type:
		if w.kind == "int" && plain {
			return func(d *avroData) (any, error) { return d.readInt() }, false, nil
		}
	case iceberg.Int64Type:
		if w.kind == "int" && plain {
			return func(d *avroData) (any, error) {
				n, err := d.readInt()
				return int64(n), err
			}, false, nil
		}
		if w.kind == "long" && plain {
			return func(d *avroData) (any, error) { return d.readLong() }, false, nil
		}
	case iceberg.Float32Type:
		if w.kind == "float" && plain {
			return func(d *avroData) (any, error) {
				b, err := d.readFixed(4)
				if err != nil {
					return nil, err
				}
				return math.Float32frombits(binary.LittleEndian.Uint32(b)), nil
			}, false, nil
		}
	case iceberg.Float64Type:
		if w.kind == "float" && plain {
			return func(d *avroData) (any, error) {
				b, err := d.readFixed(4)
				if err != nil {
					return nil, err
				}
				return float64(math.Float32frombits(binary.LittleEndian.Uint32(b))), nil
			}, false, nil
		}
		if w.kind == "double" && plain {
			return func(d *avroData) (any, error) {
				b, err := d.readFixed(8)
				if err != nil {
					return nil, err
				}
				return math.Float64frombits(binary.LittleEndian.Uint64(b)), nil
			}, false, nil
		}
	case iceberg.DecimalType:
		if w.logical != "decimal" || w.kind != "bytes" && w.kind != "fixed" {
			break
		}
		if w.scale > t.Scale() || w.precision-w.scale > t.Precision()-t.Scale() {
			return nil, false, schemaError(f, "Avro decimal(%d, %d) does not fit %s without loss", w.precision, w.scale, t)
		}
		raw := avroBytesReader(w)
		return func(d *avroData) (any, error) {
			b, err := raw(d)
			if err != nil {
				return nil, err
			}
			return rescaleDecimal(signedBigInt(b), w.scale, t.Precision(), t.Scale())
		}, false, nil
	case iceberg.DateType:
		if w.kind == "int" && w.logical == "date" {
			return func(d *avroData) (any, error) { return d.readInt() }, false, nil
		}
	case iceberg.TimeType:
		switch {
		case w.kind == "long" && w.logical == "time-micros":
			return timeOfDay(1), false, nil
		case w.kind == "int" && w.logical == "time-millis":
			return timeOfDay(1000), false, nil
		}
	case iceberg.TimestampType, iceberg.TimestampTzType:
		return compileAvroTimestamp(w, f)
	case iceberg.StringType:
		if w.kind == "string" && plain {
			return func(d *avroData) (any, error) { return d.readString() }, false, nil
		}
		if w.kind == "enum" {
			return func(d *avroData) (any, error) {
				i, err := d.readLong()
				if err != nil {
					return nil, err
				}
				if i < 0 || i >= int64(len(w.symbols)) {
					return nil, errors.New("Avro enum index is out of range")
				}
				return w.symbols[i], nil
			}, false, nil
		}
	case iceberg.UUIDType:
		switch {
		case w.kind == "fixed" && w.size == 16 && w.logical == "uuid":
			return func(d *avroData) (any, error) {
				b, err := d.readFixed(16)
				if err != nil {
					return nil, err
				}
				return [16]byte(b), nil
			}, false, nil
		case w.kind == "string" && w.logical == "uuid":
			return func(d *avroData) (any, error) {
				s, err := d.readString()
				if err != nil {
					return nil, err
				}
				return parseUUID(s)
			}, false, nil
		}
	case iceberg.BinaryType:
		if w.kind == "bytes" && plain {
			return func(d *avroData) (any, error) { return d.readBytes() }, false, nil
		}
	case iceberg.FixedType:
		if w.kind == "fixed" && w.size == t.Len() && (plain || w.logical == "uuid" && w.size == 16) {
			return func(d *avroData) (any, error) { return d.readFixed(w.size) }, w.size == 0, nil
		}
	}
	return nil, false, mismatch
}

func avroBytesReader(w *avroType) func(d *avroData) ([]byte, error) {
	if w.kind == "fixed" {
		return func(d *avroData) ([]byte, error) { return d.readFixed(w.size) }
	}
	return (*avroData).readBytes
}

// signedBigInt reads a big-endian two's-complement integer.
func signedBigInt(b []byte) *big.Int {
	n := new(big.Int).SetBytes(b)
	if len(b) > 0 && b[0]&0x80 != 0 {
		n.Sub(n, new(big.Int).Lsh(big.NewInt(1), uint(len(b))*8))
	}
	return n
}

func timeOfDay(unitMicros int64) avroValue {
	return func(d *avroData) (any, error) {
		n, err := d.readLong()
		if err != nil {
			return nil, err
		}
		if n < 0 || n >= microsPerDay/unitMicros {
			return nil, errors.New("Avro time is not a time of day")
		}
		return n * unitMicros, nil
	}
}

// compileAvroTimestamp tells an instant (timestamp-*) from a zone-less value
// (local-timestamp-*, or timestamp-* with adjust-to-utc false) and takes
// each only for the matching column.
func compileAvroTimestamp(w *avroType, f *field) (avroValue, bool, error) {
	_, withZone := f.typ.(iceberg.TimestampTzType)
	var unit, kind string
	switch w.logical {
	case "timestamp-millis", "timestamp-micros", "timestamp-nanos":
		unit, kind = w.logical[len("timestamp-"):], "instant"
		if w.adjustToUTC != nil && !*w.adjustToUTC {
			kind = "local"
		}
	case "local-timestamp-millis", "local-timestamp-micros", "local-timestamp-nanos":
		unit, kind = w.logical[len("local-timestamp-"):], "local"
	}
	if w.kind != "long" || unit == "" {
		return nil, false, schemaError(f, "Avro %s does not fit %s", w, f.typ)
	}
	if withZone != (kind == "instant") {
		return nil, false, schemaError(f, "Avro %s is a %s timestamp, which does not fit %s", w, kind, f.typ)
	}
	if unit == "nanos" {
		return nil, false, schemaError(f, "Avro %s holds nanoseconds, which %s would lose", w, f.typ)
	}
	scale := int64(1)
	if unit == "millis" {
		scale = 1000
	}
	return func(d *avroData) (any, error) {
		n, err := d.readLong()
		if err != nil {
			return nil, err
		}
		if n > math.MaxInt64/scale || n < math.MinInt64/scale {
			return nil, errors.New("Avro timestamp is out of range for microseconds")
		}
		return n * scale, nil
	}, false, nil
}
