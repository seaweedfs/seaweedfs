package s3tables

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"hash/maphash"

	"github.com/twmb/avro"
	"github.com/twmb/avro/atype"
	"github.com/twmb/avro/ocf"
)

const (
	avroSyncMarkerSize = 16

	// Real manifests stay far below these. The Avro schema grows by about 100
	// bytes for each partition field.
	maxManifestSchemaSize        = 128 << 10
	maxManifestSchemaDepth       = 64
	maxManifestPartitionSpecSize = 256 << 10
	maxManifestTypeNameSize      = 256
	maxManifestBlockSize         = 64 << 20
	maxManifestValueSize         = 1 << 20

	// What decoders allocate beyond the bytes themselves: for a record, for a
	// value in it, and for a value of the partition, which goes into a map.
	manifestRecordCost         = 512
	manifestValueCost          = 16
	manifestPartitionValueCost = 256

	// Ordinary manifests decode to 15-50 times their stored size.
	minManifestDecodeLimit   = 512 << 20
	maxManifestDecodeFactor  = 128
	maxIcebergDecimalDigits  = 38
	partitionRecordFieldName = "partition"
)

var errManifestTooLarge = errors.New("too large once decoded")

// CheckManifestDecodedSize returns an error if decoding a manifest or manifest
// list takes more than about limit bytes of memory, or one record more than an
// eighth of that: a reader that handles one record at a time still holds all
// of that record.
//
// The stored size does not tell: blocks are compressed, and the writer's own
// schema can make a record as small as a few bytes, or expand without end. The
// Avro readers bound one block only, and running out of memory ends the
// process.
func CheckManifestDecodedSize(data []byte, limit int64) error {
	_, err := manifestDecodedSize(data, limit)
	return err
}

func manifestDecodedSize(data []byte, limit int64) (int64, error) {
	metadata, pos, err := readAvroFileMetadata(data)
	if err != nil {
		return 0, fmt.Errorf("read avro header: %w", err)
	}
	schemaJSON := metadata["avro.schema"]
	if len(schemaJSON) > maxManifestSchemaSize || len(metadata["partition-spec"]) > maxManifestPartitionSpecSize {
		return 0, fmt.Errorf("avro header: %w", errManifestTooLarge)
	}
	if err := checkAvroSchemaJSON(json.NewDecoder(bytes.NewReader(schemaJSON)), "", 0); err != nil {
		return 0, fmt.Errorf("avro schema: %w", err)
	}
	schema, err := avro.Parse(string(schemaJSON))
	if err != nil {
		return 0, err
	}
	root := schema.Root()

	var codec ocf.Codec
	switch name := string(metadata["avro.codec"]); name {
	case "", "null":
	case "deflate":
		codec = ocf.DeflateCodec(0)
	case "snappy":
		codec = ocf.SnappyCodec()
	case "zstandard":
		if codec, err = ocf.ZstdCodec(nil, nil); err != nil {
			return 0, err
		}
		defer codec.Close()
	default:
		return 0, fmt.Errorf("unknown avro codec %.32q", name)
	}

	budget := manifestBudget(limit)
	// Past the zero count that closes the metadata.
	if _, pos, err = readAvroLong(data, pos); err != nil {
		return 0, err
	}
	for pos += avroSyncMarkerSize; pos < len(data); pos += avroSyncMarkerSize {
		var count int64
		var block []byte
		if count, pos, err = readAvroLong(data, pos); err != nil {
			return 0, err
		}
		if block, pos, err = readAvroBytes(data, pos); err != nil {
			return 0, err
		}
		if count < 0 {
			return 0, fmt.Errorf("avro block count %d is negative", count)
		}
		if codec != nil && count > 0 {
			if block, err = codec.(ocf.BoundedDecompressor).DecompressBounded(block, min(limit, maxManifestBlockSize)); err != nil {
				return 0, err
			}
		}
		if err = budget.charge(int64(len(block))); err != nil {
			return 0, err
		}
		for blockPos := 0; count > 0; count-- {
			before, start := budget, blockPos
			if err = budget.charge(manifestRecordCost); err != nil {
				return 0, err
			}
			if blockPos, err = budget.skip(root, block, blockPos, manifestValueCost); err != nil {
				return 0, err
			}
			if int64(before-budget)+int64(blockPos-start) > limit/8 {
				return 0, fmt.Errorf("avro record: %w", errManifestTooLarge)
			}
		}
	}
	return limit - int64(budget), nil
}

// manifestDecodeLimit is for readers that have to accept the manifests of very
// large tables.
func manifestDecodeLimit(stored int64) int64 {
	return max(minManifestDecodeLimit, maxManifestDecodeFactor*stored)
}

// ManifestReader reads manifests and manifest lists whose entries are kept
// together, and limits what all of them take once decoded. The zero value is
// ready to use.
type ManifestReader struct {
	seen            map[uint64]struct{}
	stored, decoded int64
}

var manifestHashSeed = maphash.MakeSeed()

func (r *ManifestReader) check(data []byte) error {
	size, err := manifestDecodedSize(data, manifestDecodeLimit(int64(len(data))))
	if err != nil {
		return err
	}
	// A file that is listed many times is stored once.
	hash := maphash.Bytes(manifestHashSeed, data)
	if _, ok := r.seen[hash]; !ok {
		if r.seen == nil {
			r.seen = make(map[uint64]struct{})
		}
		r.seen[hash] = struct{}{}
		r.stored += int64(len(data))
	}
	if r.decoded += size; r.decoded > manifestDecodeLimit(r.stored) {
		return fmt.Errorf("with the %d files read before: %w", len(r.seen)-1, errManifestTooLarge)
	}
	return nil
}

// checkAvroSchemaJSON reads one JSON value and refuses what makes a short
// schema expensive to parse. The default of a record is completed from the
// defaults of the records in it, and a namespace is copied into every name
// below it. Parsers can also disagree on a key that is repeated.
func checkAvroSchemaJSON(decoder *json.Decoder, key string, depth int) error {
	if depth > maxManifestSchemaDepth {
		return errors.New("nested too deeply")
	}
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	switch token := token.(type) {
	case json.Delim:
		if key == "default" && (token == '{' || decoder.More()) {
			return errors.New("unsupported default")
		}
		seen := make(map[string]bool)
		for decoder.More() {
			childKey := ""
			if token == '{' {
				name, err := decoder.Token()
				if err != nil {
					return err
				}
				childKey, _ = name.(string)
				if seen[childKey] {
					return fmt.Errorf("repeated key %.32q", childKey)
				}
				seen[childKey] = true
			}
			if err := checkAvroSchemaJSON(decoder, childKey, depth+1); err != nil {
				return err
			}
		}
		_, err = decoder.Token()
		return err
	case string:
		if (key == "name" || key == "namespace") && len(token) > maxManifestTypeNameSize {
			return fmt.Errorf("%s is too long", key)
		}
	}
	return nil
}

// manifestBudget counts down the bytes of memory that are left to decode into.
type manifestBudget int64

func (b *manifestBudget) charge(size int64) error {
	if *b -= manifestBudget(size); *b < 0 {
		return errManifestTooLarge
	}
	return nil
}

// skip returns the offset after the value of type node at pos. Each value in
// it is charged cost.
func (b *manifestBudget) skip(node *avro.SchemaNode, data []byte, pos int, cost int64) (_ int, err error) {
	if err = b.charge(cost); err != nil {
		return 0, err
	}
	if node.Scale > maxIcebergDecimalDigits || node.LogicalType == atype.BigDecimal {
		// Decoders compute 10^scale for each value.
		return 0, errors.New("unsupported avro decimal")
	}
	var size int64
	switch node.Type {
	case atype.Null:
	case atype.Boolean:
		size = 1
	case atype.Float:
		size = 4
	case atype.Double:
		size = 8
	case atype.Int, atype.Long, atype.Enum:
		_, pos, err = readAvroLong(data, pos)
	case atype.String, atype.Bytes:
		size, pos, err = readAvroLong(data, pos)
	case atype.Fixed:
		size = int64(node.Size)
	case atype.Record, atype.Error:
		for i := range node.Fields {
			field := &node.Fields[i]
			fieldCost := cost
			if field.Name == partitionRecordFieldName {
				fieldCost = manifestPartitionValueCost
			}
			if pos, err = b.skip(&field.Type, data, pos, fieldCost); err != nil {
				return 0, err
			}
		}
	case atype.Union:
		var branch int64
		if branch, pos, err = readAvroLong(data, pos); err != nil {
			return 0, err
		}
		if branch < 0 || branch >= int64(len(node.Branches)) {
			return 0, fmt.Errorf("avro union branch %d is out of range", branch)
		}
		return b.skip(&node.Branches[branch], data, pos, cost)
	case atype.Array:
		return b.skipItems(node.Items, data, pos, cost)
	default:
		if err = resolveFixedType(node); err != nil {
			return 0, err
		}
		return b.skip(node, data, pos, cost)
	}
	if err != nil {
		return 0, err
	}
	if size < 0 || size > int64(len(data)-pos) {
		return 0, fmt.Errorf("avro %s at offset %d is truncated", node.Type, pos)
	}
	if size > maxManifestValueSize {
		return 0, errManifestTooLarge
	}
	return pos + int(size), nil
}

func (b *manifestBudget) skipItems(item *avro.SchemaNode, data []byte, pos int, cost int64) (_ int, err error) {
	for {
		var count int64
		if count, pos, err = readAvroLong(data, pos); err != nil || count == 0 {
			return pos, err
		}
		size := int64(-1)
		if count < 0 {
			// A negative count is followed by the block size in bytes.
			count = -count
			if size, pos, err = readAvroLong(data, pos); err != nil {
				return 0, err
			}
		}
		start := pos
		for ; count != 0; count-- {
			if pos, err = b.skip(item, data, pos, cost); err != nil {
				return 0, err
			}
		}
		// A reader that drops the field jumps by the size, so a wrong one
		// makes it decode other bytes than were measured here.
		if pos == start || (size >= 0 && size != int64(pos-start)) {
			return 0, fmt.Errorf("avro array at offset %d has the wrong size", start)
		}
	}
}

// resolveFixedType replaces a reference to a fixed type, which two partition
// fields can share, with its definition. References to records are refused:
// with them a short schema recurses, or doubles at every level.
func resolveFixedType(node *avro.SchemaNode) error {
	schema, err := node.Schema()
	if err != nil {
		return err
	}
	definition := schema.Root()
	if definition.Type != atype.Fixed {
		return fmt.Errorf("unsupported avro type %.32q", node.Type)
	}
	*node = *definition
	return nil
}
