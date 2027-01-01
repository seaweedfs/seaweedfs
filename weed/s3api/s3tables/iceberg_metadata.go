package s3tables

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/view"
)

// iceberg-go reads, copies and writes a nested field once for every level
// around it, and indexes it by the names of all fields around it. These bound
// both by the size of the document; the allowances are for small documents.
const (
	nestedBytesAllowance  = 64 << 20
	maxAverageNesting     = 16
	fieldPathsAllowance   = 16 << 20
	fieldPathBytesPerByte = 8

	// An object or a list item can take several hundred bytes once decoded,
	// however short it is. Those of real metadata are longer than this.
	itemsAllowance = 100_000
	minAverageItem = 32

	// iceberg-go makes a map of every partition field, about 1 KiB each.
	maxPartitionFields = 100_000
)

var (
	ErrMetadataNesting = errors.New("fields are nested too deeply, or below names too long, for the size of the document")
	ErrMetadataItems   = errors.New("too many objects or list items for the size of the document")
)

// CheckMetadataNesting refuses a JSON document that takes far more memory than
// its size, because of nested schemas, of many empty items or of many partition
// fields. It leaves malformed JSON to the decoder.
func CheckMetadataNesting(data []byte) error {
	items, err := countMetadataItems(data)
	if err == nil && items > maxPartitionFields {
		err = checkPartitionFields(data)
	}
	return err
}

// countMetadataItems checks the nesting and the number of objects and list
// items, which it returns. It reads the document once.
func countMetadataItems(data []byte) (items int64, err error) {
	type level struct {
		name       int // bytes of this object's own "name"
		valueNames bool
		list       bool
		fields     int64 // named objects inside, and the bytes of their dotted names
		pathBytes  int64
	}
	size := int64(len(data))
	maxNested := nestedBytesAllowance + maxAverageNesting*size
	maxPaths := fieldPathsAllowance + fieldPathBytesPerByte*size
	maxItems := itemsAllowance + size/minAverageItem

	levels := []level{{}}
	isName := false // whether the last string is the key "name"
	var nested int64
	from := 0
	for i := 0; i < len(data); i++ {
		top := &levels[len(levels)-1]
		switch data[i] {
		case '"':
			start := i + 1
			if i = endOfString(data, start); i < 0 {
				return items, nil
			}
			text := data[start:i]
			// an escaped key may spell name as well
			isName = bytes.EqualFold(text, []byte("name")) || bytes.IndexByte(text, '\\') >= 0
			if top.valueNames {
				top.name = max(top.name, len(text))
			}
		case ':':
			top.valueNames = isName
		case ',':
			top.valueNames = false
			if top.list {
				items++
			}
		case '{', '[', '}', ']':
			nested += int64(len(levels)-1) * int64(i-from)
			from = i
			if nested > maxNested {
				return items, ErrMetadataNesting
			}
			// the first item of a list counts with the list, the others with their comma
			if data[i] == '{' && !top.list || data[i] == '[' && !bytes.HasPrefix(bytes.TrimLeft(data[i+1:], " \t\r\n"), []byte("]")) {
				items++
			}
			if items > maxItems {
				return items, ErrMetadataItems
			}
			if data[i] == '{' || data[i] == '[' {
				levels = append(levels, level{list: data[i] == '['})
				continue
			}
			if len(levels) == 1 {
				return items, nil
			}
			closed := *top
			if closed.name > 0 {
				closed.pathBytes += closed.fields*int64(closed.name+1) + int64(closed.name)
				closed.fields++
			}
			levels = levels[:len(levels)-1]
			parent := &levels[len(levels)-1]
			parent.fields += closed.fields
			if parent.pathBytes += closed.pathBytes; parent.pathBytes > maxPaths {
				return items, ErrMetadataNesting
			}
		}
	}
	return items, nil
}

// endOfString returns the index of the quote that ends the string starting at
// start, or -1.
func endOfString(data []byte, start int) int {
	for i := start; ; i++ {
		next := bytes.IndexByte(data[i:], '"')
		if next < 0 {
			return -1
		}
		i += next
		escapes := 0
		for i-escapes > start && data[i-escapes-1] == '\\' {
			escapes++
		}
		if escapes%2 == 0 {
			return i
		}
	}
}

// itemCount adds up the items of every list that is decoded into it. A key that
// comes again, perhaps in other case, adds to it instead of replacing it.
type itemCount int

func (c *itemCount) UnmarshalJSON(data []byte) error {
	// Items that are no objects count as well, and only fail the real parse.
	var items []struct{}
	_ = json.Unmarshal(data, &items)
	*c += itemCount(len(items))
	return nil
}

// specFieldCount adds up the partition fields of every list of specs.
type specFieldCount int

func (c *specFieldCount) UnmarshalJSON(data []byte) error {
	var specs []struct {
		Fields itemCount `json:"fields"`
	}
	_ = json.Unmarshal(data, &specs)
	for _, spec := range specs {
		*c += specFieldCount(spec.Fields)
	}
	return nil
}

// checkPartitionFields bounds the partition fields of all specs together.
func checkPartitionFields(data []byte) error {
	var metadata struct {
		Spec  itemCount      `json:"partition-spec"`
		Specs specFieldCount `json:"partition-specs"`
	}
	_ = json.Unmarshal(data, &metadata)
	if int(metadata.Spec)+int(metadata.Specs) > maxPartitionFields {
		return fmt.Errorf("more than %d partition fields", maxPartitionFields)
	}
	return nil
}

// ParseTableMetadata parses table metadata a client stored. iceberg-go panics
// on some malformed documents, such as a null partition field; here that is
// invalid metadata like any other.
func ParseTableMetadata(data []byte) (metadata table.Metadata, err error) {
	if err := CheckMetadataNesting(data); err != nil {
		return nil, fmt.Errorf("%w: %w", table.ErrInvalidMetadata, err)
	}
	defer func() {
		if r := recover(); r != nil {
			metadata, err = nil, fmt.Errorf("%w: panic: %v", table.ErrInvalidMetadata, r)
		}
	}()
	return table.ParseMetadataBytes(data)
}

// ParseViewMetadata is ParseTableMetadata for the metadata of a view.
func ParseViewMetadata(data []byte) (metadata view.Metadata, err error) {
	if err := CheckMetadataNesting(data); err != nil {
		return nil, fmt.Errorf("%w: %w", view.ErrInvalidViewMetadata, err)
	}
	defer func() {
		if r := recover(); r != nil {
			metadata, err = nil, fmt.Errorf("%w: panic: %v", view.ErrInvalidViewMetadata, r)
		}
	}()
	return view.ParseMetadataBytes(data)
}
