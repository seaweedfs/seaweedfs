package s3vectors

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"
)

// AWS S3 Vectors limits on a vector's key and metadata, on an index's
// metadata configuration, and on a query's filter, from
// https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-vectors-limitations.html.
// Where AWS differs by index mode the ENHANCED value applies: this
// implementation prefilters, as ENHANCED indexes do, so every index and
// bucket reports that mode.
const (
	indexModeEnhanced = "ENHANCED"

	// vectorKeyMaxLength is the PutInputVector key length limit.
	vectorKeyMaxLength = 1024
	// vectorMetadataMaxBytes is the total metadata size per vector, which
	// also bounds a single non-filterable field (100 KB on ENHANCED indexes,
	// 40 KB on CLASSIC).
	vectorMetadataMaxBytes = 100 * 1024
	// vectorFilterableMetadataMaxBytes is the filterable metadata size per vector.
	vectorFilterableMetadataMaxBytes = 40 * 1024
	// filterableStringMaxBytes bounds each filterable string value, including
	// each element of a string list.
	filterableStringMaxBytes = 2 * 1024
	// vectorMetadataMaxKeys is the number of metadata keys per vector.
	vectorMetadataMaxKeys = 50
	// indexNonFilterableMaxKeys and nonFilterableKeyMaxLength bound
	// MetadataConfiguration.NonFilterableMetadataKeys at CreateIndex.
	indexNonFilterableMaxKeys = 10
	nonFilterableKeyMaxLength = 63
	// queryFilterMaxConstraints is the number of filter constraints per
	// QueryVectors request on an ENHANCED index.
	queryFilterMaxConstraints = 100

	// AWS gives no numbers for the rest. The size has room for the text of
	// queryFilterMaxConstraints values of filterableStringMaxBytes, and a key
	// as long as all filterable metadata is not in any vector.
	queryFilterMaxBytes     = 256 * 1024
	queryFilterKeyMaxLength = vectorFilterableMetadataMaxBytes
	// queryFilterMaxDepth is how deep $and and $or can be nested.
	queryFilterMaxDepth = 32
)

// filterConstraints counts a filter's constraints as AWS does: one per value
// that a field is compared with, so {"a": 1} is one, {"a": {"$gte": 1,
// "$lt": 5}} is two and {"a": {"$in": [1, 2, 3]}} is three; $and, $or and their
// nesting add none of their own.
func filterConstraints(filter map[string]interface{}) int {
	n := 0
	for key, cond := range filter {
		if strings.HasPrefix(key, "$") {
			if sub, ok := cond.([]interface{}); ok {
				for _, item := range sub {
					if m, ok := item.(map[string]interface{}); ok {
						n += filterConstraints(m)
					}
				}
			}
			continue
		}
		if ops, ok := cond.(map[string]interface{}); ok && len(ops) > 0 {
			for _, operand := range ops {
				values, _ := operand.([]interface{})
				n += max(1, len(values))
			}
		} else {
			n++
		}
	}
	return n
}

// filterSize is the length of the text in a part of a filter, with a few bytes
// for every other value. levels is how many lists and objects can be nested in it.
func filterSize(part interface{}, levels int) (int, error) {
	size := 8
	switch v := part.(type) {
	case string:
		size += len(v)
	case []interface{}:
		if levels == 0 {
			return 0, fmt.Errorf("filter is nested more than %d levels deep", queryFilterMaxDepth)
		}
		for _, item := range v {
			n, err := filterSize(item, levels-1)
			if err != nil {
				return 0, err
			}
			size += n
		}
	case map[string]interface{}:
		if levels == 0 {
			return 0, fmt.Errorf("filter is nested more than %d levels deep", queryFilterMaxDepth)
		}
		for key, item := range v {
			if len(key) > queryFilterKeyMaxLength {
				return 0, fmt.Errorf("filter has a %d-byte key, the maximum is %d", len(key), queryFilterKeyMaxLength)
			}
			n, err := filterSize(item, levels-1)
			if err != nil {
				return 0, err
			}
			size += len(key) + n
		}
	}
	return size, nil
}

// checkFilterConstraints applies the limits of a filter. The predicate that
// translateFilter makes of it repeats the key for every value, and is copied at
// every level of nesting.
func checkFilterConstraints(filter map[string]interface{}) error {
	// a level of $and or $or is an object and its list; a comparison is an
	// object, its operators and a list of values
	size, err := filterSize(filter, 2*queryFilterMaxDepth+3)
	if err != nil {
		return err
	}
	if size > queryFilterMaxBytes {
		return fmt.Errorf("filter has %d bytes, the maximum is %d", size, queryFilterMaxBytes)
	}
	if n := filterConstraints(filter); n > queryFilterMaxConstraints {
		return fmt.Errorf("filter has %d constraints, the maximum is %d", n, queryFilterMaxConstraints)
	}
	return nil
}

// validateMetadataConfiguration applies the CreateIndex limits on the
// non-filterable metadata keys.
func validateMetadataConfiguration(cfg *MetadataConfiguration) error {
	if cfg == nil {
		return nil
	}
	keys := cfg.NonFilterableMetadataKeys
	if len(keys) > indexNonFilterableMaxKeys {
		return fmt.Errorf("nonFilterableMetadataKeys has %d keys, the maximum is %d", len(keys), indexNonFilterableMaxKeys)
	}
	for _, k := range keys {
		if n := utf8.RuneCountInString(k); n < 1 || n > nonFilterableKeyMaxLength {
			return fmt.Errorf("nonFilterableMetadataKeys entries must be 1 to %d characters", nonFilterableKeyMaxLength)
		}
	}
	return validateTextSearchConfigurations(cfg.TextSearchConfigurations)
}

// textSearchMaxFields bounds an index's text-search fields; the languages are
// the analyzers the engine builds, with zh, ja and ko waiting on a
// segmenting tokenizer.
const textSearchMaxFields = 10

var textSearchLanguages = []string{"en", "fr", "es", "pt", "it", "de", "nl"}

func validateTextSearchConfigurations(fields []TextSearchConfiguration) error {
	if len(fields) > textSearchMaxFields {
		return fmt.Errorf("textSearchConfigurations has %d entries, the maximum is %d", len(fields), textSearchMaxFields)
	}
	seen := map[string]bool{}
	for _, f := range fields {
		if err := validateTextSearchKey(f.MetadataKey, seen); err != nil {
			return err
		}
		switch {
		case f.Language == "" || slices.Contains(textSearchLanguages, f.Language):
		case f.Language == "zh" || f.Language == "ja" || f.Language == "ko":
			return fmt.Errorf("language %s is not supported yet", f.Language)
		default:
			return fmt.Errorf("unknown language %q", f.Language)
		}
	}
	return nil
}

func validateTextSearchKey(key string, seen map[string]bool) error {
	if n := utf8.RuneCountInString(key); n < 1 || n > nonFilterableKeyMaxLength {
		return fmt.Errorf("text-search metadataKey must be 1 to %d characters", nonFilterableKeyMaxLength)
	}
	if seen[key] {
		return fmt.Errorf("metadata key %s is given more than once", key)
	}
	seen[key] = true
	return nil
}

// checkVectorMetadata applies the per-vector metadata limits. Sizes are the
// JSON encoding of the metadata, the form the request carried it in; the
// filterable size counts only the keys the index does not declare
// non-filterable.
func checkVectorMetadata(key string, metadata map[string]interface{}, cfg *MetadataConfiguration) error {
	if len(metadata) == 0 {
		return nil
	}
	if len(metadata) > vectorMetadataMaxKeys {
		return fmt.Errorf("vector %q has %d metadata keys, the maximum is %d", key, len(metadata), vectorMetadataMaxKeys)
	}
	var nonFilterable []string
	if cfg != nil {
		nonFilterable = cfg.NonFilterableMetadataKeys
	}
	total, filterable := 1, 1 // the braces, less the last member's comma
	for k, v := range metadata {
		size, err := metadataEntrySize(k, v)
		if err != nil {
			return fmt.Errorf("vector %q metadata %q: %v", key, k, err)
		}
		total += size
		if !slices.Contains(nonFilterable, k) {
			filterable += size
			if n, over := oversizedString(v); over {
				return fmt.Errorf("vector %q metadata %q has a %d-byte string, the maximum for a filterable value is %d; declare large keys in nonFilterableMetadataKeys",
					key, k, n, filterableStringMaxBytes)
			}
		}
	}
	if total > vectorMetadataMaxBytes {
		return fmt.Errorf("vector %q has %d bytes of metadata, the maximum is %d", key, total, vectorMetadataMaxBytes)
	}
	if filterable > vectorFilterableMetadataMaxBytes {
		return fmt.Errorf("vector %q has %d bytes of filterable metadata, the maximum is %d; declare large keys in nonFilterableMetadataKeys",
			key, filterable, vectorFilterableMetadataMaxBytes)
	}
	return nil
}

// metadataEntrySize is the encoded size of one `"key":value,` member.
func metadataEntrySize(k string, v interface{}) (int, error) {
	keySize, err := jsonSize(k)
	if err != nil {
		return 0, err
	}
	valueSize, err := jsonSize(v)
	if err != nil {
		return 0, err
	}
	return keySize + 1 + valueSize + 1, nil
}

// jsonSize is the length of v encoded as a client sends it, without Go's
// HTML escaping of '<', '>' and '&'.
func jsonSize(v interface{}) (int, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return 0, err
	}
	return b.Len() - 1, nil
}

// oversizedString reports the byte length of the first string in a value, at
// any nesting depth, longer than filterableStringMaxBytes.
func oversizedString(v interface{}) (int, bool) {
	switch v := v.(type) {
	case string:
		return len(v), len(v) > filterableStringMaxBytes
	case []interface{}:
		for _, item := range v {
			if n, over := oversizedString(item); over {
				return n, true
			}
		}
	case map[string]interface{}:
		for _, item := range v {
			if n, over := oversizedString(item); over {
				return n, true
			}
		}
	}
	return 0, false
}
