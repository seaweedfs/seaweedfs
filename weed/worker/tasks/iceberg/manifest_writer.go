package iceberg

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/apache/iceberg-go"
	"github.com/twmb/avro"
	"github.com/twmb/avro/ocf"
)

// writeManifestWithContent writes a manifest every engine can read, whatever
// the types of the partition fields. iceberg-go names the Avro type of every
// decimal "fixed", and that of a uuid or a fixed(n) by its type alone. The
// second field of one name becomes a reference to the first, which PyIceberg
// does not read, and which iceberg-go itself does not write for a decimal. So
// such fields are written apart and put together with a name for each.
func writeManifestWithContent(
	filename string,
	version int,
	spec iceberg.PartitionSpec,
	schema *iceberg.Schema,
	snapshotID int64,
	entries []iceberg.ManifestEntry,
	content iceberg.ManifestContent,
) (iceberg.ManifestFile, []byte, error) {
	specs := splitFixedFields(spec, schema)
	manifests, files := make([]iceberg.ManifestFile, len(specs)), make([][]byte, len(specs))
	for i := range specs {
		var err error
		if manifests[i], files[i], err = writeManifestOfSpec(filename, version, specs[i], schema, snapshotID, entries, content); err != nil {
			return nil, nil, err
		}
	}
	if len(specs) == 1 {
		return manifests[0], files[0], nil
	}

	data, err := mergeManifestPartitions(files, spec)
	if err != nil {
		return nil, nil, fmt.Errorf("merge partition fields: %w", err)
	}
	summaries := make(map[int]iceberg.FieldSummary, spec.NumFields())
	for i, mf := range manifests {
		for j, summary := range mf.Partitions() {
			summaries[specs[i].Field(j).FieldID] = summary
		}
	}
	partitions := make([]iceberg.FieldSummary, spec.NumFields())
	for i := range partitions {
		partitions[i] = summaries[spec.Field(i).FieldID]
	}
	mf := manifests[0]
	return iceberg.NewManifestBuilder(version, filename, int64(len(data)), mf.PartitionSpecID(), mf.SnapshotID()).
		Content(mf.ManifestContent()).
		SequenceNumber(mf.SequenceNumber(), mf.MinSequenceNumber()).
		AddedFiles(mf.AddedDataFiles()).ExistingFiles(mf.ExistingDataFiles()).DeletedFiles(mf.DeletedDataFiles()).
		AddedRows(mf.AddedRows()).ExistingRows(mf.ExistingRows()).DeletedRows(mf.DeletedRows()).
		Partitions(partitions).
		Build(), data, nil
}

// splitFixedFields spreads the fields of spec over specs that each have at most
// one Avro fixed type of a name.
func splitFixedFields(spec iceberg.PartitionSpec, schema *iceberg.Schema) []iceberg.PartitionSpec {
	groups := make([][]iceberg.PartitionField, 1)
	named := make(map[string]int)
	for i, field := range spec.PartitionType(schema).FieldList {
		var name string
		switch t := field.Type.(type) {
		case iceberg.DecimalType:
			name = "decimal"
		case iceberg.FixedType, iceberg.UUIDType:
			name = t.String()
		}
		group := 0
		if name != "" {
			group = named[name]
			named[name]++
		}
		if group == len(groups) {
			groups = append(groups, nil)
		}
		groups[group] = append(groups[group], spec.Field(i))
	}
	if len(groups) == 1 {
		return []iceberg.PartitionSpec{spec}
	}
	specs := make([]iceberg.PartitionSpec, len(groups))
	for i, fields := range groups {
		specs[i] = iceberg.NewPartitionSpecID(spec.ID(), fields...)
	}
	return specs
}

func writeManifestOfSpec(
	filename string,
	version int,
	spec iceberg.PartitionSpec,
	schema *iceberg.Schema,
	snapshotID int64,
	entries []iceberg.ManifestEntry,
	content iceberg.ManifestContent,
) (iceberg.ManifestFile, []byte, error) {
	var manifestBuf bytes.Buffer
	w, err := iceberg.NewManifestWriter(version, &manifestBuf, spec, schema, snapshotID,
		iceberg.WithManifestWriterContent(content))
	if err != nil {
		return nil, nil, err
	}
	for _, entry := range entries {
		var addErr error
		switch entry.Status() {
		case iceberg.EntryStatusADDED:
			addErr = w.Add(entry)
		case iceberg.EntryStatusEXISTING:
			addErr = w.Existing(entry)
		case iceberg.EntryStatusDELETED:
			addErr = w.Delete(entry)
		default:
			addErr = fmt.Errorf("unexpected manifest entry status: %v", entry.Status())
		}
		if addErr != nil {
			return nil, nil, addErr
		}
	}
	if err := w.Close(); err != nil {
		return nil, nil, err
	}
	mf, err := w.ToManifestFile(filename, int64(manifestBuf.Len()))
	if err != nil {
		return nil, nil, err
	}
	return mf, manifestBuf.Bytes(), nil
}

// mergeManifestPartitions makes one manifest of files, which list the same
// entries with different partition fields of spec.
func mergeManifestPartitions(files [][]byte, spec iceberg.PartitionSpec) ([]byte, error) {
	// values stay as they are stored
	var stored []avro.SchemaOpt
	for _, avroType := range []string{"int", "long", "bytes", "string", "fixed"} {
		stored = append(stored, avro.CustomType{AvroType: avroType, Encode: func(v any, _ *avro.SchemaNode) (any, error) {
			return v, nil
		}})
	}

	readers := make([]*ocf.Reader, len(files))
	var root map[string]any
	var partition map[string]any // the partition record of root
	fields := make(map[string]any, spec.NumFields())
	for i, file := range files {
		reader, err := ocf.NewReader(bytes.NewReader(file), ocf.WithSchemaOpts(stored...))
		if err != nil {
			return nil, err
		}
		defer reader.Close()
		readers[i] = reader

		var schema map[string]any
		if err := json.Unmarshal(reader.Metadata()["avro.schema"], &schema); err != nil {
			return nil, err
		}
		record := avroFieldType(avroFieldType(schema, "data_file"), "partition")
		if record == nil {
			return nil, errors.New("manifest schema has no partition")
		}
		if i == 0 {
			root, partition = schema, record
		}
		own, _ := record["fields"].([]any)
		for _, f := range own {
			field, _ := f.(map[string]any)
			name, _ := field["name"].(string)
			if i > 0 { // its type has the name of one in files[0]
				branches, _ := field["type"].([]any)
				for _, b := range branches {
					if fixed, ok := b.(map[string]any); ok {
						fixed["name"] = fmt.Sprintf("partition_%.0f", field["field-id"])
					}
				}
			}
			fields[name] = field
		}
	}

	specFields := make([]iceberg.PartitionField, spec.NumFields())
	ordered := make([]any, spec.NumFields())
	for i := range specFields {
		specFields[i] = spec.Field(i)
		ordered[i] = fields[specFields[i].Name]
	}
	partition["fields"] = ordered
	schemaJSON, err := json.Marshal(root)
	if err != nil {
		return nil, err
	}
	schema, err := avro.Parse(string(schemaJSON), stored...)
	if err != nil {
		return nil, err
	}
	meta := make(map[string][]byte)
	for k, v := range readers[0].Metadata() {
		if !strings.HasPrefix(k, "avro.") { // the writer sets those
			meta[k] = v
		}
	}
	if meta["partition-spec"], err = json.Marshal(specFields); err != nil {
		return nil, err
	}

	var buf bytes.Buffer
	writer, err := ocf.NewWriter(&buf, schema, ocf.WithSchema(string(schemaJSON)), ocf.WithMetadata(meta), ocf.WithCodec(ocf.DeflateCodec(-1)))
	if err != nil {
		return nil, err
	}
	for {
		var entry, values map[string]any
		for i, reader := range readers {
			var record map[string]any
			if err := reader.Decode(&record); err == io.EOF && i == 0 {
				if err := writer.Close(); err != nil {
					return nil, err
				}
				return buf.Bytes(), nil
			} else if err != nil {
				return nil, err
			}
			dataFile, _ := record["data_file"].(map[string]any)
			own, ok := dataFile["partition"].(map[string]any)
			if !ok {
				return nil, errors.New("manifest entry has no partition")
			}
			if i == 0 {
				entry, values = record, own
				continue
			}
			for name, value := range own {
				values[name] = value
			}
		}
		if err := writer.Encode(entry); err != nil {
			return nil, err
		}
	}
}

// avroFieldType is the type of a field of an Avro record, when it is a record too.
func avroFieldType(record map[string]any, name string) map[string]any {
	fields, _ := record["fields"].([]any)
	for _, f := range fields {
		if field, _ := f.(map[string]any); field["name"] == name {
			typ, _ := field["type"].(map[string]any)
			return typ
		}
	}
	return nil
}
