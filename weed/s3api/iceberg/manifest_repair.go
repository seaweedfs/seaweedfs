package iceberg

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/google/uuid"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/repl_util"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"github.com/twmb/avro"
	"github.com/twmb/avro/ocf"
	"golang.org/x/sync/semaphore"
)

// Some engines (ClickHouse's experimental Iceberg writes among them) commit
// snapshots whose manifest avro files omit the spec's field-id annotations and
// reference files by bucket-relative path. Both make the snapshot unreadable
// for other engines even though the data itself is fine. Since the catalog is
// the commit chokepoint, add-snapshot updates are repaired here: the manifest
// list and manifests are transcoded with the annotations added and the paths
// absolutized, and the snapshot is pointed at the repaired copies.

// avroFieldIDs describes the spec-mandated ids for one avro field and the
// fields nested beneath it (through unions, arrays, and records).
type avroFieldIDs struct {
	id        int
	elementID int
	children  map[string]avroFieldIDs
}

// manifestListFieldIDs returns the fixed v2 manifest_file schema ids.
func manifestListFieldIDs() map[string]avroFieldIDs {
	return map[string]avroFieldIDs{
		"manifest_path":        {id: 500},
		"manifest_length":      {id: 501},
		"partition_spec_id":    {id: 502},
		"content":              {id: 517},
		"sequence_number":      {id: 515},
		"min_sequence_number":  {id: 516},
		"added_snapshot_id":    {id: 503},
		"added_files_count":    {id: 504},
		"existing_files_count": {id: 505},
		"deleted_files_count":  {id: 506},
		"added_rows_count":     {id: 512},
		"existing_rows_count":  {id: 513},
		"deleted_rows_count":   {id: 514},
		"partitions": {id: 507, elementID: 508, children: map[string]avroFieldIDs{
			"contains_null": {id: 509},
			"contains_nan":  {id: 518},
			"lower_bound":   {id: 510},
			"upper_bound":   {id: 511},
		}},
		"key_metadata": {id: 519},
		"first_row_id": {id: 520},
	}
}

// manifestEntryFieldIDs returns the fixed v2 manifest_entry schema ids. The
// partition struct is table-specific; its ids come from the partition-spec
// JSON embedded in the manifest's OCF metadata.
func manifestEntryFieldIDs(partitionIDs map[string]avroFieldIDs) map[string]avroFieldIDs {
	return map[string]avroFieldIDs{
		"status":               {id: 0},
		"snapshot_id":          {id: 1},
		"sequence_number":      {id: 3},
		"file_sequence_number": {id: 4},
		"data_file": {id: 2, children: map[string]avroFieldIDs{
			"content":               {id: 134},
			"file_path":             {id: 100},
			"file_format":           {id: 101},
			"partition":             {id: 102, children: partitionIDs},
			"record_count":          {id: 103},
			"file_size_in_bytes":    {id: 104},
			"column_sizes":          {id: 108, children: kvFieldIDs(117, 118)},
			"value_counts":          {id: 109, children: kvFieldIDs(119, 120)},
			"null_value_counts":     {id: 110, children: kvFieldIDs(121, 122)},
			"nan_value_counts":      {id: 137, children: kvFieldIDs(138, 139)},
			"lower_bounds":          {id: 125, children: kvFieldIDs(126, 127)},
			"upper_bounds":          {id: 128, children: kvFieldIDs(129, 130)},
			"key_metadata":          {id: 131},
			"split_offsets":         {id: 132, elementID: 133},
			"equality_ids":          {id: 135, elementID: 136},
			"sort_order_id":         {id: 140},
			"first_row_id":          {id: 142},
			"referenced_data_file":  {id: 143},
			"content_offset":        {id: 144},
			"content_size_in_bytes": {id: 145},
		}},
	}
}

func kvFieldIDs(keyID, valueID int) map[string]avroFieldIDs {
	return map[string]avroFieldIDs{
		"key":   {id: keyID},
		"value": {id: valueID},
	}
}

// partitionFieldIDsFromSpec extracts name -> field-id from the partition-spec
// JSON carried in a manifest's OCF metadata.
func partitionFieldIDsFromSpec(specJSON []byte) (map[string]avroFieldIDs, error) {
	if len(specJSON) == 0 {
		return map[string]avroFieldIDs{}, nil
	}
	var fields []struct {
		Name    string `json:"name"`
		FieldID int    `json:"field-id"`
	}
	if err := json.Unmarshal(specJSON, &fields); err != nil {
		return nil, fmt.Errorf("parse partition-spec metadata: %w", err)
	}
	ids := make(map[string]avroFieldIDs, len(fields))
	for _, f := range fields {
		ids[f.Name] = avroFieldIDs{id: f.FieldID}
	}
	return ids, nil
}

// annotateAvroRecordFields adds "field-id" to every field of a parsed avro
// record schema, recursing into nested types. Returns whether anything was
// added, and ok=false when a field has no known id (the schema is left for an
// unknown writer dialect rather than half-annotated).
func annotateAvroRecordFields(record map[string]any, ids map[string]avroFieldIDs) (changed, ok bool) {
	fields, _ := record["fields"].([]any)
	if len(fields) == 0 {
		return false, true
	}
	for _, f := range fields {
		field, isMap := f.(map[string]any)
		if !isMap {
			return changed, false
		}
		name, _ := field["name"].(string)
		spec, known := ids[name]
		if !known {
			return changed, false
		}
		if _, has := field["field-id"]; !has {
			field["field-id"] = spec.id
			changed = true
		}
		typeChanged, typeOK := annotateAvroType(field["type"], spec)
		changed = changed || typeChanged
		if !typeOK {
			return changed, false
		}
	}
	return changed, true
}

// annotateAvroType annotates the schema node of a single field: unions are
// followed through their non-null branches, arrays get "element-id", and
// nested records recurse with the field's child ids.
func annotateAvroType(node any, spec avroFieldIDs) (changed, ok bool) {
	switch t := node.(type) {
	case []any: // union
		for _, branch := range t {
			branchChanged, branchOK := annotateAvroType(branch, spec)
			changed = changed || branchChanged
			if !branchOK {
				return changed, false
			}
		}
		return changed, true
	case map[string]any:
		switch t["type"] {
		case "record":
			childIDs := spec.children
			if childIDs == nil {
				childIDs = map[string]avroFieldIDs{}
			}
			return annotateAvroRecordFields(t, childIDs)
		case "array":
			if spec.elementID != 0 {
				if _, has := t["element-id"]; !has {
					t["element-id"] = spec.elementID
					changed = true
				}
			}
			itemChanged, itemOK := annotateAvroType(t["items"], spec)
			return changed || itemChanged, itemOK
		case "map":
			// The spec wants key-id/value-id on genuine avro maps; this repair
			// only knows the array-of-key_value encoding, so leave the file to
			// its writer rather than half-annotating it.
			return changed, false
		default:
			return false, true
		}
	default: // primitive name or named-type reference
		return false, true
	}
}

// plainLogicalTypes keeps values of logical types as they are stored, so that
// they are written back unchanged.
func plainLogicalTypes() []avro.SchemaOpt {
	var opts []avro.SchemaOpt
	for _, avroType := range []string{"int", "long", "bytes", "string", "fixed"} {
		opts = append(opts, avro.CustomType{AvroType: avroType, Encode: func(v any, _ *avro.SchemaNode) (any, error) {
			return v, nil
		}})
	}
	return opts
}

// openManifestAvro opens an avro OCF file with the library iceberg-go reads
// manifests with, so that repair and readers agree on what a file says.
func openManifestAvro(raw []byte) (*ocf.Reader, error) {
	return ocf.NewReader(bytes.NewReader(raw),
		ocf.WithSchemaOpts(plainLogicalTypes()...),
		ocf.WithDecodeOpts(avro.TaggedUnions()))
}

// transcodeManifestAvro decodes an avro OCF file, annotates its schema with
// the given ids, applies mutate to each datum and fixMeta to the OCF metadata,
// and re-encodes. When nothing changes, the original bytes are returned
// unchanged.
func transcodeManifestAvro(raw []byte, ids map[string]avroFieldIDs, mutate func(map[string]any) bool, fixMeta func(map[string][]byte) bool) ([]byte, bool, error) {
	reader, err := openManifestAvro(raw)
	if err != nil {
		return nil, false, fmt.Errorf("open avro: %w", err)
	}
	defer reader.Close()
	meta := reader.Metadata()

	outMeta := make(map[string][]byte, len(meta))
	for k, v := range meta {
		if strings.HasPrefix(k, "avro.") { // reserved for the writer
			continue
		}
		outMeta[k] = v
	}
	metaChanged := false
	if fixMeta != nil {
		metaChanged = fixMeta(outMeta)
	}

	var schema map[string]any
	if err := json.Unmarshal(meta["avro.schema"], &schema); err != nil {
		return nil, false, fmt.Errorf("parse avro schema: %w", err)
	}
	schemaChanged, ok := annotateAvroRecordFields(schema, ids)
	if !ok {
		return nil, false, fmt.Errorf("avro schema has fields outside the Iceberg manifest spec")
	}

	annotatedSchema, err := json.Marshal(schema)
	if err != nil {
		return nil, false, err
	}
	var buf bytes.Buffer
	writer, err := ocf.NewWriter(&buf, reader.Schema(),
		ocf.WithSchema(string(annotatedSchema)),
		ocf.WithMetadata(outMeta),
		ocf.WithCodec(ocf.DeflateCodec(-1)))
	if err != nil {
		return nil, false, fmt.Errorf("create avro writer: %w", err)
	}

	datumChanged := false
	for {
		var datum any
		if err := reader.Decode(&datum); err == io.EOF {
			break
		} else if err != nil {
			return nil, false, fmt.Errorf("read avro datum: %w", err)
		}
		if record, isMap := datum.(map[string]any); isMap && mutate != nil {
			if mutate(record) {
				datumChanged = true
			}
		}
		if err := writer.Encode(datum); err != nil {
			return nil, false, fmt.Errorf("write avro datum: %w", err)
		}
	}

	if !schemaChanged && !datumChanged && !metaChanged {
		return raw, false, nil
	}
	if err := writer.Close(); err != nil {
		return nil, false, fmt.Errorf("write avro datums: %w", err)
	}
	return buf.Bytes(), true, nil
}

// manifestStore abstracts reading and writing files in a table's metadata
// directory so the repair logic is testable without a filer. loadFile returns
// the attributes that decide who may read the file, for its copy to have them.
// saveFile creates a file and never replaces one, and deleteFile removes one
// that it created.
type manifestStore interface {
	loadFile(ctx context.Context, location string) (data []byte, access map[string][]byte, err error)
	saveFile(ctx context.Context, location string, data []byte, access map[string][]byte) error
	deleteFile(ctx context.Context, location string) error
}

// manifestRepair is the repair of one commit. However often the snapshots and
// manifest lists of the commit name a file, it is read, repaired and written
// once.
type manifestRepair struct {
	store         manifestStore
	tableLocation string
	manifests     map[manifestUse]manifestCopy
	lists         map[string]string // the list to use in place of each, or the same one
	saved         map[string]bool   // the files written, and whether a repaired list needs them
	written       int
	listed        int // what the names of the manifests take in memory
	kept          bool
}

type manifestUse struct {
	name    string
	content int // as the manifest list has it: 1 for deletes, or else 0
}

// manifestCopy is the repaired copy of a manifest, or nothing when it needs none.
type manifestCopy struct {
	location string
	length   int64
	err      error
}

func newManifestRepair(store manifestStore, tableLocation string) *manifestRepair {
	return &manifestRepair{
		store:         store,
		tableLocation: tableLocation,
		manifests:     map[manifestUse]manifestCopy{},
		lists:         map[string]string{},
		saved:         map[string]bool{},
	}
}

func (m *manifestRepair) saveFile(ctx context.Context, location string, data []byte, access map[string][]byte) error {
	if m.written+len(data) > maxRepairedSize {
		return fmt.Errorf("the repaired files of this commit are over the %d byte limit", maxRepairedSize)
	}
	m.written += len(data)
	// Also when the save fails, as it may have taken effect.
	m.saved[location] = false
	return m.store.saveFile(ctx, location, data, access)
}

const (
	maxConcurrentRepairs = 4
	// maxFileRepairTime is for a server that hangs, which would otherwise keep
	// the slots from all commits.
	maxFileRepairTime = time.Minute
)

// manifestRepairSlots bounds the memory of the repairs of all commits together.
// A slot is held for one file and not for a whole commit, so a commit that
// names many manifests does not keep the others waiting.
var manifestRepairSlots = semaphore.NewWeighted(maxConcurrentRepairs)

// withFile calls fn with the content of a file while holding a repair slot, so
// fn must not call it again.
func (m *manifestRepair) withFile(ctx context.Context, location string, fn func(ctx context.Context, raw []byte, access map[string][]byte) error) error {
	if err := manifestRepairSlots.Acquire(ctx, 1); err != nil {
		return err
	}
	defer manifestRepairSlots.Release(1)
	ctx, cancel := context.WithTimeout(ctx, maxFileRepairTime)
	defer cancel()
	raw, access, err := m.store.loadFile(ctx, location)
	if err != nil {
		return fmt.Errorf("load: %w", err)
	}
	if err := s3tables.CheckManifestDecodedSize(raw, maxRepairableDecodedSize); err != nil {
		return err
	}
	return fn(ctx, raw, access)
}

// keep is for a commit that the catalog has, or may have, recorded.
func (m *manifestRepair) keep() {
	if m != nil {
		m.kept = true
	}
}

// discard removes the files that no recorded commit refers to.
func (m *manifestRepair) discard(ctx context.Context) {
	if m == nil {
		return
	}
	ctx = context.WithoutCancel(ctx)
	for location, needed := range m.saved {
		if m.kept && needed {
			continue
		}
		if err := m.store.deleteFile(ctx, location); err != nil {
			glog.Warningf("Iceberg: failed to remove repaired file %s: %v", location, err)
		}
	}
	clear(m.saved)
}

// absolutizeLocation resolves a bucket-relative path against the bucket of the
// table location. Locations that already carry a scheme pass through.
func absolutizeLocation(location, tableLocation string) string {
	if location == "" || strings.Contains(location, "://") {
		return location
	}
	bucket, _, err := parseS3Location(tableLocation)
	if err != nil {
		return location
	}
	return "s3://" + bucket + "/" + strings.TrimPrefix(location, "/")
}

// metadataFileName returns the file name when location is a direct child of
// the table's metadata directory, which is the only place repair will read
// from or write to.
func metadataFileName(tableLocation, location string) (string, bool) {
	prefix := strings.TrimSuffix(tableLocation, "/") + "/metadata/"
	name := strings.TrimPrefix(location, prefix)
	if name == location || name == "" || strings.Contains(name, "/") {
		return "", false
	}
	return name, true
}

const repairedManifestPrefix = "repaired-"

// repairedLocation names the repaired copy of a file. The name is unique:
// snapshots may point at the copies of an earlier repair of the same file.
func repairedLocation(metadataDir, name string) string {
	return metadataDir + repairedManifestPrefix + uuid.NewString() + "-" + name
}

// maxRepairableManifestSize bounds how much manifest data the repair path
// buffers in memory; anything larger fails the repair and the commit
// proceeds with the writer's original files.
const maxRepairableManifestSize = 64 << 20

// maxRepairedSize bounds what the repair of one commit writes.
const maxRepairedSize = 4 * maxRepairableManifestSize

// maxRepairableDecodedSize is small because repair decodes every record into a
// map, which takes several times what CheckManifestDecodedSize counts.
const maxRepairableDecodedSize = 32 << 20

// maxListedManifestBytes bounds what a commit keeps while it waits for a slot:
// the names of about 20000 manifests, each with its place in a map.
const (
	maxListedManifestBytes = 8 << 20
	listedManifestCost     = 256
)

// hasFieldIDAnnotations is the cheap compliance probe: spec-compliant writers
// annotate every manifest avro schema with field-id, and a writer that
// annotates the manifest list annotates its manifests too.
func hasFieldIDAnnotations(raw []byte) bool {
	reader, err := openManifestAvro(raw)
	if err != nil {
		return false
	}
	defer reader.Close()
	return bytes.Contains(reader.Metadata()["avro.schema"], []byte(`"field-id"`))
}

// repairManifestList loads a snapshot's manifest list and, when it needs
// repair, rewrites it (and the manifests it references) into spec-compliant
// copies next to the originals. Returns the manifest list location the
// snapshot should reference.
func (m *manifestRepair) repairManifestList(ctx context.Context, listLocation string) (string, bool, error) {
	tableLocation := m.tableLocation
	absListLocation := absolutizeLocation(listLocation, tableLocation)
	listName, inMetadataDir := metadataFileName(tableLocation, absListLocation)
	if !inMetadataDir {
		return listLocation, false, nil
	}

	compliant := false
	var unrepaired []manifestUse
	var digest [sha256.Size]byte
	err := m.withFile(ctx, absListLocation, func(_ context.Context, raw []byte, _ map[string][]byte) (err error) {
		digest = sha256.Sum256(raw)
		if compliant = absListLocation == listLocation && hasFieldIDAnnotations(raw); !compliant {
			unrepaired, err = m.unrepairedManifests(raw)
		}
		return err
	})
	if err != nil {
		return listLocation, false, fmt.Errorf("manifest list: %w", err)
	}
	if compliant {
		return listLocation, false, nil
	}

	metadataDir := strings.TrimSuffix(tableLocation, "/") + "/metadata/"
	for _, use := range unrepaired {
		repaired := m.repairManifestFile(ctx, metadataDir, use)
		m.manifests[use] = repaired
		if repaired.err != nil {
			return listLocation, false, repaired.err
		}
	}

	// Only the pointer may be relative; the file itself is fine then.
	newLocation := absListLocation
	err = m.withFile(ctx, absListLocation, func(ctx context.Context, raw []byte, access map[string][]byte) error {
		if sha256.Sum256(raw) != digest {
			return errors.New("replaced during its repair")
		}
		needed := map[string]bool{}
		repairedList, changed, err := transcodeManifestAvro(raw, manifestListFieldIDs(), func(record map[string]any) bool {
			manifestPath, _ := record["manifest_path"].(string)
			absManifest := absolutizeLocation(manifestPath, tableLocation)
			recordChanged := absManifest != manifestPath
			if recordChanged {
				record["manifest_path"] = absManifest
			}
			use, ok := manifestUseOfRecord(record, tableLocation)
			repaired := m.manifests[use]
			if !ok || repaired.location == "" {
				return recordChanged
			}
			needed[repaired.location] = true
			record["manifest_path"] = repaired.location
			record["manifest_length"] = repaired.length
			return true
		}, nil)
		if err != nil || !changed {
			return err
		}
		repairedListLocation := repairedLocation(metadataDir, listName)
		if err := m.saveFile(ctx, repairedListLocation, repairedList, access); err != nil {
			return fmt.Errorf("save the repaired copy: %w", err)
		}
		needed[repairedListLocation] = true
		maps.Copy(m.saved, needed)
		newLocation = repairedListLocation
		return nil
	})
	if err != nil {
		return listLocation, false, fmt.Errorf("manifest list: %w", err)
	}
	return newLocation, newLocation != listLocation, nil
}

// unrepairedManifests returns the manifests that a manifest list names and that
// this commit has not repaired yet.
func (m *manifestRepair) unrepairedManifests(list []byte) ([]manifestUse, error) {
	var unrepaired []manifestUse
	var manifestErr error
	seen := map[manifestUse]bool{}
	_, _, err := transcodeManifestAvro(list, manifestListFieldIDs(), func(record map[string]any) bool {
		use, ok := manifestUseOfRecord(record, m.tableLocation)
		if !ok || manifestErr != nil || seen[use] {
			return false
		}
		if repaired, done := m.manifests[use]; done {
			manifestErr = repaired.err
			return false
		}
		if m.listed += listedManifestCost + len(use.name); m.listed > maxListedManifestBytes {
			manifestErr = errors.New("the commit names too many manifests")
			return false
		}
		// The decoder's strings share the decoded block.
		use.name = strings.Clone(use.name)
		seen[use] = true
		unrepaired = append(unrepaired, use)
		return false
	}, nil)
	if err == nil {
		err = manifestErr
	}
	return unrepaired, err
}

// manifestUseOfRecord returns the manifest that a manifest-list record names,
// if it is one that repair may read.
func manifestUseOfRecord(record map[string]any, tableLocation string) (manifestUse, bool) {
	manifestPath, _ := record["manifest_path"].(string)
	name, ok := metadataFileName(tableLocation, absolutizeLocation(manifestPath, tableLocation))
	use := manifestUse{name: name}
	if manifestContentValue(record) == 1 {
		use.content = 1
	}
	return use, ok
}

// repairManifestFile writes a repaired copy of a manifest if it needs one.
func (m *manifestRepair) repairManifestFile(ctx context.Context, metadataDir string, use manifestUse) (copied manifestCopy) {
	err := m.withFile(ctx, metadataDir+use.name, func(ctx context.Context, raw []byte, access map[string][]byte) error {
		repaired, changed, err := repairManifest(raw, m.tableLocation, use.content)
		if err != nil || !changed {
			return err
		}
		location := repairedLocation(metadataDir, use.name)
		if err := m.saveFile(ctx, location, repaired, access); err != nil {
			return fmt.Errorf("save the repaired copy: %w", err)
		}
		copied = manifestCopy{location: location, length: int64(len(repaired))}
		return nil
	})
	if err != nil {
		return manifestCopy{err: fmt.Errorf("repair manifest %s: %w", use.name, err)}
	}
	return copied
}

// manifestContentValue reads the manifest-list entry's content field
// (0 = data, 1 = deletes); v1 lists have no such field and default to data.
// Union-typed values are decoded as a single-branch map.
func manifestContentValue(record map[string]any) int {
	value := record["content"]
	if union, isUnion := value.(map[string]any); isUnion {
		for _, branch := range union {
			value = branch
			break
		}
	}
	switch v := value.(type) {
	case int32:
		return int(v)
	case int64:
		return int(v)
	case int:
		return v
	}
	return 0
}

// fixManifestOCFMetadata fixes OCF metadata keys the spec requires of
// manifests but lax writers omit or contradict: "content" must agree with the
// manifest-list entry, which is what readers trust for scan planning, and
// "partition-spec-id" (ClickHouse writes the underscore variant).
func fixManifestOCFMetadata(listContent int) func(map[string][]byte) bool {
	return func(meta map[string][]byte) bool {
		changed := false
		content := "data"
		if listContent == 1 {
			content = "deletes"
		}
		if string(meta["content"]) != content {
			meta["content"] = []byte(content)
			changed = true
		}
		if _, ok := meta["partition-spec-id"]; !ok {
			if v, ok := meta["partition_spec_id"]; ok {
				meta["partition-spec-id"] = v
				changed = true
			}
		}
		return changed
	}
}

// repairManifest annotates a single manifest's schema and absolutizes the
// data file paths inside it. listContent is the content declared by the
// manifest-list entry referencing this manifest. The caller has checked the
// decoded size.
func repairManifest(raw []byte, tableLocation string, listContent int) ([]byte, bool, error) {
	reader, err := openManifestAvro(raw)
	if err != nil {
		return nil, false, fmt.Errorf("open manifest avro: %w", err)
	}
	defer reader.Close()
	partitionIDs, err := partitionFieldIDsFromSpec(reader.Metadata()["partition-spec"])
	if err != nil {
		return nil, false, err
	}
	return transcodeManifestAvro(raw, manifestEntryFieldIDs(partitionIDs), func(record map[string]any) bool {
		dataFile, _ := record["data_file"].(map[string]any)
		if dataFile == nil {
			return false
		}
		filePath, _ := dataFile["file_path"].(string)
		absPath := absolutizeLocation(filePath, tableLocation)
		if absPath == filePath {
			return false
		}
		dataFile["file_path"] = absPath
		return true
	}, fixManifestOCFMetadata(listContent))
}

// repairAddSnapshotUpdates rewrites the manifest-list references of
// add-snapshot updates whose manifests need repair. Repair is best effort: on
// any error the original update is kept and the commit proceeds as it would
// have without repair.
func (m *manifestRepair) repairAddSnapshotUpdates(ctx context.Context, rawUpdates []json.RawMessage) ([]json.RawMessage, bool) {
	changedAny := false
	out := make([]json.RawMessage, len(rawUpdates))
	copy(out, rawUpdates)
	for i, rawUpdate := range rawUpdates {
		var probe struct {
			Action string `json:"action"`
		}
		if err := json.Unmarshal(rawUpdate, &probe); err != nil || probe.Action != "add-snapshot" {
			continue
		}
		var update map[string]json.RawMessage
		if err := json.Unmarshal(rawUpdate, &update); err != nil {
			continue
		}
		var snapshot map[string]json.RawMessage
		if err := json.Unmarshal(update["snapshot"], &snapshot); err != nil {
			continue
		}
		var listLocation string
		if err := json.Unmarshal(snapshot["manifest-list"], &listLocation); err != nil || listLocation == "" {
			continue
		}

		repairedLocation, done := m.lists[listLocation]
		if !done {
			var err error
			repairedLocation, _, err = m.repairManifestList(ctx, listLocation)
			if err != nil {
				glog.Warningf("Iceberg: manifest repair for %s skipped: %v", listLocation, err)
			}
			m.lists[listLocation] = repairedLocation
		}
		if repairedLocation == listLocation {
			continue
		}

		locationJSON, err := json.Marshal(repairedLocation)
		if err != nil {
			continue
		}
		snapshot["manifest-list"] = locationJSON
		snapshotJSON, err := json.Marshal(snapshot)
		if err != nil {
			continue
		}
		update["snapshot"] = snapshotJSON
		updateJSON, err := json.Marshal(update)
		if err != nil {
			continue
		}
		out[i] = updateJSON
		changedAny = true
		glog.V(1).Infof("Iceberg: repaired manifest list %s -> %s", listLocation, repairedLocation)
	}
	return out, changedAny
}

// serverManifestStore reads and writes table metadata files through the filer.
// The caller of a commit names the files to read, so it has to be allowed to
// read them itself.
type serverManifestStore struct {
	server        *Server
	tableLocation string
	token         string // tells the files this store created
	mayRead       func(bucket, object string, extended map[string][]byte) bool
}

func (st *serverManifestStore) split(location string) (bucket, tablePath, fileName string, err error) {
	fileName, ok := metadataFileName(st.tableLocation, location)
	if !ok {
		return "", "", "", fmt.Errorf("%s is outside the table metadata directory", location)
	}
	bucket, tablePath, err = parseS3Location(st.tableLocation)
	return bucket, tablePath, fileName, err
}

func (st *serverManifestStore) loadFile(ctx context.Context, location string) ([]byte, map[string][]byte, error) {
	bucket, tablePath, fileName, err := st.split(location)
	if err != nil {
		return nil, nil, err
	}
	entry, err := st.server.lookupMetadataEntry(ctx, bucket, tablePath, fileName)
	if err != nil {
		return nil, nil, err
	}
	if !st.mayRead(bucket, path.Join(tablePath, "metadata", fileName), entry.Extended) {
		return nil, nil, fmt.Errorf("the caller may not read %s", fileName)
	}
	access := map[string][]byte{}
	for key, value := range entry.Extended {
		if strings.HasPrefix(key, s3_constants.AmzObjectTaggingPrefix) || key == s3_constants.ExtAmzAclKey || key == s3_constants.ExtAmzOwnerKey {
			access[key] = value
		}
	}
	data, err := st.server.readMetadataEntry(ctx, entry)
	return data, access, err
}

func (st *serverManifestStore) saveFile(ctx context.Context, location string, data []byte, access map[string][]byte) error {
	bucket, tablePath, fileName, err := st.split(location)
	if err != nil {
		return err
	}
	extended := map[string][]byte{stageTokenKey: []byte(st.token)}
	maps.Copy(extended, access)
	return st.server.saveMetadataBlob(ctx, bucket, tablePath, fileName, data, "application/avro", true, extended)
}

func (st *serverManifestStore) deleteFile(ctx context.Context, location string) error {
	bucket, tablePath, fileName, err := st.split(location)
	if err != nil {
		return err
	}
	return st.server.deleteStagedMetadataFile(ctx, bucket, tablePath, fileName, st.token)
}

// newManifestRepair is the repair of a commit of r's caller, which may read
// files with its own permissions or with the credentials that vend returns.
func (s *Server) newManifestRepair(r *http.Request, tableLocation string, vend func() iceberg.Properties) *manifestRepair {
	return newManifestRepair(&serverManifestStore{
		server:        s,
		tableLocation: tableLocation,
		token:         uuid.NewString(),
		mayRead:       s.fileReader(r, vend),
	}, tableLocation)
}

// entryReader answers for the S3 grants of a caller, and for those it has with
// credentials that the catalog vends.
type entryReader interface {
	MayReadEntry(r *http.Request, bucket, object string, extended map[string][]byte) bool
	MayReadEntryAs(r *http.Request, accessKey, sessionToken, bucket, object string, extended map[string][]byte) bool
}

func (s *Server) fileReader(r *http.Request, vend func() iceberg.Properties) func(bucket, object string, extended map[string][]byte) bool {
	reader, ok := s.authenticator.(entryReader)
	if !ok {
		open := s.authenticator == nil || s.authenticator.DefaultAllow()
		return func(string, string, map[string][]byte) bool { return open }
	}
	vended := sync.OnceValue(vend)
	return func(bucket, object string, extended map[string][]byte) bool {
		if reader.MayReadEntry(r, bucket, object, extended) {
			return true
		}
		if s.s3Endpoint == "" {
			return false
		}
		credentials := vended()
		return credentials != nil &&
			reader.MayReadEntryAs(r, credentials["s3.access-key-id"], credentials["s3.session-token"], bucket, object, extended)
	}
}

// lookupFileIDAdapter lets filer.StreamContent resolve volume locations
// through the iceberg server's filer client.
type lookupFileIDAdapter struct {
	fn wdclient.LookupFileIdFunctionType
}

func (a *lookupFileIDAdapter) GetLookupFileIdFunction() wdclient.LookupFileIdFunctionType {
	return a.fn
}

func (s *Server) lookupMetadataEntry(ctx context.Context, bucketName, tablePath, fileName string) (*filer_pb.Entry, error) {
	var entry *filer_pb.Entry
	err := s.filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{
			Directory: metadataDirPath(bucketName, tablePath),
			Name:      fileName,
		})
		if err != nil {
			return err
		}
		entry = resp.Entry
		return nil
	})
	if err != nil {
		return nil, err
	}
	if entry == nil {
		return nil, fmt.Errorf("no entry for %s", fileName)
	}
	return entry, nil
}

// readMetadataEntry returns the content of a file, following chunks for files
// that were written through the S3 gateway rather than inline by the catalog
// itself.
func (s *Server) readMetadataEntry(ctx context.Context, entry *filer_pb.Entry) ([]byte, error) {
	if len(entry.Content) > 0 || len(entry.GetChunks()) == 0 {
		return repl_util.DecryptContent(ctx, s.filerClient, entry.Content, entry)
	}
	if size := filer.FileSize(entry); size > maxRepairableManifestSize {
		return nil, fmt.Errorf("%s is %d bytes, larger than the %d byte repair limit", entry.Name, size, maxRepairableManifestSize)
	}

	fullClient, ok := s.filerClient.(filer_pb.FilerClient)
	if !ok {
		return nil, fmt.Errorf("filer client cannot resolve chunk locations")
	}
	var buf bytes.Buffer
	lookup := &lookupFileIDAdapter{fn: filer.LookupFn(fullClient)}
	stream, err := filer.PrepareStreamContentWithThrottler(ctx, lookup, filer.JwtForVolumeServer, entry.GetChunks(), 0, int64(filer.FileSize(entry)), 0)
	if err == nil {
		err = stream(&buf)
	}
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", entry.Name, err)
	}
	return repl_util.DecryptContent(ctx, s.filerClient, buf.Bytes(), entry)
}
