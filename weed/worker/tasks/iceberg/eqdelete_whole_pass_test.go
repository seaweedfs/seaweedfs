package iceberg

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"path"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/parquet-go/parquet-go"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// The whole-pass tests run compactDataFiles on a table with three partition
// specs, data files of different data sequence numbers, and equality deletes
// of each scope. Each test reads the table before and after the pass with its
// own merge-on-read: every live data file's rows, less the live equality
// deletes that apply to it under the Iceberg rule (Iceberg spec, "Scan
// Planning"):
//   - the delete's data sequence number is strictly higher;
//   - its spec is unpartitioned, or it shares the data file's spec and partition.
// eqdelete_sequence_test.go calls these pieces one at a time. These check what
// a reader sees once the pass is committed, including carried deletes and the
// sequence numbers of the merged files.
//
// Specs: 0 is unpartitioned. 1 and 2 are both identity(name) on the same
// partition field ID (2 is a re-added field, the default spec), so their
// partitions compare equal and only the spec ID tells their deletes apart.
// The table is written as a writer commits it: one snapshot per data sequence
// number, its manifests carrying that number, and their ADDED entries none
// (inherited on read).

type wholePassFile struct {
	Name      string
	Content   iceberg.ManifestEntryContent
	SpecID    int
	Partition map[int]any // by partition field ID; nil for spec 0
	Seq       int64       // the commit that wrote it
	Rows      []idNameRow
	EqFields  []int // an equality delete's columns; default {1} (id)
	// Missing lists the file in its manifest without writing it to the filer.
	Missing bool
}

var wholePassSetup = tableSetup{BucketName: "test-bucket", Namespace: "ns", TableName: "tbl"}

const wholePassNameField = 1000 // the identity(name) partition field of specs 1 and 2

// wholePassSnapshotID counts down as the sequence number counts up, so a
// snapshot ID read in place of a sequence number reorders the commits.
func wholePassSnapshotID(seq int64) int64 { return 1000 - seq }

func wholePassDataDir() string {
	return path.Join(s3tables.TablesPath, wholePassSetup.BucketName, wholePassSetup.dataPath(), "data")
}

// putIDNameParquet writes rows as an (id, name) Parquet file into dir.
func putIDNameParquet(t *testing.T, fs *fakeFilerServer, dir, name string, rows []idNameRow) int64 {
	t.Helper()
	var buf bytes.Buffer
	w := parquet.NewWriter(&buf, parquet.SchemaOf(new(idNameRow)))
	for i := range rows {
		if err := w.Write(&rows[i]); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close %s: %v", name, err)
	}
	fs.putEntry(dir, name, &filer_pb.Entry{Name: name, Content: buf.Bytes(),
		Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Unix(), FileSize: uint64(buf.Len())}})
	return int64(buf.Len())
}

// populateWholePassTable writes the files, one manifest per commit, content
// and spec, one snapshot per commit, and registers the table. A delete whose
// SpecID the table does not list is written under a spec of that ID with the
// same field, as a manifest of a spec later lost from the metadata.
func populateWholePassTable(t *testing.T, fs *fakeFilerServer, files []wholePassFile, sortOrder table.SortOrder, since ...*iceberg.Schema) table.Metadata {
	t.Helper()
	setup := wholePassSetup
	schema := newTestSchema()
	location := "s3://" + setup.BucketName + "/" + setup.dataPath()
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, sortOrder, location, nil)
	if err != nil {
		t.Fatalf("create metadata: %v", err)
	}
	builder, err := table.MetadataBuilderFromBase(meta, location)
	if err != nil {
		t.Fatalf("metadata builder: %v", err)
	}
	for _, name := range []string{"name", "name_again"} {
		spec := iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{2}, FieldID: wholePassNameField, Name: name, Transform: iceberg.IdentityTransform{}})
		if err := builder.AddPartitionSpec(&spec, false); err != nil {
			t.Fatalf("add spec %s: %v", name, err)
		}
	}
	if err := builder.SetDefaultSpecID(-1); err != nil {
		t.Fatalf("default spec: %v", err)
	}
	if meta, err = builder.Build(); err != nil {
		t.Fatalf("build metadata: %v", err)
	}
	specs := specByID(meta)
	for _, id := range []int{1, 2} {
		if s, ok := specs[id]; !ok || s.NumFields() != 1 || s.Field(0).FieldID != wholePassNameField {
			t.Fatalf("precondition: spec %d = %v, want identity(name) as field %d", id, specs[id], wholePassNameField)
		}
	}
	if meta.DefaultPartitionSpec() != 2 {
		t.Fatalf("precondition: default spec %d, want 2", meta.DefaultPartitionSpec())
	}
	specFor := func(id int) iceberg.PartitionSpec {
		if s, ok := specs[id]; ok {
			return s
		}
		return iceberg.NewPartitionSpecID(id, iceberg.PartitionField{SourceIDs: []int{2}, FieldID: wholePassNameField, Name: "name", Transform: iceberg.IdentityTransform{}})
	}

	bucketPath := path.Join(s3tables.TablesPath, setup.BucketName)
	metaDir := path.Join(bucketPath, setup.dataPath(), "metadata")
	version := meta.FormatVersion()

	type group struct {
		seq     int64
		content iceberg.ManifestEntryContent
		specID  int
	}
	entries := map[group][]iceberg.ManifestEntry{}
	rows := map[group]int64{}
	head := int64(1)
	for _, f := range files {
		var size int64
		if f.Missing {
			size = 1
		} else {
			size = putIDNameParquet(t, fs, wholePassDataDir(), f.Name, f.Rows)
		}
		partition := f.Partition
		if partition == nil {
			partition = map[int]any{}
		}
		dfb, err := iceberg.NewDataFileBuilder(specFor(f.SpecID), f.Content, setup.fileRef("data", f.Name), iceberg.ParquetFile, partition, nil, nil, int64(len(f.Rows)), size)
		if err != nil {
			t.Fatalf("build %s: %v", f.Name, err)
		}
		if f.Content == iceberg.EntryContentEqDeletes {
			fields := f.EqFields
			if fields == nil {
				fields = []int{1}
			}
			dfb.EqualityFieldIDs(fields)
		}
		g := group{f.Seq, f.Content, f.SpecID}
		snapID := wholePassSnapshotID(f.Seq) // the data sequence number is inherited from its manifest
		entries[g] = append(entries[g], iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil, dfb.Build()))
		rows[g] += int64(len(f.Rows))
		head = max(head, f.Seq)
	}

	groups := make([]group, 0, len(entries))
	for g := range entries {
		groups = append(groups, g)
	}
	sort.Slice(groups, func(i, j int) bool {
		a, b := groups[i], groups[j]
		if a.seq != b.seq {
			return a.seq < b.seq
		}
		if a.content != b.content {
			return a.content < b.content
		}
		return a.specID < b.specID
	})
	var manifests []iceberg.ManifestFile
	for _, g := range groups {
		name := fmt.Sprintf("manifest-seq%d-content%d-spec%d.avro", g.seq, g.content, g.specID)
		var written iceberg.ManifestFile
		var content []byte
		if g.content == iceberg.EntryContentData {
			var buf bytes.Buffer
			if written, err = iceberg.WriteManifest(setup.fileRef("metadata", name), &buf, version, specFor(g.specID), schema, wholePassSnapshotID(g.seq), entries[g]); err != nil {
				t.Fatalf("write %s: %v", name, err)
			}
			content = buf.Bytes()
		} else {
			written, content = writeDeleteManifestForTest(t, setup.fileRef("metadata", name), version, specFor(g.specID), schema, wholePassSnapshotID(g.seq), entries[g])
		}
		fs.putEntry(metaDir, name, &filer_pb.Entry{Name: name, Content: content,
			Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Unix(), FileSize: uint64(len(content))}})
		// as the commit's manifest list records it: the manifest carries its commit's sequence number
		mc := iceberg.ManifestContentData
		if g.content != iceberg.EntryContentData {
			mc = iceberg.ManifestContentDeletes
		}
		manifests = append(manifests, iceberg.NewManifestBuilder(version, written.FilePath(), written.Length(), int32(g.specID), wholePassSnapshotID(g.seq)).
			Content(mc).SequenceNumber(g.seq, g.seq).AddedFiles(int32(len(entries[g]))).ExistingFiles(0).DeletedFiles(0).
			AddedRows(rows[g]).ExistingRows(0).DeletedRows(0).Partitions(written.Partitions()).Build())
	}

	// one snapshot per commit, each listing the manifests committed up to it
	builder, err = table.MetadataBuilderFromBase(meta, location)
	if err != nil {
		t.Fatalf("metadata builder: %v", err)
	}
	now := time.Now().UnixMilli()
	for seq := int64(1); seq <= head; seq++ {
		var listed []iceberg.ManifestFile
		for i, g := range groups {
			if g.seq <= seq {
				listed = append(listed, manifests[i])
			}
		}
		listName := fmt.Sprintf("snap-%d.avro", seq)
		var mlBuf bytes.Buffer
		var parent *int64
		if seq > 1 {
			p := wholePassSnapshotID(seq - 1)
			parent = &p
		}
		s := seq
		if err := iceberg.WriteManifestList(version, &mlBuf, wholePassSnapshotID(seq), parent, &s, 0, listed); err != nil {
			t.Fatalf("write manifest list %d: %v", seq, err)
		}
		fs.putEntry(metaDir, listName, &filer_pb.Entry{Name: listName, Content: mlBuf.Bytes(),
			Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Unix(), FileSize: uint64(mlBuf.Len())}})
		snap := table.Snapshot{SnapshotID: wholePassSnapshotID(seq), ParentSnapshotID: parent, SequenceNumber: seq, TimestampMs: now - (head-seq)*1000,
			ManifestList: setup.fileRef("metadata", listName)}
		if err := builder.AddSnapshot(&snap); err != nil {
			t.Fatalf("add snapshot %d: %v", seq, err)
		}
	}
	if err := builder.SetSnapshotRef(table.MainBranch, wholePassSnapshotID(head), table.BranchRef); err != nil {
		t.Fatalf("set ref: %v", err)
	}
	for _, s := range since { // the schema changed after the files were written
		if err := builder.AddSchema(s); err != nil {
			t.Fatalf("add schema: %v", err)
		}
		if err := builder.SetCurrentSchemaID(-1); err != nil {
			t.Fatalf("set schema: %v", err)
		}
	}
	if meta, err = builder.Build(); err != nil {
		t.Fatalf("build metadata: %v", err)
	}

	fullMetadataJSON, _ := json.Marshal(meta)
	xattr, _ := json.Marshal(map[string]interface{}{
		"metadataVersion":  1,
		"metadataLocation": setup.fileRef("metadata", "v1.metadata.json"),
		"metadata":         map[string]interface{}{"fullMetadata": json.RawMessage(fullMetadataJSON)},
	})
	fs.putEntry(s3tables.TablesPath, setup.BucketName, &filer_pb.Entry{Name: setup.BucketName, IsDirectory: true,
		Extended: map[string][]byte{s3tables.ExtendedKeyTableBucket: []byte("true")}})
	fs.putEntry(bucketPath, setup.Namespace, &filer_pb.Entry{Name: setup.Namespace, IsDirectory: true})
	fs.putEntry(path.Join(bucketPath, setup.Namespace), setup.TableName, &filer_pb.Entry{Name: setup.TableName, IsDirectory: true,
		Extended: map[string][]byte{s3tables.ExtendedKeyMetadata: xattr}})
	return meta
}

// wholePassTableState is what a reader sees at the table's current snapshot.
type wholePassTableState struct {
	snapshotID int64
	rows       []idNameRow // sorted by id, then name
	liveData   int
	liveEqDel  []string // file names
}

// readWholePassTable reads the current snapshot with its own merge-on-read.
func readWholePassTable(t *testing.T, client filer_pb.SeaweedFilerClient) wholePassTableState {
	t.Helper()
	ctx := context.Background()
	setup := wholePassSetup
	state, err := loadCurrentMetadata(ctx, client, setup.BucketName, setup.tablePath())
	if err != nil {
		t.Fatalf("loadCurrentMetadata: %v", err)
	}
	meta := state.Metadata
	specs := specByID(meta)
	schema := newTestSchema() // the one the files were written with
	manifests, err := loadCurrentManifests(ctx, client, setup.BucketName, state.DataPath, meta)
	if err != nil {
		t.Fatalf("loadCurrentManifests: %v", err)
	}
	type file struct {
		entry iceberg.ManifestEntry
		rows  []idNameRow
	}
	var data, eqDeletes []file
	for _, mf := range manifests {
		content, err := loadFileByIcebergPath(ctx, client, setup.BucketName, state.DataPath, mf.FilePath())
		if err != nil {
			t.Fatalf("read manifest %s: %v", mf.FilePath(), err)
		}
		entries, err := s3tables.ReadManifest(mf, content, true, specs, schema)
		if err != nil {
			t.Fatalf("parse manifest %s: %v", mf.FilePath(), err)
		}
		for _, e := range entries {
			if e.DataSequenceNumber() < 0 {
				t.Fatalf("%s: no data sequence number (%d)", e.DataFile().FilePath(), e.DataSequenceNumber())
			}
			raw, err := loadFileByIcebergPath(ctx, client, setup.BucketName, state.DataPath, e.DataFile().FilePath())
			if err != nil {
				t.Fatalf("read %s: %v", e.DataFile().FilePath(), err)
			}
			f := file{entry: e, rows: readIDNameRows(t, raw)}
			switch e.DataFile().ContentType() {
			case iceberg.EntryContentData:
				data = append(data, f)
			case iceberg.EntryContentEqDeletes:
				eqDeletes = append(eqDeletes, f)
			default:
				t.Fatalf("%s: unexpected content %v", e.DataFile().FilePath(), e.DataFile().ContentType())
			}
		}
	}
	partitionKey := func(df iceberg.DataFile) string {
		spec, ok := specs[int(df.SpecID())]
		if !ok {
			t.Fatalf("%s under spec %d, which the table does not list", df.FilePath(), df.SpecID())
		}
		key, err := typedPartitionKey(spec, schema, df.Partition())
		if err != nil {
			t.Fatalf("%s: %v", df.FilePath(), err)
		}
		return key
	}
	applies := func(del, d iceberg.ManifestEntry) bool {
		if del.DataSequenceNumber() <= d.DataSequenceNumber() {
			return false
		}
		if specs[int(del.DataFile().SpecID())].IsUnpartitioned() {
			return true
		}
		return del.DataFile().SpecID() == d.DataFile().SpecID() && partitionKey(del.DataFile()) == partitionKey(d.DataFile())
	}
	// a row's values in an equality delete's columns: field 1 is id, 2 is name
	keyOf := func(del iceberg.DataFile, r idNameRow) string {
		fields := del.EqualityFieldIDs()
		if len(fields) == 0 {
			t.Fatalf("equality delete %s names no columns", del.FilePath())
		}
		var parts []string
		for _, id := range fields {
			switch id {
			case 1:
				parts = append(parts, fmt.Sprintf("id=%d", r.ID))
			case 2:
				parts = append(parts, "name="+r.Name)
			default:
				t.Fatalf("equality delete %s names field %d", del.FilePath(), id)
			}
		}
		return strings.Join(parts, ",")
	}
	out := wholePassTableState{snapshotID: meta.CurrentSnapshot().SnapshotID, liveData: len(data)}
	for _, del := range eqDeletes {
		out.liveEqDel = append(out.liveEqDel, path.Base(del.entry.DataFile().FilePath()))
	}
	sort.Strings(out.liveEqDel)
	for _, d := range data {
		partitionKey(d.entry.DataFile()) // every live data file is placeable
		for _, r := range d.rows {
			deleted := false
			for _, del := range eqDeletes {
				if !applies(del.entry, d.entry) {
					continue
				}
				for _, dr := range del.rows {
					if keyOf(del.entry.DataFile(), dr) == keyOf(del.entry.DataFile(), r) {
						deleted = true
					}
				}
			}
			if !deleted {
				out.rows = append(out.rows, r)
			}
		}
	}
	sortIDNameRows(out.rows)
	return out
}

func sortIDNameRows(rows []idNameRow) {
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].ID != rows[j].ID {
			return rows[i].ID < rows[j].ID
		}
		return rows[i].Name < rows[j].Name
	})
}

// wholePassFiles is an upsert-written table across the three specs, in three
// commits (the data sequence numbers):
//   - spec 0 (before the table was partitioned): u1, u2;
//   - spec 1, partition a: pa1, and pa2 committed with the deletes (11's new version);
//   - spec 1, partition b: pb1, and pb2 committed after the deletes (21 written again);
//   - spec 1, partition c: pc1 alone, a bin too small to compact, so deletes are carried;
//   - spec 2, partition a (equal to spec 1's a as a value): q1, q2;
//   - equality deletes, all committed at 2:
//     ea under spec 1, partition a: 11; and 20, 4 and 40, which live in partition b,
//     in spec 0 and in spec 2's a;
//     eb under spec 1, partition b: 21;
//     e2 under spec 2, partition a: 41; and 10, which lives in spec 1's a;
//     en under spec 1, partition a, by name: "zz", which no row there has;
//     eg under spec 0, global: 2, 12, 31;
//     egn under spec 0, global, by name: "zz", which u1 has.
func wholePassFiles() []wholePassFile {
	a := map[int]any{wholePassNameField: "a"}
	b := map[int]any{wholePassNameField: "b"}
	c := map[int]any{wholePassNameField: "c"}
	data, del := iceberg.EntryContentData, iceberg.EntryContentEqDeletes
	return []wholePassFile{
		{Name: "u1.parquet", Content: data, SpecID: 0, Seq: 1, Rows: []idNameRow{{1, "a"}, {2, "b"}, {3, "c"}, {5, "zz"}}},
		{Name: "u2.parquet", Content: data, SpecID: 0, Seq: 1, Rows: []idNameRow{{4, "a"}}},
		{Name: "pa1.parquet", Content: data, SpecID: 1, Partition: a, Seq: 1, Rows: []idNameRow{{10, "a"}, {11, "a"}, {12, "a"}}},
		{Name: "pa2.parquet", Content: data, SpecID: 1, Partition: a, Seq: 2, Rows: []idNameRow{{11, "a"}}},
		{Name: "pb1.parquet", Content: data, SpecID: 1, Partition: b, Seq: 1, Rows: []idNameRow{{20, "b"}, {21, "b"}}},
		{Name: "pb2.parquet", Content: data, SpecID: 1, Partition: b, Seq: 3, Rows: []idNameRow{{21, "b"}}},
		{Name: "pc1.parquet", Content: data, SpecID: 1, Partition: c, Seq: 1, Rows: []idNameRow{{30, "c"}, {31, "c"}}},
		{Name: "q1.parquet", Content: data, SpecID: 2, Partition: a, Seq: 1, Rows: []idNameRow{{40, "a"}, {41, "a"}}},
		{Name: "q2.parquet", Content: data, SpecID: 2, Partition: a, Seq: 1, Rows: []idNameRow{{42, "a"}}},
		{Name: "ea.parquet", Content: del, SpecID: 1, Partition: a, Seq: 2, Rows: []idNameRow{{11, ""}, {20, ""}, {4, ""}, {40, ""}}},
		{Name: "eb.parquet", Content: del, SpecID: 1, Partition: b, Seq: 2, Rows: []idNameRow{{21, ""}}},
		{Name: "e2.parquet", Content: del, SpecID: 2, Partition: a, Seq: 2, Rows: []idNameRow{{41, ""}, {10, ""}}},
		{Name: "en.parquet", Content: del, SpecID: 1, Partition: a, Seq: 2, Rows: []idNameRow{{0, "zz"}}, EqFields: []int{2}},
		{Name: "eg.parquet", Content: del, SpecID: 0, Seq: 2, Rows: []idNameRow{{2, ""}, {12, ""}, {31, ""}}},
		{Name: "egn.parquet", Content: del, SpecID: 0, Seq: 2, Rows: []idNameRow{{0, "zz"}}, EqFields: []int{2}},
	}
}

// the live rows of wholePassFiles under the Iceberg rule
var wholePassWant = []idNameRow{{1, "a"}, {3, "c"}, {4, "a"}, {10, "a"}, {11, "a"}, {20, "b"}, {21, "b"}, {30, "c"}, {40, "a"}, {42, "a"}}

func wholePassConfig(strategy string) Config {
	return Config{TargetFileSizeBytes: 256 * 1024 * 1024, MinInputFiles: 2, MaxCommitRetries: 3, ApplyDeletes: true,
		RewriteStrategy: strategy, SortBufferRows: minSortBufferRows}
}

func wholePassSortOrder(t *testing.T) table.SortOrder {
	t.Helper()
	so, err := table.NewSortOrder(1, []table.SortField{{SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{}, Direction: table.SortASC, NullOrder: table.NullsFirst}})
	if err != nil {
		t.Fatal(err)
	}
	return so
}

// A compaction pass over every bin keeps exactly the rows a reader saw before
// it: each delete applied by sequence number, spec and partition, the
// uncompacted bin's deletes carried, and the merged files read after them (a
// merged file given an input's lower sequence number would lose 11 and 21 to
// the carried deletes). Bin-packed and sorted, the two merge paths.
func TestAWholeCompactionPassKeepsTheLiveRowsOfAPartitionedUpsertTable(t *testing.T) {
	skipIfEqualityDeleteAvroUnsupported(t)
	for _, strategy := range []string{"binpack", "sort"} {
		t.Run(strategy, func(t *testing.T) {
			fs, client := startFakeFiler(t)
			sortOrder := table.UnsortedSortOrder
			if strategy == "sort" {
				sortOrder = wholePassSortOrder(t)
			}
			populateWholePassTable(t, fs, wholePassFiles(), sortOrder)

			before := readWholePassTable(t, client)
			if !slices.Equal(before.rows, wholePassWant) {
				t.Fatalf("precondition: the table reads %v before the pass, want %v", before.rows, wholePassWant)
			}

			result, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, wholePassSetup.BucketName, wholePassSetup.tablePath(), wholePassConfig(strategy), nil)
			if err != nil {
				t.Fatalf("compactDataFiles: %v", err)
			}
			if !strings.Contains(result, "compacted 8 files into 4 (across 4 bins)") {
				t.Fatalf("result = %q, want the four two-file bins compacted", result)
			}
			if strategy == "sort" && !strings.Contains(result, "using") {
				t.Fatalf("result = %q, want the sorted merge", result)
			}

			after := readWholePassTable(t, client)
			if after.snapshotID == before.snapshotID {
				t.Fatal("no new snapshot was committed")
			}
			if !slices.Equal(after.rows, wholePassWant) {
				t.Errorf("the table reads %v after the pass, want %v (as before it)", after.rows, wholePassWant)
			}
			// four merged files and pc1, and the global delete pc1 still needs (31)
			if after.liveData != 5 || !slices.Contains(after.liveEqDel, "eg.parquet") {
				t.Errorf("after the pass: %d live data files, deletes %v; want 5, eg.parquet among them", after.liveData, after.liveEqDel)
			}
		})
	}
}

// The same table once the column it was partitioned by is dropped. Every
// partition of that column must stay itself: a delete reaches only its own
// partition's rows, and the files keep the partition their deletes are matched
// by when their manifest is written again.
func TestMaintenanceAfterThePartitionColumnWasDroppedKeepsTheLiveRows(t *testing.T) {
	skipIfEqualityDeleteAvroUnsupported(t)
	h, ctx := NewHandler(nil), context.Background()
	setup := wholePassSetup
	for name, run := range map[string]func(client filer_pb.SeaweedFilerClient) (string, error){
		"compact": func(client filer_pb.SeaweedFilerClient) (string, error) {
			result, _, err := h.compactDataFiles(ctx, client, setup.BucketName, setup.tablePath(), wholePassConfig("binpack"), nil)
			return result, err
		},
		"rewrite_manifests": func(client filer_pb.SeaweedFilerClient) (string, error) {
			result, _, err := h.rewriteManifests(ctx, client, setup.BucketName, setup.tablePath(), Config{MinManifestsToRewrite: 2, MaxCommitRetries: 3})
			return result, err
		},
	} {
		t.Run(name, func(t *testing.T) {
			fs, client := startFakeFiler(t)
			// without the deletes by name, the dropped column
			files := slices.DeleteFunc(wholePassFiles(), func(f wholePassFile) bool { return slices.Contains(f.EqFields, 2) })
			want := slices.Insert(slices.Clone(wholePassWant), 3, idNameRow{5, "zz"})
			populateWholePassTable(t, fs, files, table.UnsortedSortOrder,
				iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true}))
			before := readWholePassTable(t, client)
			if !slices.Equal(before.rows, want) {
				t.Fatalf("precondition: the table reads %v, want %v", before.rows, want)
			}
			result, err := run(client)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			after := readWholePassTable(t, client)
			if after.snapshotID == before.snapshotID {
				t.Fatalf("%s: %q, no new snapshot was committed", name, result)
			}
			if !slices.Equal(after.rows, want) {
				t.Errorf("the table reads %v after %s, want %v (as before it)", after.rows, name, want)
			}
		})
	}
}

// The same table after an earlier version wrote its data files' partitions as
// null: which partition a delete was for cannot be told, so nothing it may
// apply to is merged, and the deletes stay.
func TestCompactionLeavesPartitionsThatWereLostAlone(t *testing.T) {
	skipIfEqualityDeleteAvroUnsupported(t)
	fs, client := startFakeFiler(t)
	files := slices.DeleteFunc(wholePassFiles(), func(f wholePassFile) bool { return slices.Contains(f.EqFields, 2) || f.SpecID == 0 })
	for i := range files {
		if files[i].Content == iceberg.EntryContentData {
			files[i].Partition = map[int]any{wholePassNameField: nil}
		}
	}
	populateWholePassTable(t, fs, files, table.UnsortedSortOrder,
		iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true}))
	before := readWholePassTable(t, client)
	result, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, wholePassSetup.BucketName, wholePassSetup.tablePath(), wholePassConfig("binpack"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if after := readWholePassTable(t, client); after.snapshotID != before.snapshotID || len(after.liveEqDel) != 3 {
		t.Errorf("%q: %d live data files and deletes %v, want the table as it was", result, after.liveData, after.liveEqDel)
	}
}

// A where filter on such a partition field does not hide the delete whose
// partition was lost: the files it was for are still left alone.
func TestCompactionWithAWhereFilterLeavesPartitionsThatWereLostAlone(t *testing.T) {
	skipIfEqualityDeleteAvroUnsupported(t)
	fs, client := startFakeFiler(t)
	files := slices.DeleteFunc(wholePassFiles(), func(f wholePassFile) bool { return f.SpecID != 2 })
	for i := range files {
		if files[i].Content == iceberg.EntryContentEqDeletes {
			files[i].Partition = map[int]any{wholePassNameField: nil}
		}
	}
	populateWholePassTable(t, fs, files, table.UnsortedSortOrder,
		iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true}))
	before := readWholePassTable(t, client)
	config := wholePassConfig("binpack")
	config.Where = "name_again = 'a'"
	result, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, wholePassSetup.BucketName, wholePassSetup.tablePath(), config, nil)
	if err != nil {
		t.Fatal(err)
	}
	if after := readWholePassTable(t, client); after.snapshotID != before.snapshotID || len(after.liveEqDel) != 1 {
		t.Errorf("%q: %d live data files and deletes %v, want the table as it was", result, after.liveData, after.liveEqDel)
	}
}

// Planning proposes no compaction that would leave every bin alone, and still
// proposes one for a table whose partitions are intact.
func TestCompactionIsNotPlannedForPartitionsThatWereLost(t *testing.T) {
	skipIfEqualityDeleteAvroUnsupported(t)
	for _, tc := range []struct {
		name  string
		lost  func(wholePassFile) bool
		where string
		want  bool
	}{
		{"intact", func(wholePassFile) bool { return false }, "", true},
		{"intact, where", func(wholePassFile) bool { return false }, "name_again = 'a'", true},
		{"data files lost", func(f wholePassFile) bool { return f.Content == iceberg.EntryContentData }, "", false},
		{"deletes lost", func(f wholePassFile) bool { return f.Content != iceberg.EntryContentData }, "", false},
		{"deletes lost, where", func(f wholePassFile) bool { return f.Content != iceberg.EntryContentData }, "name_again = 'a'", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, client := startFakeFiler(t)
			files := slices.DeleteFunc(wholePassFiles(), func(f wholePassFile) bool { return slices.Contains(f.EqFields, 2) || f.SpecID == 0 })
			for i := range files {
				if tc.lost(files[i]) {
					files[i].Partition = map[int]any{wholePassNameField: nil}
				}
			}
			meta := populateWholePassTable(t, fs, files, table.UnsortedSortOrder,
				iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true}))
			manifests, err := loadCurrentManifests(context.Background(), client, wholePassSetup.BucketName, wholePassSetup.dataPath(), meta)
			if err != nil {
				t.Fatal(err)
			}
			predicate, err := parsePartitionPredicate(tc.where, meta)
			if err != nil {
				t.Fatal(err)
			}
			got, _, err := compactionEligibility(context.Background(), client, wholePassSetup.BucketName, wholePassSetup.tablePath(), wholePassSetup.dataPath(), manifests, wholePassConfig("binpack"), meta, predicate)
			if err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Errorf("planned = %v, want %v", got, tc.want)
			}
		})
	}
}

// A v1 table keeps a removed partition field as void, and its value is null by
// definition: no partition was lost there, so the bin compacts. The same null
// under an identity field may be a lost value.
func TestAVoidPartitionFieldIsNotALostPartition(t *testing.T) {
	id := iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true}
	region := iceberg.NestedField{ID: 2, Name: "region", Type: iceberg.PrimitiveTypes.String}
	current, manifests := iceberg.NewSchema(1, id), iceberg.NewSchema(1, id, region)
	groups := []equalityDeleteGroup{{FieldIDs: []int{1}, Scope: deleteScope{specID: 1, partKey: "1000=null\x001001=i7"}}}
	bin := compactionBin{SpecID: 1, Partition: map[int]any{1000: nil, 1001: int64(7)}}
	for _, tc := range []struct {
		transform iceberg.Transform
		refused   bool
	}{
		{iceberg.VoidTransform{}, false},
		{iceberg.IdentityTransform{}, true},
	} {
		spec := iceberg.NewPartitionSpecID(1,
			iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "region", Transform: tc.transform},
			iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1001, Name: "id", Transform: iceberg.IdentityTransform{}})
		specs := map[int]iceberg.PartitionSpec{1: spec}
		if applicable, err := eqDeleteGroupsForBin(groups, bin, specs, manifests); err != nil || len(applicable) != 1 {
			t.Fatalf("precondition: %v(region): %d groups apply to the bin (%v), want 1", tc.transform, len(applicable), err)
		}
		if err := checkNullPartitions(groups, bin, specs, current, manifests); (err != nil) != tc.refused {
			t.Errorf("%v(region): %v, want refused %v", tc.transform, err, tc.refused)
		}
	}
}

// The same table where every bin compacts: the deletes are consumed and leave
// the table with the files they applied to.
func TestAWholeCompactionPassThatCompactsEveryFileRetiresTheDeletes(t *testing.T) {
	skipIfEqualityDeleteAvroUnsupported(t)
	fs, client := startFakeFiler(t)
	files := append(wholePassFiles(), wholePassFile{Name: "pc2.parquet", Content: iceberg.EntryContentData, SpecID: 1,
		Partition: map[int]any{wholePassNameField: "c"}, Seq: 3, Rows: []idNameRow{{31, "c"}}})
	populateWholePassTable(t, fs, files, table.UnsortedSortOrder)
	want := append(slices.Clone(wholePassWant), idNameRow{31, "c"}) // 31 written again after the global delete
	sortIDNameRows(want)

	if before := readWholePassTable(t, client); !slices.Equal(before.rows, want) {
		t.Fatalf("precondition: the table reads %v before the pass, want %v", before.rows, want)
	}
	if _, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, wholePassSetup.BucketName, wholePassSetup.tablePath(), wholePassConfig(""), nil); err != nil {
		t.Fatalf("compactDataFiles: %v", err)
	}
	after := readWholePassTable(t, client)
	if !slices.Equal(after.rows, want) {
		t.Errorf("the table reads %v after the pass, want %v", after.rows, want)
	}
	if after.liveData != 5 || len(after.liveEqDel) != 0 {
		t.Errorf("after the pass: %d live data files, deletes %v; want 5 merged files and no deletes", after.liveData, after.liveEqDel)
	}
}

// A delete file that cannot be read fails the whole pass: the file is named, nothing is committed, and once the file is back a reader sees
// the rows it saw before the pass.
func TestAnUnreadablePartitionDeleteFailsTheWholePass(t *testing.T) {
	skipIfEqualityDeleteAvroUnsupported(t)
	fs, client := startFakeFiler(t)
	files := wholePassFiles()
	var ea wholePassFile
	for i := range files {
		if files[i].Name == "ea.parquet" {
			files[i].Missing = true
			ea = files[i]
		}
	}
	meta := populateWholePassTable(t, fs, files, table.UnsortedSortOrder)

	_, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, wholePassSetup.BucketName, wholePassSetup.tablePath(), wholePassConfig(""), nil)
	if err == nil || !strings.Contains(err.Error(), "ea.parquet") {
		t.Fatalf("err = %v, want the pass refused and ea.parquet named", err)
	}
	state, err := loadCurrentMetadata(context.Background(), client, wholePassSetup.BucketName, wholePassSetup.tablePath())
	if err != nil {
		t.Fatal(err)
	}
	if got := state.Metadata.CurrentSnapshot().SnapshotID; got != meta.CurrentSnapshot().SnapshotID {
		t.Errorf("current snapshot %d, want %d: nothing committed", got, meta.CurrentSnapshot().SnapshotID)
	}

	// the file is back: the reader sees the rows it saw before the pass
	putIDNameParquet(t, fs, wholePassDataDir(), ea.Name, ea.Rows)
	after := readWholePassTable(t, client)
	if !slices.Equal(after.rows, wholePassWant) {
		t.Errorf("the table reads %v after the pass, want %v", after.rows, wholePassWant)
	}
}

// A delete under a spec the table does not list cannot be placed: it may apply
// to every bin, so the pass compacts nothing and commits nothing.
func TestADeleteUnderAnUnknownSpecHoldsBackTheWholePass(t *testing.T) {
	skipIfEqualityDeleteAvroUnsupported(t)
	fs, client := startFakeFiler(t)
	files := append(wholePassFiles(), wholePassFile{Name: "e9.parquet", Content: iceberg.EntryContentEqDeletes, SpecID: 9,
		Partition: map[int]any{wholePassNameField: "z"}, Seq: 2, Rows: []idNameRow{{99, ""}}})
	meta := populateWholePassTable(t, fs, files, table.UnsortedSortOrder)

	_, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, wholePassSetup.BucketName, wholePassSetup.tablePath(), wholePassConfig(""), nil)
	if err == nil || !strings.Contains(err.Error(), "e9.parquet") {
		t.Fatalf("err = %v, want the pass refused and e9.parquet named", err)
	}
	state, err := loadCurrentMetadata(context.Background(), client, wholePassSetup.BucketName, wholePassSetup.tablePath())
	if err != nil {
		t.Fatal(err)
	}
	if got := state.Metadata.CurrentSnapshot().SnapshotID; got != meta.CurrentSnapshot().SnapshotID {
		t.Errorf("current snapshot %d, want %d: nothing committed", got, meta.CurrentSnapshot().SnapshotID)
	}
}
