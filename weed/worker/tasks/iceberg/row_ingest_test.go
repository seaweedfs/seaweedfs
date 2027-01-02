package iceberg

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowchannel"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowingest"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	riBucket    = "tb"
	riTablePath = "ns/t"
)

var (
	riCatalogDir  = path.Join(s3tables.TablesPath, riBucket, "ns")
	riCatalogPath = path.Join(riCatalogDir, "t")
	riWarehouse   = path.Join(s3tables.TablesPath, riBucket, riTablePath)
)

// rowIngestFixture is an Iceberg v2 table with ingestion enabled on an
// in-memory filer that checks table locks, and a gateway's admission side.
type rowIngestFixture struct {
	fs    *s3tablestest.MemFiler
	in    *rowchannel.Ingester
	table rowchannel.Table

	mu      sync.Mutex
	creates []*filer_pb.CreateEntryRequest
	hook    func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error)
	refuse  func(dir, name string) string
}

func riSchema() *iceberg.Schema {
	return iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String},
	)
}

func newRowIngestFixture(t *testing.T, spec iceberg.PartitionSpec) *rowIngestFixture {
	t.Helper()
	return newRowIngestFixtureWith(t, riSchema(), spec, rowchannel.Limits{})
}

func newRowIngestFixtureWith(t *testing.T, schema *iceberg.Schema, spec iceberg.PartitionSpec, limits rowchannel.Limits) *rowIngestFixture {
	t.Helper()
	fs := s3tablestest.Start(t)
	fs.ServeVolumes(t)
	meta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, "s3://"+riBucket+"/"+riTablePath, iceberg.Properties{"format-version": "2"})
	if err != nil {
		t.Fatal(err)
	}
	full, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	record, err := json.Marshal(map[string]any{
		"name": "t", "namespace": "ns", "format": s3tables.FormatIceberg, "ownerAccountId": "111122223333",
		"metadataVersion":  1,
		"createdAt":        time.Now(),
		"metadataLocation": "s3://" + riBucket + "/" + riTablePath + "/metadata/v1.metadata.json",
		"metadata":         map[string]any{"fullMetadata": json.RawMessage(full)},
	})
	if err != nil {
		t.Fatal(err)
	}
	fs.Put(s3tables.TablesPath, riBucket, map[string][]byte{s3tables.ExtendedKeyTableBucket: []byte("true")})
	fs.Put(path.Join(s3tables.TablesPath, riBucket), "ns", nil)
	fs.Put(riCatalogDir, "t", map[string][]byte{
		s3tables.ExtendedKeyMetadata:        record,
		s3tables.ExtendedKeyEntryType:       []byte(s3tables.EntryTypeTable),
		s3tables.ExtendedKeyMetadataVersion: metadataVersionXattr(1),
	})
	tbl, err := rowchannel.Enable(context.Background(), fs.Client, riCatalogPath, rowchannel.EnableOptions{Replication: "000", Limits: limits})
	if err != nil {
		t.Fatalf("enable: %v", err)
	}
	f := &rowIngestFixture{fs: fs, in: rowchannel.NewIngester(singleFilerClient{fs.Client}), table: tbl}
	fs.OnCreate(func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		f.mu.Lock()
		f.creates = append(f.creates, req)
		hook := f.hook
		f.mu.Unlock()
		if hook != nil {
			return hook(req)
		}
		return nil, nil
	})
	fs.RejectDelete = func(dir, name string) string {
		f.mu.Lock()
		refuse := f.refuse
		f.mu.Unlock()
		if refuse != nil {
			return refuse(dir, name)
		}
		return ""
	}
	return f
}

func (f *rowIngestFixture) onCreate(hook func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hook = hook
}

func (f *rowIngestFixture) onDelete(refuse func(dir, name string) string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refuse = refuse
}

func (f *rowIngestFixture) createRequests() []*filer_pb.CreateEntryRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.creates)
}

func (f *rowIngestFixture) metadata(t *testing.T) *tableState {
	t.Helper()
	state, err := loadCurrentMetadata(context.Background(), f.fs.Client, riBucket, riTablePath)
	if err != nil {
		t.Fatal(err)
	}
	return state
}

// admit validates rows of ids as JSON against the table's current schema
// and spec, and admits them as one batch.
func (f *rowIngestFixture) admit(t *testing.T, ids ...int) rowchannel.BatchRef {
	t.Helper()
	meta := f.metadata(t).Metadata
	return f.admitAs(t, meta.CurrentSchema(), meta.PartitionSpec(), ids...)
}

// validated is rows of ids as JSON, validated against schema.
func (f *rowIngestFixture) validated(t *testing.T, schema *iceberg.Schema, ids ...int) *rowingest.Batch {
	t.Helper()
	v, err := rowingest.NewValidator(schema)
	if err != nil {
		t.Fatal(err)
	}
	var payload strings.Builder
	for _, id := range ids {
		fmt.Fprintf(&payload, "{\"id\":%d,\"name\":\"row-%d\"}\n", id, id)
	}
	b, err := v.Decode(rowingest.FormatJSON, []byte(payload.String()))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// admitRow admits row, decoded with decodedWith, as a batch of schema.
func (f *rowIngestFixture) admitRow(t *testing.T, schema, decodedWith *iceberg.Schema, row string) rowchannel.BatchRef {
	t.Helper()
	v, err := rowingest.NewValidator(decodedWith)
	if err != nil {
		t.Fatal(err)
	}
	b, err := v.Decode(rowingest.FormatJSON, []byte(row))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Release()
	return f.admitBatch(t, schema, *iceberg.UnpartitionedSpec, b)
}

func (f *rowIngestFixture) admitAs(t *testing.T, schema *iceberg.Schema, spec iceberg.PartitionSpec, ids ...int) rowchannel.BatchRef {
	t.Helper()
	b := f.validated(t, schema, ids...)
	defer b.Release()
	return f.admitBatch(t, schema, spec, b)
}

func (f *rowIngestFixture) admitBatch(t *testing.T, schema *iceberg.Schema, spec iceberg.PartitionSpec, b *rowingest.Batch) rowchannel.BatchRef {
	t.Helper()
	state, _, err := f.in.Read(context.Background(), f.table)
	if err != nil {
		t.Fatal(err)
	}
	ref, err := f.in.Admit(context.Background(), f.table, state.Generation, rowchannel.Batch{Schema: schema, Spec: spec, Record: b.Record, PayloadBytes: b.Bytes})
	if err != nil {
		t.Fatalf("admit %d rows: %v", b.Rows, err)
	}
	return ref
}

func (f *rowIngestFixture) runner(owner string) *rowIngest {
	return newRowIngest(&Handler{}, f.fs.Client, owner)
}

func (f *rowIngestFixture) run(t *testing.T) (*rowIngestResult, error) {
	t.Helper()
	return f.runner("worker").run(context.Background(), riBucket, riTablePath, &f.table)
}

func (f *rowIngestFixture) mustRun(t *testing.T) *rowIngestResult {
	t.Helper()
	result, err := f.run(t)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	return result
}

func (f *rowIngestFixture) ingest(t *testing.T) s3tables.IngestState {
	t.Helper()
	entry := f.fs.Get(riCatalogDir, "t")
	record, err := rowchannel.ReadRecord(entry)
	if err != nil {
		t.Fatal(err)
	}
	return record.Ingest
}

func (f *rowIngestFixture) head(t *testing.T) rowchannel.Head {
	t.Helper()
	state, _, err := f.in.Read(context.Background(), f.table)
	if err != nil {
		t.Fatal(err)
	}
	return state.Head
}

// batchFiles lists the batch files left in the channel.
func (f *rowIngestFixture) batchFiles() []string {
	return f.names(f.table.Root() + "/batches")
}

func (f *rowIngestFixture) names(dir string) []string {
	var names []string
	_ = filer_pb.ReadDirAllEntries(context.Background(), singleFilerClient{f.fs.Client}, util.FullPath(dir), "", func(entry *filer_pb.Entry, isLast bool) error {
		names = append(names, entry.Name)
		return nil
	})
	return names
}

// snapshots lists the table's snapshots from the current one back.
func (f *rowIngestFixture) snapshots(t *testing.T) []table.Snapshot {
	t.Helper()
	meta := f.metadata(t).Metadata
	var out []table.Snapshot
	for s := meta.CurrentSnapshot(); s != nil; {
		out = append(out, *s)
		if s.ParentSnapshotID == nil {
			break
		}
		s = meta.SnapshotByID(*s.ParentSnapshotID)
	}
	return out
}

// committed reads the ids of every row the current snapshot holds, sorted,
// and the data files holding them.
func (f *rowIngestFixture) committed(t *testing.T) ([]int64, []iceberg.DataFile) {
	t.Helper()
	ctx := context.Background()
	state := f.metadata(t)
	snapshot := state.Metadata.CurrentSnapshot()
	if snapshot == nil {
		return nil, nil
	}
	list, err := loadFileByIcebergPath(ctx, f.fs.Client, riBucket, state.DataPath, snapshot.ManifestList)
	if err != nil {
		t.Fatal(err)
	}
	manifests, err := s3tables.ReadManifestList(list)
	if err != nil {
		t.Fatal(err)
	}
	var ids []int64
	var files []iceberg.DataFile
	for _, mf := range manifests {
		data, err := loadFileByIcebergPath(ctx, f.fs.Client, riBucket, state.DataPath, mf.FilePath())
		if err != nil {
			t.Fatal(err)
		}
		entries, err := s3tables.ReadManifest(mf, data, true, specByID(state.Metadata), state.Metadata.CurrentSchema())
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			df := entry.DataFile()
			files = append(files, df)
			got := f.fileIDs(t, state.DataPath, df.FilePath())
			if int64(len(got)) != df.Count() {
				t.Fatalf("%s holds %d rows, its manifest says %d", df.FilePath(), len(got), df.Count())
			}
			ids = append(ids, got...)
		}
	}
	slices.Sort(ids)
	return ids, files
}

func (f *rowIngestFixture) fileIDs(t *testing.T, dataPath, filePath string) []int64 {
	t.Helper()
	data, err := loadFileByIcebergPath(context.Background(), f.fs.Client, riBucket, dataPath, filePath)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := file.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if id := reader.MetaData().Schema.Column(0).SchemaNode().FieldID(); id != 1 {
		t.Fatalf("%s: column id carries field id %d", filePath, id)
	}
	fileReader, err := pqarrow.NewFileReader(reader, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := fileReader.ReadTable(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Release()
	var ids []int64
	for _, chunk := range tbl.Column(0).Data().Chunks() {
		col := chunk.(*array.Int64)
		for i := 0; i < col.Len(); i++ {
			ids = append(ids, col.Value(i))
		}
	}
	return ids
}

func idRange(from, to int) []int64 {
	var out []int64
	for i := from; i <= to; i++ {
		out = append(out, int64(i))
	}
	return out
}

// requireCommitted checks the table holds want exactly once, the watermark
// covers every admitted batch, the snapshots' sequence ranges follow each
// other up to it, and no batch is left in the channel.
func (f *rowIngestFixture) requireCommitted(t *testing.T, want []int64) {
	t.Helper()
	ids, _ := f.committed(t)
	if !slices.Equal(ids, want) {
		t.Fatalf("table holds %v, want %v", ids, want)
	}
	head, ingest := f.head(t), f.ingest(t)
	if ingest.Watermark != (s3tables.Watermark{Sequence: head.Sequence, Rows: head.Rows, Bytes: head.Bytes}) {
		t.Fatalf("watermark %+v, head %+v", ingest.Watermark, head)
	}
	var next uint64 = 1
	snapshots := f.snapshots(t)
	slices.Reverse(snapshots)
	var rows int64
	for _, s := range snapshots {
		var first, last uint64
		if _, err := fmt.Sscanf(s.Summary.Properties[rowIngestSequencesProperty], "%d-%d", &first, &last); err != nil || first != next || last < first {
			t.Fatalf("snapshot %d records sequences %q, want from %d", s.SnapshotID, s.Summary.Properties[rowIngestSequencesProperty], next)
		}
		if s.Summary.Properties[rowIngestIncarnationProperty] != f.table.Incarnation {
			t.Fatalf("snapshot %d incarnation %q", s.SnapshotID, s.Summary.Properties[rowIngestIncarnationProperty])
		}
		var added int64
		fmt.Sscan(s.Summary.Properties["added-records"], &added)
		rows += added
		next = last + 1
	}
	if next-1 != ingest.Watermark.Sequence || uint64(rows) != ingest.Watermark.Rows {
		t.Fatalf("snapshots cover sequences to %d and %d rows, watermark %+v", next-1, rows, ingest.Watermark)
	}
	if left := f.batchFiles(); len(left) != 0 {
		t.Fatalf("batches left after commit: %v", left)
	}
}

func isWarehouseWrite(req *filer_pb.CreateEntryRequest) bool {
	return strings.HasPrefix(req.Directory+"/", riWarehouse+"/")
}

func isCatalogWrite(req *filer_pb.CreateEntryRequest) bool {
	return req.Directory == riCatalogDir && req.Entry.GetName() == "t"
}

func TestRowIngestCommitsAdmittedRowsOnce(t *testing.T) {
	f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
	f.admit(t, 1, 2, 3)
	f.admit(t, 4, 5)
	f.admit(t, 6)

	result := f.mustRun(t)
	if !result.committed || result.first != 1 || result.last != 3 || result.rows != 6 || result.files != 1 || result.more {
		t.Fatalf("result %+v", result)
	}
	f.requireCommitted(t, idRange(1, 6))
	if head, ingest := f.head(t), f.ingest(t); head.Rows-ingest.Watermark.Rows != 0 {
		t.Fatalf("buffered rows %d", head.Rows-ingest.Watermark.Rows)
	}

	var warehouse int
	for _, req := range f.createRequests() {
		if isWarehouseWrite(req) {
			warehouse++
			if !req.RequireNoTtl || !req.Fsync {
				t.Fatalf("warehouse write %s/%s: require_no_ttl %v fsync %v", req.Directory, req.Entry.Name, req.RequireNoTtl, req.Fsync)
			}
		}
		if isCatalogWrite(req) && (req.LockName != f.table.LockName() || !req.Fsync) {
			t.Fatalf("catalog write names lock %q fsync %v", req.LockName, req.Fsync)
		}
	}
	if warehouse < 4 {
		t.Fatalf("%d warehouse writes", warehouse)
	}

	// nothing pending: no new snapshot
	if result := f.mustRun(t); result.committed || result.message != "nothing pending" {
		t.Fatalf("second run %+v", result)
	}
	if n := len(f.snapshots(t)); n != 1 {
		t.Fatalf("%d snapshots", n)
	}

	f.admit(t, 7, 8)
	if result := f.mustRun(t); !result.committed || result.first != 4 || result.last != 4 {
		t.Fatalf("third run %+v", result)
	}
	f.requireCommitted(t, idRange(1, 8))
}

// The first commit of a table created without a location goes to the table's
// warehouse location and makes the metadata name it.
func TestRowIngestFirstCommitStaysInTheWarehouseLocation(t *testing.T) {
	f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
	const warehouse = "s3://" + riBucket + "/ns/created-9f1c"
	err := s3tables.MutateCatalogEntry(context.Background(), f.fs.Client, riCatalogPath, nil, func(entry *filer_pb.Entry) error {
		var record map[string]any
		if err := json.Unmarshal(entry.Extended[s3tables.ExtendedKeyMetadata], &record); err != nil {
			return err
		}
		delete(record, "metadataLocation")
		record["warehouseLocation"] = warehouse
		data, err := json.Marshal(record)
		entry.Extended[s3tables.ExtendedKeyMetadata] = data
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	f.admit(t, 1, 2)
	f.mustRun(t)
	f.requireCommitted(t, idRange(1, 2))

	state := f.metadata(t)
	if !strings.HasPrefix(state.MetadataLocation, warehouse+"/metadata/") || state.Metadata.Location() != warehouse {
		t.Fatalf("committed %s located at %s, want both under %s", state.MetadataLocation, state.Metadata.Location(), warehouse)
	}
	for _, req := range f.createRequests() {
		if strings.HasPrefix(req.Directory+"/", riCatalogPath+"/") {
			t.Fatalf("wrote %s/%s under the table's name path", req.Directory, req.Entry.Name)
		}
	}
}

// Rows land in one data file per partition value, under its partition path,
// and a run stops at the run size, leaving the rest for the next.
func TestRowIngestPartitionsAndRunSize(t *testing.T) {
	spec := iceberg.NewPartitionSpecID(0, iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "id_bucket", Transform: iceberg.BucketTransform{NumBuckets: 3}})
	f := newRowIngestFixture(t, spec)
	first := f.admit(t, 1, 2, 3, 4, 5, 6)
	f.admit(t, 7, 8, 9)
	f.admit(t, 10, 11, 12)
	defer func(old int64) { rowIngestRunBytes = old }(rowIngestRunBytes)
	rowIngestRunBytes = int64(first.Bytes) + 1

	result := f.mustRun(t)
	if !result.committed || result.last != 1 || !result.more {
		t.Fatalf("first run %+v", result)
	}
	ids, files := f.committed(t)
	if !slices.Equal(ids, idRange(1, 6)) {
		t.Fatalf("first run committed %v", ids)
	}
	meta := f.metadata(t).Metadata
	partitioner, err := rowingest.NewPartitioner(meta.CurrentSchema(), meta.PartitionSpec())
	if err != nil {
		t.Fatal(err)
	}
	buckets := map[any]bool{}
	for _, id := range idRange(1, 6) {
		buckets[bucketOf(t, partitioner, id)] = true
	}
	if len(files) != len(buckets) || len(buckets) < 2 {
		t.Fatalf("%d files for %d buckets", len(files), len(buckets))
	}
	for _, df := range files {
		bucket := df.Partition()[1000]
		if !strings.Contains(df.FilePath(), fmt.Sprintf("/data/id_bucket=%v/", bucket)) {
			t.Fatalf("file %s of bucket %v", df.FilePath(), bucket)
		}
		for _, id := range f.fileIDs(t, f.metadata(t).DataPath, df.FilePath()) {
			if got := bucketOf(t, partitioner, id); got != bucket {
				t.Fatalf("row %d of bucket %v in the file of bucket %v", id, got, bucket)
			}
		}
	}
	f.mustRun(t)
	f.mustRun(t)
	f.requireCommitted(t, idRange(1, 12))
}

func bucketOf(t *testing.T, p *rowingest.Partitioner, id int64) any {
	t.Helper()
	v, err := rowingest.NewValidator(riSchema())
	if err != nil {
		t.Fatal(err)
	}
	b, err := v.Decode(rowingest.FormatJSON, []byte(fmt.Sprintf("{\"id\":%d}\n", id)))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Release()
	if err := p.Assign(b); err != nil {
		t.Fatal(err)
	}
	return b.Partitions[0].Values[1000]
}

// crash makes the run fail at the first request match picks, as a worker
// that dies there: nothing it staged is deleted, and its locks run out.
func (f *rowIngestFixture) crash(t *testing.T, match func(req *filer_pb.CreateEntryRequest) bool) error {
	t.Helper()
	var once sync.Once
	f.onCreate(func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		hit := false
		if match(req) {
			once.Do(func() { hit = true })
		}
		if hit {
			return nil, status.Error(codes.Unavailable, "worker died")
		}
		return nil, nil
	})
	f.onDelete(func(dir, name string) string { return "worker died" })
	_, err := f.run(t)
	f.onCreate(nil)
	f.onDelete(nil)
	f.fs.ExpireLock(f.table.LockName())
	f.fs.ExpireLock(rowIngestLockName(f.table))
	if err == nil {
		t.Fatal("the crashing run succeeded")
	}
	return err
}

// Every crash point of a run leaves the batches it did not commit, and a
// later run commits each row once.
func TestRowIngestRecoversFromEachCrashPoint(t *testing.T) {
	for _, tc := range []struct {
		name  string
		match func(req *filer_pb.CreateEntryRequest) bool
	}{
		{"before Parquet", func(req *filer_pb.CreateEntryRequest) bool {
			return strings.HasPrefix(req.Directory, riWarehouse+"/data")
		}},
		{"after Parquet before manifests", func(req *filer_pb.CreateEntryRequest) bool {
			return req.Directory == riWarehouse+"/metadata"
		}},
		{"after metadata before publish", func(req *filer_pb.CreateEntryRequest) bool {
			return isCatalogWrite(req)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
			f.admit(t, 1, 2)
			f.admit(t, 3)
			f.crash(t, tc.match)
			if ingest := f.ingest(t); ingest.Watermark != (s3tables.Watermark{}) {
				t.Fatalf("watermark %+v after the crash", ingest.Watermark)
			}
			if n := len(f.snapshots(t)); n != 0 {
				t.Fatalf("%d snapshots after the crash", n)
			}
			if left := f.batchFiles(); len(left) != 2 {
				t.Fatalf("batches after the crash: %v", left)
			}
			f.admit(t, 4)
			f.mustRun(t)
			f.requireCommitted(t, idRange(1, 4))
		})
	}
}

// A crash after the commit, before or while its batches are deleted, keeps
// the commit; the next run deletes the rest and commits nothing again.
func TestRowIngestRecoversFromACrashAroundTheTrim(t *testing.T) {
	for _, deletes := range []int{0, 1} {
		t.Run(fmt.Sprintf("after %d deletes", deletes), func(t *testing.T) {
			f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
			f.admit(t, 1)
			f.admit(t, 2)
			f.admit(t, 3)
			var mu sync.Mutex
			allowed := deletes
			f.onDelete(func(dir, name string) string {
				mu.Lock()
				defer mu.Unlock()
				if dir != f.table.Root()+"/batches" {
					return ""
				}
				if allowed == 0 {
					return "worker died"
				}
				allowed--
				return ""
			})
			result, err := f.run(t)
			f.onDelete(nil)
			if err == nil || result == nil || !result.committed {
				t.Fatalf("run %+v %v, want a commit with a failed trim", result, err)
			}
			if left := f.batchFiles(); len(left) != 3-deletes {
				t.Fatalf("batches after the failed trim: %v", left)
			}
			if result := f.mustRun(t); result.committed {
				t.Fatalf("rerun committed again: %+v", result)
			}
			f.requireCommitted(t, idRange(1, 3))
			if n := len(f.snapshots(t)); n != 1 {
				t.Fatalf("%d snapshots", n)
			}
		})
	}
}

// A commit whose reply is lost is read back: one that landed counts once,
// one that did not is committed by the next run.
func TestRowIngestCommitReplyLost(t *testing.T) {
	t.Run("landed", func(t *testing.T) {
		f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
		f.admit(t, 1, 2)
		var once sync.Once
		f.fs.AfterCreate(func(req *filer_pb.CreateEntryRequest, resp *filer_pb.CreateEntryResponse) error {
			var lost error
			if isCatalogWrite(req) && resp.ErrorCode == filer_pb.FilerError_OK {
				once.Do(func() { lost = status.Error(codes.Unavailable, "reply lost") })
			}
			return lost
		})
		result := f.mustRun(t)
		f.fs.AfterCreate(nil)
		if !result.committed {
			t.Fatalf("run %+v", result)
		}
		f.admit(t, 3)
		f.mustRun(t)
		f.requireCommitted(t, idRange(1, 3))
		if n := len(f.snapshots(t)); n != 2 {
			t.Fatalf("%d snapshots", n)
		}
	})
	t.Run("not landed", func(t *testing.T) {
		f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
		f.admit(t, 1, 2)
		var once sync.Once
		f.onCreate(func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
			var lost error
			if isCatalogWrite(req) {
				once.Do(func() { lost = status.Error(codes.Unavailable, "reply lost") })
			}
			return nil, lost
		})
		_, err := f.run(t)
		f.onCreate(nil)
		if !errors.Is(err, errCommitOutcomeUnknown) {
			t.Fatalf("run: %v, want an unknown outcome", err)
		}
		if ingest := f.ingest(t); ingest.Watermark.Sequence != 0 || len(f.batchFiles()) != 1 {
			t.Fatalf("watermark %+v batches %v", ingest.Watermark, f.batchFiles())
		}
		f.mustRun(t)
		f.requireCommitted(t, idRange(1, 2))
	})
}

// A second worker of the table backs off while one runs, and two workers
// started together commit each row once.
func TestRowIngestCompetingWorkers(t *testing.T) {
	f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
	f.admit(t, 1, 2)
	defer func(old time.Duration) { rowIngestWorkerWait = old }(rowIngestWorkerWait)
	rowIngestWorkerWait = 500 * time.Millisecond

	other, err := cluster.NewLockClientVia(f.fs.Client).NewBlockingLongLivedLockContext(context.Background(), rowIngestLockName(f.table), "other worker", 0, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.run(t); !errors.Is(err, errRowIngestBusy) {
		t.Fatalf("run beside another worker: %v", err)
	}
	other.Stop()
	if n := len(f.snapshots(t)); n != 0 {
		t.Fatalf("%d snapshots", n)
	}

	f.admit(t, 3)
	rowIngestWorkerWait = 10 * time.Second
	var wg sync.WaitGroup
	results := make([]*rowIngestResult, 2)
	errs := make([]error, 2)
	for i := range results {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i], errs[i] = f.runner(fmt.Sprintf("worker-%d", i)).run(context.Background(), riBucket, riTablePath, nil)
		}(i)
	}
	wg.Wait()
	commits := 0
	for i := range results {
		if errs[i] != nil {
			t.Fatalf("worker %d: %v", i, errs[i])
		}
		if results[i].committed {
			commits++
		}
	}
	if commits != 1 {
		t.Fatalf("%d workers committed: %+v %+v", commits, results[0], results[1])
	}
	f.requireCommitted(t, idRange(1, 3))
}

// A worker that lost its worker lock while another committed the same
// batches finds the watermark moved and publishes nothing.
func TestRowIngestWatermarkMovedUnderAStaleWorker(t *testing.T) {
	f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
	f.admit(t, 1, 2)
	var taken atomic.Bool
	f.onCreate(func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		if strings.HasPrefix(req.Directory, riWarehouse+"/data") && taken.CompareAndSwap(false, true) {
			f.fs.ExpireLock(rowIngestLockName(f.table))
			if _, err := f.runner("new worker").run(context.Background(), riBucket, riTablePath, nil); err != nil {
				t.Errorf("new worker: %v", err)
			}
		}
		return nil, nil
	})
	result, err := f.run(t)
	f.onCreate(nil)
	if err != nil || result.committed || !strings.Contains(result.message, errRowIngestWatermarkMoved.Error()) {
		t.Fatalf("stale worker %+v %v", result, err)
	}
	f.requireCommitted(t, idRange(1, 2))
	if n := len(f.snapshots(t)); n != 1 {
		t.Fatalf("%d snapshots", n)
	}
	if n := len(f.dataFileNames(t)); n != 1 {
		t.Fatalf("the stale worker left %d data files", n)
	}
}

func (f *rowIngestFixture) dataFileNames(t *testing.T) []string {
	return f.names(riWarehouse + "/data")
}

// A worker whose table lock was taken over while it committed is refused by
// the filer and publishes nothing.
func TestRowIngestStaleTableLockIsRefused(t *testing.T) {
	f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
	f.admit(t, 1, 2)
	var once sync.Once
	var holder *cluster.LiveLock
	f.onCreate(func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		if isCatalogWrite(req) {
			once.Do(func() {
				f.fs.ExpireLock(f.table.LockName())
				var err error
				holder, err = cluster.NewLockClientVia(f.fs.Client).NewBlockingLongLivedLockContext(context.Background(), f.table.LockName(), "new holder", 0, time.Second)
				if err != nil {
					t.Errorf("take over the table lock: %v", err)
				}
			})
		}
		return nil, nil
	})
	_, err := f.run(t)
	f.onCreate(nil)
	if holder != nil {
		holder.Stop()
	}
	if !errors.Is(err, errTableLockLost) {
		t.Fatalf("run with a lost table lock: %v", err)
	}
	if ingest := f.ingest(t); ingest.Watermark.Sequence != 0 || len(f.snapshots(t)) != 0 || len(f.batchFiles()) != 1 {
		t.Fatalf("watermark %+v snapshots %d batches %v", ingest.Watermark, len(f.snapshots(t)), f.batchFiles())
	}
	if n := len(f.dataFileNames(t)); n != 0 {
		t.Fatalf("the refused commit left %d data files", n)
	}
	f.mustRun(t)
	f.requireCommitted(t, idRange(1, 2))
}

// A warehouse path that resolves to a TTL fails the commit before anything
// is published and keeps the batches; once the rule is gone the next run
// commits them.
func TestRowIngestTTLOnTheWarehouseFailsTheCommit(t *testing.T) {
	for _, dir := range []string{"/data", "/metadata"} {
		t.Run(dir, func(t *testing.T) {
			f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
			f.admit(t, 1, 2)
			f.onCreate(func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
				if req.RequireNoTtl && strings.HasPrefix(req.Directory, riWarehouse+dir) {
					return &filer_pb.CreateEntryResponse{ErrorCode: filer_pb.FilerError_TTL_NOT_ALLOWED, Error: "path resolves to TTL 1h"}, nil
				}
				return nil, nil
			})
			_, err := f.run(t)
			f.onCreate(nil)
			if !errors.Is(err, filer_pb.ErrTtlNotAllowed) {
				t.Fatalf("run under a TTL rule: %v", err)
			}
			if ingest := f.ingest(t); ingest.Watermark.Sequence != 0 || len(f.snapshots(t)) != 0 || len(f.batchFiles()) != 1 {
				t.Fatalf("watermark %+v snapshots %d batches %v", ingest.Watermark, len(f.snapshots(t)), f.batchFiles())
			}
			f.mustRun(t)
			f.requireCommitted(t, idRange(1, 2))
		})
	}
}

// Replaying a range after every kind of failed attempt adds no row twice.
func TestRowIngestReplayAddsNoDuplicates(t *testing.T) {
	f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
	next := 1
	var want []int64
	for round := 0; round < 4; round++ {
		f.admit(t, next, next+1)
		f.admit(t, next+2)
		want = append(want, idRange(next, next+2)...)
		next += 3
		switch round {
		case 0:
			f.crash(t, isCatalogWrite)
		case 1:
			f.crash(t, func(req *filer_pb.CreateEntryRequest) bool { return req.Directory == riWarehouse+"/metadata" })
		case 2:
			var once sync.Once
			f.fs.AfterCreate(func(req *filer_pb.CreateEntryRequest, resp *filer_pb.CreateEntryResponse) error {
				var lost error
				if isCatalogWrite(req) {
					once.Do(func() { lost = status.Error(codes.Unavailable, "reply lost") })
				}
				return lost
			})
			f.mustRun(t)
			f.fs.AfterCreate(nil)
		}
		f.mustRun(t)
		f.mustRun(t)
		f.requireCommitted(t, want)
	}
}

// Batches admitted under another schema or spec than the table's stop the
// run there: the batches before them commit, they stay pending.
func TestRowIngestStopsAtASchemaChange(t *testing.T) {
	f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
	meta := f.metadata(t).Metadata
	f.admit(t, 1, 2)
	evolved := iceberg.NewSchema(1, append(meta.CurrentSchema().Fields(),
		iceberg.NestedField{ID: 3, Name: "note", Type: iceberg.PrimitiveTypes.String})...)
	f.admitAs(t, evolved, meta.PartitionSpec(), 3)

	result, err := f.run(t)
	if err != nil || !result.committed || result.last != 1 || !result.more {
		t.Fatalf("run up to the change: %+v %v", result, err)
	}
	if _, err := f.run(t); !errors.Is(err, errRowIngestSchemaChanged) {
		t.Fatalf("run at the change: %v", err)
	}
	if ingest := f.ingest(t); ingest.Watermark.Sequence != 1 || len(f.batchFiles()) != 1 {
		t.Fatalf("watermark %+v batches %v", ingest.Watermark, f.batchFiles())
	}

	// the table moving to the batch's schema lets it commit
	state := f.metadata(t)
	builder, err := table.MetadataBuilderFromBase(state.Metadata, absoluteIcebergPath(riBucket, state.DataPath, "metadata", state.MetadataFileName))
	if err != nil {
		t.Fatal(err)
	}
	if err := builder.AddSchema(evolved); err != nil {
		t.Fatal(err)
	}
	if err := builder.SetCurrentSchemaID(1); err != nil {
		t.Fatal(err)
	}
	evolvedMeta, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	full, err := json.Marshal(evolvedMeta)
	if err != nil {
		t.Fatal(err)
	}
	if err := updateTableMetadataXattr(context.Background(), f.fs.Client, riCatalogPath, state.MetadataVersion, full, absoluteIcebergPath(riBucket, state.DataPath, "metadata", "v3.metadata.json"), ""); err != nil {
		t.Fatal(err)
	}
	if result := f.mustRun(t); !result.committed || result.last != 2 {
		t.Fatalf("run after the table moved: %+v", result)
	}
	f.requireCommitted(t, idRange(1, 3))
}

// A batch whose rows have other columns than the schema it was admitted under
// stays pending; the batches before it commit.
func TestRowIngestKeepsABatchOfOtherColumnsPending(t *testing.T) {
	for name, other := range map[string]*iceberg.Schema{
		"exchanged": iceberg.NewSchema(0,
			iceberg.NestedField{ID: 2, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			iceberg.NestedField{ID: 1, Name: "name", Type: iceberg.PrimitiveTypes.String}),
		"type": iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.String, Required: true},
			iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String}),
		"nullable": iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
			iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String}),
	} {
		t.Run(name, func(t *testing.T) {
			f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
			f.admit(t, 1, 2)
			row := `{"id":3,"name":"row-3"}`
			if name == "type" {
				row = `{"id":"3","name":"row-3"}`
			}
			f.admitRow(t, riSchema(), other, row)

			result, err := f.run(t)
			if err != nil || !result.committed || result.last != 1 || !result.more {
				t.Fatalf("run up to the batch: %+v %v", result, err)
			}
			if _, err := f.run(t); !errors.Is(err, errRowIngestSchemaChanged) {
				t.Fatalf("run at the batch: %v", err)
			}
			if ingest := f.ingest(t); ingest.Watermark.Sequence != 1 || len(f.batchFiles()) != 1 {
				t.Fatalf("watermark %+v batches %v", ingest.Watermark, f.batchFiles())
			}
			if ids, _ := f.committed(t); !slices.Equal(ids, idRange(1, 2)) {
				t.Fatalf("committed rows %v", ids)
			}
		})
	}
}

// A stored batch reads back with the columns of the schema it was decoded
// with, nested ones included.
func TestSameColumnsOfAStoredBatch(t *testing.T) {
	f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
	nested := func(valueID int, doc string) *iceberg.Schema {
		return iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true, Doc: doc},
			iceberg.NestedField{ID: 2, Name: "s", Type: &iceberg.StructType{FieldList: []iceberg.NestedField{
				{ID: 3, Name: "price", Type: iceberg.MustDecimalTypeOf(18, 2)},
				{ID: 4, Name: "at", Type: iceberg.PrimitiveTypes.TimestampTz, Required: true}}}},
			iceberg.NestedField{ID: 5, Name: "tags", Type: &iceberg.ListType{ElementID: 6, Element: iceberg.PrimitiveTypes.String, ElementRequired: true}},
			iceberg.NestedField{ID: 7, Name: "m", Type: &iceberg.MapType{KeyID: 8, KeyType: iceberg.PrimitiveTypes.String, ValueID: valueID, ValueType: iceberg.PrimitiveTypes.UUID}},
			iceberg.NestedField{ID: 10, Name: "code", Type: iceberg.MustFixedTypeOf(4)},
		)
	}
	columns := func(schema *iceberg.Schema) []arrow.Field {
		v, err := rowingest.NewValidator(schema)
		if err != nil {
			t.Fatal(err)
		}
		return v.ArrowSchema().Fields()
	}
	ref := f.admitRow(t, nested(9, ""), nested(9, ""), `{"id":1}`)
	_, rec, err := f.in.ReadBatch(context.Background(), f.table, ref)
	if err != nil {
		t.Fatal(err)
	}
	defer rec.Release()
	got := rec.Schema().Fields()
	if !sameColumns(columns(nested(9, "")), got) || !sameColumns(columns(nested(9, "another doc")), got) {
		t.Fatalf("columns differ from those of the batch's own schema: %s", rec.Schema())
	}
	if sameColumns(columns(nested(11, "")), got) {
		t.Fatal("another field ID inside a map is not noticed")
	}
}

// The fence is checked on the catalog entry the commit publishes to, and
// its refusal publishes nothing.
func TestRowIngestChecksTheFenceInThePublishingWrite(t *testing.T) {
	f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
	f.admit(t, 1)
	defer func(old func(s3tables.IngestState) error) { rowIngestFence = old }(rowIngestFence)
	refused := errors.New("fence closed")
	var seen []s3tables.IngestState
	rowIngestFence = func(state s3tables.IngestState) error {
		seen = append(seen, state)
		return refused
	}
	if _, err := f.run(t); !errors.Is(err, refused) {
		t.Fatalf("run behind a closed fence: %v", err)
	}
	if len(seen) == 0 || seen[0].Incarnation != f.table.Incarnation || f.ingest(t).Watermark.Sequence != 0 || len(f.snapshots(t)) != 0 {
		t.Fatalf("fence saw %+v, watermark %+v", seen, f.ingest(t).Watermark)
	}
	rowIngestFence = func(s3tables.IngestState) error { return nil }
	f.mustRun(t)
	f.requireCommitted(t, idRange(1, 1))
}
