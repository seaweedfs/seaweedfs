// Package topictabletest builds a topic's Iceberg table and log files in an
// in-memory filer, laid out the way the topic's writer and broker leave them.
package topictabletest

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	icebergcatalog "github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	Bucket    = "history"
	Namespace = "mq"
)

// FilerClient is a filer_pb.FilerClient over an in-memory filer.
type FilerClient struct{ *s3tablestest.MemFiler }

func (c FilerClient) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(c.Client)
}
func (c FilerClient) AdjustedUrl(location *filer_pb.Location) string { return location.Url }
func (c FilerClient) GetDataCenter() string                          { return "" }

// fileKeys numbers file ids across fixtures, as decoded log chunks are cached
// process-wide by file id.
var fileKeys atomic.Int64

// Filer is an in-memory filer whose volume server answers chunk reads.
type Filer struct {
	*s3tablestest.MemFiler
	mu     sync.Mutex
	chunks map[string][]byte
	// OnChunk runs before the volume server answers a read of a chunk
	OnChunk func(fileID string)
}

// StartFiler starts an in-memory filer with a table bucket and namespace.
func StartFiler(t testing.TB) *Filer {
	t.Helper()
	f := &Filer{MemFiler: s3tablestest.Start(t), chunks: map[string][]byte{}}
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fileID := strings.TrimPrefix(r.URL.Path, "/")
		f.mu.Lock()
		data, ok := f.chunks[fileID]
		hook := f.OnChunk
		f.mu.Unlock()
		if hook != nil {
			hook(fileID)
		}
		if !ok {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(data)
	}))
	t.Cleanup(volume.Close)
	f.VolumeURL = strings.TrimPrefix(volume.URL, "http://")

	admin, client := s3tables.NewManager(), s3tables.NewManagerClient(f.Client)
	admin.SetTrusted(true)
	if err := admin.Execute(t.Context(), client, "CreateTableBucket", &s3tables.CreateTableBucketRequest{Name: Bucket, Format: s3tables.FormatIceberg}, nil, ""); err != nil {
		t.Fatal(err)
	}
	if err := admin.Execute(t.Context(), client, "CreateNamespace", &s3tables.CreateNamespaceRequest{TableBucketARN: BucketARN(t), Namespace: []string{Namespace}}, nil, ""); err != nil {
		t.Fatal(err)
	}
	return f
}

// Client is f as a filer_pb.FilerClient.
func (f *Filer) FilerClient() FilerClient { return FilerClient{f.MemFiler} }

func BucketARN(t testing.TB) string {
	arn, err := s3tables.BuildBucketARN(s3tables.DefaultRegion, s3tables.DefaultAccountID, Bucket)
	if err != nil {
		t.Fatal(err)
	}
	return arn
}

func (f *Filer) create(t testing.TB, dir string, entry *filer_pb.Entry) {
	t.Helper()
	if err := filer_pb.CreateEntry(t.Context(), f.Client, &filer_pb.CreateEntryRequest{Directory: dir, Entry: entry}); err != nil {
		t.Fatal(err)
	}
}

// PutFile stores data inline at filePath.
func (f *Filer) PutFile(t testing.TB, filePath string, data []byte) {
	dir, name := util.FullPath(filePath).DirAndName()
	f.create(t, dir, &filer_pb.Entry{Name: name, Content: data, Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(data)), Mtime: time.Now().Unix()}})
}

// PutChunked stores data at filePath as one chunk the volume server answers,
// as a file too large to keep inline is.
func (f *Filer) PutChunked(t testing.TB, filePath string, data []byte) {
	t.Helper()
	f.mu.Lock()
	fileID := fmt.Sprintf("7,%x01020304", fileKeys.Add(1))
	f.chunks[fileID] = data
	f.mu.Unlock()
	dir, name := util.FullPath(filePath).DirAndName()
	f.create(t, dir, &filer_pb.Entry{
		Name:       name,
		Chunks:     []*filer_pb.FileChunk{{FileId: fileID, Size: uint64(len(data)), ModifiedTsNs: time.Now().UnixNano()}},
		Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(data)), Mtime: time.Now().Unix()},
	})
}

// PutTopicConf stores conf as t's topic.conf.
func (f *Filer) PutTopicConf(t testing.TB, tp topic.Topic, conf *mq_pb.ConfigureTopicResponse) {
	t.Helper()
	var buf bytes.Buffer
	if err := filer.ProtoToText(&buf, conf); err != nil {
		t.Fatal(err)
	}
	f.PutFile(t, tp.Dir()+"/"+filer.TopicConfFile, buf.Bytes())
}

// PutLogFile stores entries as one flushed log file of partition p, its
// offsets and times recorded the way the broker records them, and returns its name.
func (f *Filer) PutLogFile(t testing.TB, tp topic.Topic, p topic.Partition, entries ...*filer_pb.LogEntry) string {
	t.Helper()
	data, extended := EncodeLogFile(t, entries...)
	f.mu.Lock()
	fileID := fmt.Sprintf("7,%x01020304", fileKeys.Add(1))
	f.chunks[fileID] = data
	f.mu.Unlock()
	name := topic.LogFileName(time.Unix(0, entries[0].TsNs), entries[0].Offset)
	f.create(t, topic.PartitionDir(tp, p), &filer_pb.Entry{
		Name:       name,
		Chunks:     []*filer_pb.FileChunk{{FileId: fileID, Size: uint64(len(data)), ModifiedTsNs: time.Now().UnixNano()}},
		Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(data)), Mtime: time.Now().Unix(), Crtime: time.Now().Unix()},
		Extended:   extended,
	})
	return name
}

// EncodeLogFile is entries as a flushed log file's bytes and the attributes
// the broker records on it.
func EncodeLogFile(t testing.TB, entries ...*filer_pb.LogEntry) ([]byte, map[string][]byte) {
	t.Helper()
	var buf bytes.Buffer
	for _, entry := range entries {
		b, err := entry.MarshalVT()
		if err != nil {
			t.Fatal(err)
		}
		buf.Write(binary.BigEndian.AppendUint32(nil, uint32(len(b))))
		buf.Write(b)
	}
	first, last := entries[0], entries[len(entries)-1]
	return buf.Bytes(), map[string][]byte{
		mq.ExtendedAttrOffsetMin:    binary.BigEndian.AppendUint64(nil, uint64(first.Offset)),
		mq.ExtendedAttrOffsetMax:    binary.BigEndian.AppendUint64(nil, uint64(last.Offset)),
		mq.ExtendedAttrTimestampMin: binary.BigEndian.AppendUint64(nil, uint64(first.TsNs)),
		mq.ExtendedAttrTimestampMax: binary.BigEndian.AppendUint64(nil, uint64(last.TsNs)),
	}
}

// Table is topic tp's table, created the way ConfigureTopic creates it.
type Table struct {
	Filer   *Filer
	Topic   topic.Topic
	Ref     *mq_pb.TopicTable
	Catalog *icebergcatalog.Server
	admin   *s3tables.Manager
	client  *s3tables.ManagerClient
	nextID  int64
	// a topic without a record type keeps each message whole in _value
	schemaless bool
}

// NewTable creates tp's table, named after the topic, for record type recordType.
func NewTable(t testing.TB, f *Filer, tp topic.Topic, recordType *schema_pb.RecordType) *Table {
	t.Helper()
	tb := &Table{Filer: f, Topic: tp, admin: s3tables.NewManager(), client: s3tables.NewManagerClient(f.Client), schemaless: recordType == nil}
	tb.admin.SetTrusted(true)
	tb.Catalog = icebergcatalog.NewServer(f.FilerClient(), nil)
	schema, err := topictable.Schema(recordType)
	if err != nil {
		t.Fatal(err)
	}
	spec, err := topictable.PartitionSpec(schema)
	if err != nil {
		t.Fatal(err)
	}
	order, err := topictable.SortOrder(schema)
	if err != nil {
		t.Fatal(err)
	}
	_, meta, err := tb.Catalog.CreateTable(t.Context(), Bucket, []string{Namespace}, icebergcatalog.CreateTableRequest{
		Name:          tp.Name,
		Schema:        schema,
		PartitionSpec: &iceberg.UnboundPartitionSpec{PartitionSpec: spec},
		WriteOrder:    &table.UnboundSortOrder{SortOrder: order},
		Properties:    iceberg.Properties{topictable.TopicProperty: topictable.TopicPropertyValue(tp)},
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	tb.Ref = &mq_pb.TopicTable{TableBucketArn: BucketARN(t), Namespace: Namespace, Name: tp.Name, TableUuid: meta.TableUUID().String()}
	return tb
}

// Load is the table's current metadata location and metadata.
func (tb *Table) Load(t testing.TB) (string, table.Metadata) {
	t.Helper()
	location, meta, err := tb.Catalog.LoadTable(t.Context(), Bucket, []string{Namespace}, tb.Topic.Name, "")
	if err != nil {
		t.Fatal(err)
	}
	return location, meta
}

// File is one data file: a partition's contiguous run of entries, all of one day.
type File struct {
	Partition string
	Entries   []*filer_pb.LogEntry
	// the manifest records no column bounds for it, as some writers leave
	NoBounds bool
}

// Append commits a snapshot adding files, as the topic's writer does, with
// marks as its offset map. A snapshot at commitTime is stamped then.
func (tb *Table) Append(t testing.TB, marks map[string]int64, files ...File) {
	tb.AppendAt(t, time.Now(), marks, files...)
}

// AppendAt is Append stamping the snapshot commitTime.
func (tb *Table) AppendAt(t testing.TB, commitTime time.Time, marks map[string]int64, files ...File) {
	t.Helper()
	_, meta := tb.Load(t)
	schema, spec := meta.CurrentSchema(), meta.PartitionSpec()
	tableDir := path.Join(s3tables.TablesPath, strings.TrimPrefix(meta.Location(), "s3://"))
	offsetField, _ := schema.FindFieldByName(topictable.OffsetColumn)
	tsField, _ := schema.FindFieldByName(topictable.TsNsColumn)

	tb.nextID++
	snapshotID := tb.nextID
	var entries []iceberg.ManifestEntry
	for _, file := range files {
		rows, err := topictable.NewRows(schema, tb.schemaless)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range file.Entries {
			if err := rows.Append(file.Partition, entry); err != nil {
				t.Fatal(err)
			}
		}
		data, err := rows.WriteParquet()
		rows.Release()
		if err != nil {
			t.Fatal(err)
		}
		first, last := file.Entries[0], file.Entries[len(file.Entries)-1]
		minTs, maxTs := first.TsNs, first.TsNs
		for _, entry := range file.Entries {
			minTs, maxTs = min(minTs, entry.TsNs), max(maxTs, entry.TsNs)
		}
		name := fmt.Sprintf("%d-%d-%s.parquet", first.Offset, last.Offset, uuid.NewString())
		relative := path.Join("data", file.Partition, name)
		tb.Filer.PutFile(t, path.Join(tableDir, relative), data)
		day := int32(time.Unix(0, first.TsNs).UTC().Unix() / 86400)
		builder, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData, meta.Location()+"/"+relative, iceberg.ParquetFile,
			map[int]any{iceberg.PartitionDataIDStart: file.Partition, iceberg.PartitionDataIDStart + 1: day}, nil, nil, int64(len(file.Entries)), int64(len(data)))
		if err != nil {
			t.Fatal(err)
		}
		if !file.NoBounds {
			builder.LowerBoundValues(map[int][]byte{offsetField.ID: long(first.Offset), tsField.ID: long(minTs)})
			builder.UpperBoundValues(map[int][]byte{offsetField.ID: long(last.Offset), tsField.ID: long(maxTs)})
		}
		entries = append(entries, iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, nil, nil, builder.Build()))
	}

	var manifests []iceberg.ManifestFile
	parent := meta.CurrentSnapshot()
	if parent != nil {
		listPath := path.Join(tableDir, strings.TrimPrefix(parent.ManifestList, meta.Location()+"/"))
		list, err := s3tables.ReadManifestList(tb.Filer.Get(path.Dir(listPath), path.Base(listPath)).Content)
		if err != nil {
			t.Fatal(err)
		}
		manifests = list
	}
	if len(entries) > 0 {
		name := fmt.Sprintf("metadata/m-%d.avro", snapshotID)
		var buf bytes.Buffer
		manifest, err := iceberg.WriteManifest(meta.Location()+"/"+name, &buf, meta.FormatVersion(), spec, schema, snapshotID, entries)
		if err != nil {
			t.Fatal(err)
		}
		tb.Filer.PutFile(t, path.Join(tableDir, name), buf.Bytes())
		manifests = append([]iceberg.ManifestFile{manifest}, manifests...)
	}
	sequence := meta.LastSequenceNumber() + 1
	var parentID *int64
	if parent != nil {
		parentID = &parent.SnapshotID
	}
	listName := fmt.Sprintf("metadata/snap-%d.avro", snapshotID)
	var list bytes.Buffer
	if err := iceberg.WriteManifestList(meta.FormatVersion(), &list, snapshotID, parentID, &sequence, 0, manifests); err != nil {
		t.Fatal(err)
	}
	tb.Filer.PutFile(t, path.Join(tableDir, listName), list.Bytes())

	encoded, _ := json.Marshal(marks)
	schemaID := schema.ID
	tb.commit(t, func(builder *table.MetadataBuilder) error {
		snapshot := &table.Snapshot{
			SnapshotID: snapshotID, ParentSnapshotID: parentID, SequenceNumber: sequence,
			TimestampMs: commitTime.UnixMilli(), ManifestList: meta.Location() + "/" + listName,
			Summary:  &table.Summary{Operation: table.OpAppend, Properties: map[string]string{topictable.OffsetsProperty: string(encoded)}},
			SchemaID: &schemaID,
		}
		if err := builder.AddSnapshot(snapshot); err != nil {
			return err
		}
		return builder.SetSnapshotRef(table.MainBranch, snapshotID, table.BranchRef)
	})
}

// RollBack points the table back at the n-th snapshot it was given, counting
// from 1, as a table owner rolling back does.
func (tb *Table) RollBack(t testing.TB, n int64) {
	t.Helper()
	tb.commit(t, func(builder *table.MetadataBuilder) error {
		return builder.SetSnapshotRef(table.MainBranch, n, table.BranchRef)
	})
}

func long(v int64) []byte { return binary.LittleEndian.AppendUint64(nil, uint64(v)) }

func (tb *Table) commit(t testing.TB, edit func(*table.MetadataBuilder) error) {
	t.Helper()
	location, meta := tb.Load(t)
	builder, err := table.MetadataBuilderFromBase(meta, location)
	if err != nil {
		t.Fatal(err)
	}
	if err := edit(builder); err != nil {
		t.Fatal(err)
	}
	updated, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	full, err := json.Marshal(updated)
	if err != nil {
		t.Fatal(err)
	}
	var record s3tables.GetTableResponse
	if err := tb.admin.Execute(t.Context(), tb.client, "GetTable", &s3tables.GetTableRequest{TableBucketARN: BucketARN(t), Namespace: []string{Namespace}, Name: tb.Topic.Name}, &record, ""); err != nil {
		t.Fatal(err)
	}
	if err := tb.admin.Execute(t.Context(), tb.client, "UpdateTable", &s3tables.UpdateTableRequest{
		TableBucketARN: BucketARN(t), Namespace: []string{Namespace}, Name: tb.Topic.Name,
		VersionToken: record.VersionToken, Metadata: &s3tables.TableMetadata{FullMetadata: full},
	}, nil, ""); err != nil {
		t.Fatal(err)
	}
}

// TrackByLocation stores the table's current metadata as a chunk-backed file
// and leaves its catalog record holding that location alone, as a table
// whose metadata outgrew a request is tracked.
func (tb *Table) TrackByLocation(t testing.TB) {
	t.Helper()
	_, meta := tb.Load(t)
	full, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("%05d-%s.metadata.json", tb.nextID+100, uuid.NewString())
	tb.Filer.PutChunked(t, path.Join(s3tables.TablesPath, strings.TrimPrefix(meta.Location(), "s3://"), "metadata", name), full)
	var record s3tables.GetTableResponse
	if err := tb.admin.Execute(t.Context(), tb.client, "GetTable", &s3tables.GetTableRequest{TableBucketARN: BucketARN(t), Namespace: []string{Namespace}, Name: tb.Topic.Name}, &record, ""); err != nil {
		t.Fatal(err)
	}
	if err := tb.admin.Execute(t.Context(), tb.client, "UpdateTable", &s3tables.UpdateTableRequest{
		TableBucketARN: BucketARN(t), Namespace: []string{Namespace}, Name: tb.Topic.Name, VersionToken: record.VersionToken,
		MetadataLocation: meta.Location() + "/metadata/" + name, ClearFullMetadata: true,
	}, nil, ""); err != nil {
		t.Fatal(err)
	}
}
