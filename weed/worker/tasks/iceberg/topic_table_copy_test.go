package iceberg

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"path"
	"regexp"
	"slices"
	"sort"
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
	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// topicTableFiler serves log file chunks from a fake volume server, as the
// real filer's volume lookup does, and holds distributed locks.
type topicTableFiler struct {
	*fakeFilerServer
	volumeHost string
	locks      *lock_manager.LockManager
}

func (f *topicTableFiler) DistributedLock(_ context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	resp := &filer_pb.LockResponse{}
	var err error
	expiresAtNs := time.Now().Add(time.Duration(req.SecondsToLock) * time.Second).UnixNano()
	resp.LockOwner, resp.RenewToken, resp.Generation, _, _, err = f.locks.Lock(req.Name, expiresAtNs, req.RenewToken, req.Owner)
	if err != nil {
		resp.Error = err.Error()
	}
	return resp, nil
}

func (f *topicTableFiler) DistributedUnlock(_ context.Context, req *filer_pb.UnlockRequest) (*filer_pb.UnlockResponse, error) {
	if _, err := f.locks.Unlock(req.Name, req.RenewToken); err != nil {
		return &filer_pb.UnlockResponse{Error: err.Error()}, nil
	}
	return &filer_pb.UnlockResponse{}, nil
}

func (f *topicTableFiler) LookupVolume(_ context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	out := &filer_pb.LookupVolumeResponse{LocationsMap: map[string]*filer_pb.Locations{}}
	for _, vid := range req.VolumeIds {
		out.LocationsMap[vid] = &filer_pb.Locations{Locations: []*filer_pb.Location{{Url: f.volumeHost, PublicUrl: f.volumeHost}}}
	}
	return out, nil
}

type topicTableFixture struct {
	h       *Handler
	fs      *fakeFilerServer
	address *net.TCPAddr
	client  filer_pb.SeaweedFilerClient
	volume  *fakeVolumeServer
	topic   topic.Topic
	table   *mq_pb.TopicTable
	setup   tableSetup

	mu      sync.Mutex
	nextFid int
}

var (
	gen1 = time.Date(2026, 11, 30, 8, 0, 0, 0, time.UTC).UnixNano()
	gen2 = time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC).UnixNano()
)

func partitionOf(generation int64, start, stop int32) topic.Partition {
	return topic.Partition{RangeStart: start, RangeStop: stop, RingSize: topic.PartitionCount, UnixTimeNs: generation}
}

func newTopicTableFixture(t *testing.T, recordType *schema_pb.RecordType) *topicTableFixture {
	t.Helper()
	// decoded log chunks are cached by file id, which each fixture numbers from 1
	filer.ResetLogCacheForTesting()
	volume := startFakeVolumeServer(t)
	srv := &topicTableFiler{fakeFilerServer: newFakeFilerServer(), volumeHost: volume.hostPort(t), locks: lock_manager.NewLockManager()}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, srv)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.GracefulStop)
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })

	f := &topicTableFixture{
		h: &Handler{}, fs: srv.fakeFilerServer, client: filer_pb.NewSeaweedFilerClient(conn), volume: volume, address: listener.Addr().(*net.TCPAddr),
		topic: topic.NewTopic("ns", "events"),
		table: &mq_pb.TopicTable{TableBucketArn: "arn:aws:s3tables:us-east-1:000000000000:bucket/lake", Namespace: "mq", Name: "events"},
	}
	schema, err := topictable.Schema(recordType)
	if err != nil {
		t.Fatal(err)
	}
	spec, err := topictable.PartitionSpec(schema)
	if err != nil {
		t.Fatal(err)
	}
	f.setup = tableSetup{BucketName: "lake", Namespace: "mq", TableName: "events", Schema: schema, Spec: &spec,
		Properties: iceberg.Properties{topictable.TopicProperty: topictable.TopicPropertyValue(f.topic)}}
	meta := populateTable(t, f.fs, f.setup)
	// the broker records the table's UUID in topic.conf; the job names the table only
	recorded := proto.Clone(f.table).(*mq_pb.TopicTable)
	recorded.TableUuid = meta.TableUUID().String()
	f.writeConf(t, recordType, recorded)
	return f
}

func (f *topicTableFixture) putDirs(dir string) {
	for dir != "/" {
		parent, name := path.Dir(dir), path.Base(dir)
		if f.fs.getEntry(parent, name) == nil {
			f.fs.putEntry(parent, name, &filer_pb.Entry{Name: name, IsDirectory: true})
		}
		dir = parent
	}
}

func (f *topicTableFixture) writeConf(t *testing.T, recordType *schema_pb.RecordType, tt *mq_pb.TopicTable) {
	t.Helper()
	var buf bytes.Buffer
	if err := filer.ProtoToText(&buf, &mq_pb.ConfigureTopicResponse{MessageRecordType: recordType, Table: tt}); err != nil {
		t.Fatal(err)
	}
	f.putDirs(f.topic.Dir())
	f.fs.putEntry(f.topic.Dir(), filer.TopicConfFile, &filer_pb.Entry{Name: filer.TopicConfFile, Content: buf.Bytes()})
}

// writeLog flushes entries as one log file of p, the way the broker does.
func (f *topicTableFixture) writeLog(t *testing.T, p topic.Partition, crtime time.Time, entries ...*filer_pb.LogEntry) string {
	t.Helper()
	var data []byte
	minTs, maxTs := entries[0].TsNs, entries[0].TsNs
	for _, entry := range entries {
		raw, err := proto.Marshal(entry)
		if err != nil {
			t.Fatal(err)
		}
		data = binary.BigEndian.AppendUint32(data, uint32(len(raw)))
		data = append(data, raw...)
		minTs, maxTs = min(minTs, entry.TsNs), max(maxTs, entry.TsNs)
	}
	f.mu.Lock()
	f.nextFid++
	fid := fmt.Sprintf("3,%08x", f.nextFid)
	f.mu.Unlock()
	f.volume.put(fid, data)
	dir := topic.PartitionDir(f.topic, p)
	f.putDirs(dir)
	name := topic.LogFileName(time.Unix(0, minTs), entries[0].Offset)
	f.fs.putEntry(dir, name, &filer_pb.Entry{
		Name:       name,
		Chunks:     []*filer_pb.FileChunk{{FileId: fid, Size: uint64(len(data)), ModifiedTsNs: crtime.UnixNano()}},
		Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(data)), Crtime: crtime.Unix(), Mtime: crtime.Unix()},
		Extended: map[string][]byte{
			mq.ExtendedAttrTimestampMin: binary.BigEndian.AppendUint64(nil, uint64(minTs)),
			mq.ExtendedAttrTimestampMax: binary.BigEndian.AppendUint64(nil, uint64(maxTs)),
			mq.ExtendedAttrOffsetMin:    binary.BigEndian.AppendUint64(nil, uint64(entries[0].Offset)),
			mq.ExtendedAttrOffsetMax:    binary.BigEndian.AppendUint64(nil, uint64(entries[len(entries)-1].Offset)),
		},
	})
	return name
}

func (f *topicTableFixture) fence(p topic.Partition, sealed bool) {
	extended := map[string][]byte{mq.ExtendedAttrFenceWriter: []byte("broker:17777"), mq.ExtendedAttrFenceEpoch: []byte("1")}
	if sealed {
		extended[mq.ExtendedAttrFenceSealed] = []byte("true")
	}
	f.fs.putEntry(topic.PartitionDir(f.topic, p), topic.PartitionFenceName, &filer_pb.Entry{Name: topic.PartitionFenceName, Extended: extended})
}

func (f *topicTableFixture) copy(t *testing.T) *topicTableResult {
	t.Helper()
	result, err := f.h.copyTopicTable(context.Background(), f.client, f.topic, f.table, nil)
	if err != nil {
		t.Fatalf("copy: %v", err)
	}
	return result
}

func (f *topicTableFixture) metadata(t *testing.T) table.Metadata {
	t.Helper()
	state, err := loadCurrentMetadata(context.Background(), f.client, f.setup.BucketName, f.setup.tablePath())
	if err != nil {
		t.Fatal(err)
	}
	return state.Metadata
}

// dataFiles lists the current snapshot's data files.
func (f *topicTableFixture) dataFiles(t *testing.T) []iceberg.DataFile {
	t.Helper()
	meta := f.metadata(t)
	snapshot := meta.CurrentSnapshot()
	if snapshot == nil {
		return nil
	}
	ctx := context.Background()
	list, err := loadFileByIcebergPath(ctx, f.client, f.setup.BucketName, f.setup.dataPath(), snapshot.ManifestList)
	if err != nil {
		t.Fatal(err)
	}
	manifests, err := s3tables.ReadManifestList(list)
	if err != nil {
		t.Fatal(err)
	}
	var files []iceberg.DataFile
	for _, mf := range manifests {
		data, err := loadFileByIcebergPath(ctx, f.client, f.setup.BucketName, f.setup.dataPath(), mf.FilePath())
		if err != nil {
			t.Fatal(err)
		}
		entries, err := s3tables.ReadManifest(mf, data, true, specByID(meta), meta.CurrentSchema())
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			files = append(files, entry.DataFile())
		}
	}
	sort.Slice(files, func(i, j int) bool { return files[i].FilePath() < files[j].FilePath() })
	return files
}

type tableRow struct {
	partition string
	offset    int64
	tsNs      int64
	key       string
	value     []byte
	keyNull   bool
	valueNull bool
}

// rows reads back every row the table holds, in data file order.
func (f *topicTableFixture) rows(t *testing.T, df iceberg.DataFile) []tableRow {
	t.Helper()
	data, err := loadFileByIcebergPath(context.Background(), f.client, f.setup.BucketName, f.setup.dataPath(), df.FilePath())
	if err != nil {
		t.Fatal(err)
	}
	reader, err := file.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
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
	col := func(name string) arrow.Array {
		return tbl.Column(tbl.Schema().FieldIndices(name)[0]).Data().Chunk(0)
	}
	partitions, offsets, ts, keys := col(topictable.PartitionColumn).(*array.String), col(topictable.OffsetColumn).(*array.Int64), col(topictable.TsNsColumn).(*array.Int64), col(topictable.KeyColumn).(*array.Binary)
	var values *array.Binary
	if indices := tbl.Schema().FieldIndices(topictable.ValueColumn); len(indices) == 1 {
		values = col(topictable.ValueColumn).(*array.Binary)
	}
	var out []tableRow
	for i := 0; i < int(tbl.NumRows()); i++ {
		row := tableRow{partition: partitions.Value(i), offset: offsets.Value(i), tsNs: ts.Value(i), key: string(keys.Value(i)), keyNull: keys.IsNull(i)}
		if values != nil {
			row.value, row.valueNull = values.Value(i), values.IsNull(i)
		}
		out = append(out, row)
	}
	return out
}

func (f *topicTableFixture) allRows(t *testing.T) []tableRow {
	var out []tableRow
	for _, df := range f.dataFiles(t) {
		out = append(out, f.rows(t, df)...)
	}
	return out
}

func (f *topicTableFixture) committedOffsets(t *testing.T) map[string]int64 {
	t.Helper()
	offsets, err := topictable.CommittedOffsets(f.metadata(t))
	if err != nil {
		t.Fatal(err)
	}
	return offsets
}

// assertEachOffsetOnce checks the table holds every offset of want once and nothing else.
func assertEachOffsetOnce(t *testing.T, rows []tableRow, want map[string][]int64) {
	t.Helper()
	got := map[string][]int64{}
	for _, row := range rows {
		got[row.partition] = append(got[row.partition], row.offset)
	}
	for name := range got {
		slices.Sort(got[name])
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("table offsets %v, want %v", got, want)
	}
}

func rawEntry(offset int64, ts time.Time, value string) *filer_pb.LogEntry {
	return &filer_pb.LogEntry{Offset: offset, TsNs: ts.UnixNano(), Key: []byte(fmt.Sprintf("k%d", offset)), Data: []byte(value)}
}

func offsetsFrom(from, to int64) []int64 {
	var out []int64
	for o := from; o < to; o++ {
		out = append(out, o)
	}
	return out
}

func entries(from, to int64, ts time.Time) []*filer_pb.LogEntry {
	var out []*filer_pb.LogEntry
	for o := from; o < to; o++ {
		out = append(out, rawEntry(o, ts.Add(time.Duration(o)*time.Millisecond), fmt.Sprintf("v%d", o)))
	}
	return out
}

var dataFileName = regexp.MustCompile(`/data/(v[0-9-]+/[0-9]{4}-[0-9]{4})/([0-9]+)-([0-9]+)-[0-9a-f-]{36}\.parquet$`)

func TestTopicTableCopiesASchemalessTopicsSealedLogs(t *testing.T) {
	f := newTopicTableFixture(t, nil)
	p := partitionOf(gen2, 0, 4096)
	name := topictable.PartitionName(f.topic, p)
	ts := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	f.fence(p, false)
	f.writeLog(t, p, ts, entries(0, 5, ts)...)
	// offset 5 is a control entry: no data
	f.writeLog(t, p, ts, append(entries(5, 8, ts), &filer_pb.LogEntry{Offset: 8, TsNs: ts.UnixNano()})...)
	f.writeLog(t, p, ts, entries(9, 12, ts)...) // the leader's newest file

	result := f.copy(t)
	if !result.committed || result.rows != 8 {
		t.Fatalf("result %+v, want 8 rows committed", result)
	}
	if got := f.committedOffsets(t); got[name] != 9 || len(got) != 1 {
		t.Fatalf("offsets %v, want %s at 9", got, name)
	}
	rows := f.allRows(t)
	assertEachOffsetOnce(t, rows, map[string][]int64{name: offsetsFrom(0, 8)})
	for _, row := range rows {
		want := ts.Add(time.Duration(row.offset) * time.Millisecond).UnixNano()
		if row.tsNs != want || row.key != fmt.Sprintf("k%d", row.offset) || string(row.value) != fmt.Sprintf("v%d", row.offset) {
			t.Fatalf("row %+v: want ts %d, its key and its raw value", row, want)
		}
	}
	files := f.dataFiles(t)
	if len(files) != 1 {
		t.Fatalf("%d data files, want one for one partition and day", len(files))
	}
	m := dataFileName.FindStringSubmatch(files[0].FilePath())
	if m == nil || m[1] != name || m[2] != "0" || m[3] != "7" {
		t.Fatalf("data file %s, want data/%s/0-7-<uuid>.parquet", files[0].FilePath(), name)
	}
	if files[0].Partition()[iceberg.PartitionDataIDStart] != name {
		t.Fatalf("partition value %v", files[0].Partition())
	}
	meta := f.metadata(t)
	offsetField, _ := meta.CurrentSchema().FindFieldByName(topictable.OffsetColumn)
	lower, upper := files[0].LowerBoundValues()[offsetField.ID], files[0].UpperBoundValues()[offsetField.ID]
	if binary.LittleEndian.Uint64(lower) != 0 || binary.LittleEndian.Uint64(upper) != 7 {
		t.Fatalf("_offset bounds %x..%x, want 0..7", lower, upper)
	}
	summary := meta.CurrentSnapshot().Summary
	if summary.Operation != table.OpAppend || summary.Properties["added-records"] != "8" || summary.Properties["total-records"] != "8" {
		t.Fatalf("summary %v", summary)
	}

	// nothing new sealed: no new snapshot
	if result := f.copy(t); result.committed {
		t.Fatalf("rerun committed %+v", result)
	}

	// the next window lands, so the file the leader had is sealed now
	f.writeLog(t, p, ts, entries(12, 14, ts)...)
	if result := f.copy(t); !result.committed || result.rows != 3 {
		t.Fatalf("second copy %+v, want offsets 9-11", result)
	}
	if got := f.committedOffsets(t); got[name] != 12 {
		t.Fatalf("offsets %v after the second copy", got)
	}
	assertEachOffsetOnce(t, f.allRows(t), map[string][]int64{name: append(offsetsFrom(0, 8), offsetsFrom(9, 12)...)})
	if got := len(f.metadata(t).Snapshots()); got != 2 {
		t.Fatalf("%d snapshots, want 2", got)
	}
}

// The table is the topic's only copy once logs go, so only the broker's
// close markers stay out of it: keyless messages and messages without a
// value are data.
func TestTopicTableKeepsEveryMessageButControlMarkers(t *testing.T) {
	f := newTopicTableFixture(t, nil)
	p := partitionOf(gen2, 0, 4096)
	name := topictable.PartitionName(f.topic, p)
	ts := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC).UnixNano()
	f.writeLog(t, p, time.Unix(0, ts),
		&filer_pb.LogEntry{Offset: 0, TsNs: ts, Key: []byte("k0"), Data: []byte("v0")},
		&filer_pb.LogEntry{Offset: 1, TsNs: ts, Key: []byte{}, Data: []byte("v1")},
		&filer_pb.LogEntry{Offset: 2, TsNs: ts, Data: []byte("v2")},
		&filer_pb.LogEntry{Offset: 3, TsNs: ts, Key: []byte("k3")},
		&filer_pb.LogEntry{Offset: 4, TsNs: ts}, // a publisher's close marker
		&filer_pb.LogEntry{Offset: 5, TsNs: ts, Key: []byte("k5"), Data: []byte("v5")},
		&filer_pb.LogEntry{Offset: 6, TsNs: ts}, // a marker ending the sealed range
	)
	f.writeLog(t, p, time.Unix(0, ts), rawEntry(7, time.Unix(0, ts), "v7"))

	if result := f.copy(t); !result.committed || result.rows != 5 {
		t.Fatalf("result %+v, want 5 rows", result)
	}
	rows := f.allRows(t)
	assertEachOffsetOnce(t, rows, map[string][]int64{name: {0, 1, 2, 3, 5}})
	byOffset := map[int64]tableRow{}
	for _, row := range rows {
		byOffset[row.offset] = row
	}
	if byOffset[0].keyNull || byOffset[0].key != "k0" || string(byOffset[0].value) != "v0" {
		t.Fatalf("keyed message %+v", byOffset[0])
	}
	for _, offset := range []int64{1, 2} {
		if row := byOffset[offset]; !row.keyNull || string(row.value) != fmt.Sprintf("v%d", offset) {
			t.Fatalf("keyless message at %d: %+v, want a null _key and its value", offset, row)
		}
	}
	if row := byOffset[3]; row.key != "k3" || row.valueNull || len(row.value) != 0 {
		t.Fatalf("message without a value: %+v, want its key and an empty _value", row)
	}
	// the markers' offsets are below the map's: the table claims them as holding no message
	if got := f.committedOffsets(t); got[name] != 7 {
		t.Fatalf("offsets %v, want %s past the trailing marker at 7", got, name)
	}
	f.writeLog(t, p, time.Unix(0, ts), rawEntry(8, time.Unix(0, ts), "v8"))
	f.copy(t)
	assertEachOffsetOnce(t, f.allRows(t), map[string][]int64{name: {0, 1, 2, 3, 5, 7}})
}

func TestTopicTableCopiesASchematizedTopicsRecords(t *testing.T) {
	recordType := &schema_pb.RecordType{Fields: []*schema_pb.Field{
		{Name: "user", Type: &schema_pb.Type{Kind: &schema_pb.Type_ScalarType{ScalarType: schema_pb.ScalarType_STRING}}, IsRequired: true},
		{Name: "amount", Type: &schema_pb.Type{Kind: &schema_pb.Type_ScalarType{ScalarType: schema_pb.ScalarType_INT64}}},
	}}
	f := newTopicTableFixture(t, recordType)
	p := partitionOf(gen2, 0, 4096)
	ts := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	record := func(offset int64, user string, amount int64) *filer_pb.LogEntry {
		data, _ := proto.Marshal(&schema_pb.RecordValue{Fields: map[string]*schema_pb.Value{
			"user":   {Kind: &schema_pb.Value_StringValue{StringValue: user}},
			"amount": {Kind: &schema_pb.Value_Int64Value{Int64Value: amount}},
		}})
		return &filer_pb.LogEntry{Offset: offset, TsNs: ts.UnixNano() + offset, Key: []byte(user), Data: data}
	}
	f.writeLog(t, p, ts, record(0, "ann", 10), record(1, "bob", 20))
	f.writeLog(t, p, ts, record(2, "cy", 30))

	if result := f.copy(t); !result.committed || result.rows != 2 {
		t.Fatalf("result %+v", result)
	}
	files := f.dataFiles(t)
	data, err := loadFileByIcebergPath(context.Background(), f.client, f.setup.BucketName, f.setup.dataPath(), files[0].FilePath())
	if err != nil {
		t.Fatal(err)
	}
	reader, _ := file.NewParquetReader(bytes.NewReader(data))
	fileReader, _ := pqarrow.NewFileReader(reader, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	tbl, err := fileReader.ReadTable(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Release()
	users := tbl.Column(tbl.Schema().FieldIndices("user")[0]).Data().Chunk(0).(*array.String)
	amounts := tbl.Column(tbl.Schema().FieldIndices("amount")[0]).Data().Chunk(0).(*array.Int64)
	if users.Value(0) != "ann" || users.Value(1) != "bob" || amounts.Value(1) != 20 {
		t.Fatalf("record columns %v %v", users, amounts)
	}
	userField, _ := f.metadata(t).CurrentSchema().FindFieldByName("user")
	if got, _ := tbl.Schema().Field(tbl.Schema().FieldIndices("user")[0]).Metadata.GetValue("PARQUET:field_id"); got != fmt.Sprint(userField.ID) {
		t.Fatalf("user column field id %q, want %d", got, userField.ID)
	}
}

// A schematized topic's tombstone, a value that is not its record and a
// record missing a required field are copied like any message: the run does
// not stop on them, since the table is the topic's only copy once logs go.
func TestTopicTableCopiesWhatTheRecordTypeCannotHold(t *testing.T) {
	recordType := &schema_pb.RecordType{Fields: []*schema_pb.Field{
		{Name: "user", Type: &schema_pb.Type{Kind: &schema_pb.Type_ScalarType{ScalarType: schema_pb.ScalarType_STRING}}, IsRequired: true},
		{Name: "amount", Type: &schema_pb.Type{Kind: &schema_pb.Type_ScalarType{ScalarType: schema_pb.ScalarType_INT64}}},
	}}
	f := newTopicTableFixture(t, recordType)
	p := partitionOf(gen2, 0, 4096)
	name := topictable.PartitionName(f.topic, p)
	ts := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	record := func(offset int64, fields map[string]*schema_pb.Value) *filer_pb.LogEntry {
		data, _ := proto.Marshal(&schema_pb.RecordValue{Fields: fields})
		return &filer_pb.LogEntry{Offset: offset, TsNs: ts.UnixNano(), Key: []byte(fmt.Sprintf("k%d", offset)), Data: data}
	}
	f.writeLog(t, p, ts,
		record(0, map[string]*schema_pb.Value{"user": {Kind: &schema_pb.Value_StringValue{StringValue: "ann"}}}),
		&filer_pb.LogEntry{Offset: 1, TsNs: ts.UnixNano(), Key: []byte("k1")}, // a tombstone
		&filer_pb.LogEntry{Offset: 2, TsNs: ts.UnixNano(), Key: []byte("k2"), Data: []byte(`{"user":"bob"}`)},
		record(3, map[string]*schema_pb.Value{"amount": {Kind: &schema_pb.Value_Int64Value{Int64Value: 30}}}),
	)
	f.writeLog(t, p, ts, record(4, map[string]*schema_pb.Value{"user": {Kind: &schema_pb.Value_StringValue{StringValue: "cy"}}}))

	result, err := (&Handler{}).copyTopicTable(context.Background(), f.client, f.topic, f.table, nil)
	if err != nil || !result.committed || result.rows != 4 {
		t.Fatalf("copy: %+v %v, want all 4 messages", result, err)
	}
	f.copy(t)
	rows := f.allRows(t)
	assertEachOffsetOnce(t, rows, map[string][]int64{name: {0, 1, 2, 3}})
	byOffset := map[int64]tableRow{}
	for _, row := range rows {
		byOffset[row.offset] = row
	}
	for _, offset := range []int64{0, 3} {
		if !byOffset[offset].valueNull {
			t.Errorf("decoded message at %d has _value %q", offset, byOffset[offset].value)
		}
	}
	if row := byOffset[1]; row.valueNull || len(row.value) != 0 {
		t.Errorf("tombstone: %+v, want an empty _value", row)
	}
	if row := byOffset[2]; string(row.value) != `{"user":"bob"}` {
		t.Errorf("undecodable value: %+v, want its bytes in _value", row)
	}
	if got := f.committedOffsets(t); got[name] != 4 {
		t.Fatalf("offsets %v", got)
	}
}

func TestTopicTableSplitsFilesByPartitionAndDay(t *testing.T) {
	f := newTopicTableFixture(t, nil)
	a, b := partitionOf(gen2, 0, 2048), partitionOf(gen2, 2048, 4096)
	beforeMidnight := time.Date(2026, 12, 1, 23, 59, 59, 990_000_000, time.UTC)
	// 1ms apart from 23:59:59.990, offset 10 is in Dec 2, and a clock stepping back puts 12 in Dec 1 again
	var entriesA []*filer_pb.LogEntry
	for o := int64(0); o < 16; o++ {
		at := beforeMidnight.Add(time.Duration(o) * time.Millisecond)
		if o == 12 {
			at = beforeMidnight
		}
		entriesA = append(entriesA, rawEntry(o, at, "a"))
	}
	f.writeLog(t, a, beforeMidnight, entriesA...)
	f.writeLog(t, a, beforeMidnight, rawEntry(16, beforeMidnight.Add(time.Hour), "a"))
	f.writeLog(t, b, beforeMidnight, entries(0, 3, beforeMidnight)...)
	f.writeLog(t, b, beforeMidnight, rawEntry(3, beforeMidnight.Add(time.Hour), "b"))

	f.copy(t)
	nameA, nameB := topictable.PartitionName(f.topic, a), topictable.PartitionName(f.topic, b)
	type span struct {
		partition string
		day       any
		min, max  int64
	}
	var spans []span
	for _, df := range f.dataFiles(t) {
		rows := f.rows(t, df)
		days := map[int64]bool{}
		for i, row := range rows {
			if row.partition != rows[0].partition {
				t.Fatalf("file %s mixes partitions", df.FilePath())
			}
			if i > 0 && row.offset != rows[i-1].offset+1 {
				t.Fatalf("file %s is not one contiguous offset run: %v", df.FilePath(), rows)
			}
			days[time.Unix(0, row.tsNs).UTC().Truncate(24*time.Hour).Unix()] = true
		}
		if len(days) != 1 {
			t.Fatalf("file %s spans %d days", df.FilePath(), len(days))
		}
		spans = append(spans, span{rows[0].partition, df.Partition()[iceberg.PartitionDataIDStart+1], rows[0].offset, rows[len(rows)-1].offset})
	}
	sort.Slice(spans, func(i, j int) bool {
		return spans[i].partition < spans[j].partition || spans[i].partition == spans[j].partition && spans[i].min < spans[j].min
	})
	dec1 := iceberg.Date(beforeMidnight.Unix() / 86400)
	dec2 := dec1 + 1
	want := []span{{nameA, dec1, 0, 9}, {nameA, dec2, 10, 11}, {nameA, dec1, 12, 12}, {nameA, dec2, 13, 15}, {nameB, dec1, 0, 2}}
	if fmt.Sprint(spans) != fmt.Sprint(want) {
		t.Fatalf("files %v, want %v", spans, want)
	}
	if got := f.committedOffsets(t); got[nameA] != 16 || got[nameB] != 3 {
		t.Fatalf("offsets %v", got)
	}
}

func TestTopicTableCopiesASealedGenerationCompletely(t *testing.T) {
	f := newTopicTableFixture(t, nil)
	old, current := partitionOf(gen1, 0, 4096), partitionOf(gen2, 0, 4096)
	ts := time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC)
	f.writeLog(t, old, ts, entries(0, 3, ts)...)
	f.writeLog(t, old, ts, entries(3, 5, ts)...)
	f.fence(old, true)
	f.writeLog(t, current, ts, entries(0, 2, ts)...)
	f.writeLog(t, current, ts, entries(2, 4, ts)...)
	f.fence(current, false)

	f.copy(t)
	oldName, currentName := topictable.PartitionName(f.topic, old), topictable.PartitionName(f.topic, current)
	if oldName == currentName {
		t.Fatalf("generations share the partition value %s", oldName)
	}
	assertEachOffsetOnce(t, f.allRows(t), map[string][]int64{oldName: offsetsFrom(0, 5), currentName: offsetsFrom(0, 2)})
	if got := f.committedOffsets(t); got[oldName] != 5 || got[currentName] != 2 {
		t.Fatalf("offsets %v", got)
	}
}

func TestTopicTableCopiesALongHistoryInSteps(t *testing.T) {
	fileBytes, runBytes := topicTableFileBytes, topicTableRunBytes
	t.Cleanup(func() { topicTableFileBytes, topicTableRunBytes = fileBytes, runBytes })
	// every row is its own file, and a run stops after its first file
	topicTableFileBytes, topicTableRunBytes = 1, 1

	f := newTopicTableFixture(t, nil)
	a, b := partitionOf(gen2, 0, 2048), partitionOf(gen2, 2048, 4096)
	ts := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	f.writeLog(t, a, ts, entries(0, 3, ts)...)
	f.writeLog(t, a, ts, entries(3, 4, ts)...)
	f.writeLog(t, b, ts, entries(0, 2, ts)...)
	f.writeLog(t, b, ts, entries(2, 3, ts)...)
	nameA, nameB := topictable.PartitionName(f.topic, a), topictable.PartitionName(f.topic, b)

	wantOffsets := []map[string]int64{
		{nameA: 1}, {nameA: 2}, {nameA: 3}, {nameA: 3, nameB: 1}, {nameA: 3, nameB: 2},
	}
	for i, want := range wantOffsets {
		result := f.copy(t)
		if !result.committed || result.files != 1 {
			t.Fatalf("run %d: %+v, want one file committed", i, result)
		}
		if got := f.committedOffsets(t); fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("run %d: offsets %v, want %v", i, got, want)
		}
	}
	if result := f.copy(t); result.committed {
		t.Fatalf("run after the history was copied committed %+v", result)
	}
	assertEachOffsetOnce(t, f.allRows(t), map[string][]int64{nameA: offsetsFrom(0, 3), nameB: offsetsFrom(0, 2)})
}

func TestTopicTableRerunAfterACrashBeforeCommit(t *testing.T) {
	f := newTopicTableFixture(t, nil)
	p := partitionOf(gen2, 0, 4096)
	ts := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	f.writeLog(t, p, ts, entries(0, 4, ts)...)
	f.writeLog(t, p, ts, entries(4, 6, ts)...)

	// a run that wrote its data files and died before its commit
	meta := f.metadata(t)
	crashed := &topicTableWriter{h: &Handler{}, client: f.client, t: f.topic, bucket: f.setup.BucketName, dataPath: f.setup.dataPath(),
		schema: meta.CurrentSchema(), spec: meta.PartitionSpec(), schemaless: true}
	sealed, err := topictable.ReadSealed(context.Background(), f.client, f.topic, p)
	if err != nil {
		t.Fatal(err)
	}
	if n, _, err := crashed.copyPartition(context.Background(), sealed, 0); err != nil || n != 4 {
		t.Fatalf("copied %d rows: %v, want the 4 the last flush wrote", n, err)
	}
	orphan := crashed.files[0]

	f.copy(t)
	f.copy(t)
	name := topictable.PartitionName(f.topic, p)
	assertEachOffsetOnce(t, f.allRows(t), map[string][]int64{name: offsetsFrom(0, 4)})
	if f.fs.getEntry(orphan.dir, orphan.name) == nil {
		t.Fatal("the crashed run's file is gone; orphan removal is what collects it")
	}
	for _, df := range f.dataFiles(t) {
		if strings.HasSuffix(df.FilePath(), orphan.name) {
			t.Fatal("the table took the crashed run's file")
		}
	}
	if got := len(f.metadata(t).Snapshots()); got != 1 {
		t.Fatalf("%d snapshots, want 1", got)
	}
}

func TestTopicTableCommitConflicts(t *testing.T) {
	ts := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	setup := func(t *testing.T) (*topicTableFixture, topic.Partition) {
		f := newTopicTableFixture(t, nil)
		p := partitionOf(gen2, 0, 4096)
		f.writeLog(t, p, ts, entries(0, 4, ts)...)
		f.writeLog(t, p, ts, entries(4, 6, ts)...)
		return f, p
	}

	t.Run("another writer copied the same offsets", func(t *testing.T) {
		f, p := setup(t)
		var otherErr error
		f.fs.beforeUpdate = func(*fakeFilerServer, *filer_pb.UpdateEntryRequest) error {
			_, otherErr = (&Handler{}).copyTopicTable(context.Background(), f.client, f.topic, f.table, nil)
			return nil
		}
		result := f.copy(t)
		if otherErr != nil {
			t.Fatal(otherErr)
		}
		if result.committed || result.rows != 0 || result.files != 0 {
			t.Fatalf("both writers committed: %+v", result)
		}
		name := topictable.PartitionName(f.topic, p)
		assertEachOffsetOnce(t, f.allRows(t), map[string][]int64{name: offsetsFrom(0, 4)})
		// the losing run removed what it wrote: only the winner's file is left
		if got := len(f.fs.listDir(path.Join(s3tables.TablesPath, "lake", f.setup.dataPath(), "data", name))); got != 1 {
			t.Fatalf("%d data files on the filer, want only the committed one", got)
		}
	})

	t.Run("an unrelated commit landed first", func(t *testing.T) {
		f, p := setup(t)
		f.fs.beforeUpdate = func(fs *fakeFilerServer, req *filer_pb.UpdateEntryRequest) error {
			// a write that rewrote the table entry without touching its snapshots
			current := fs.getEntry(req.Directory, req.Entry.Name)
			rewritten := proto.Clone(current).(*filer_pb.Entry)
			rewritten.Extended[s3tables.ExtendedKeyMetadata] = append(rewritten.Extended[s3tables.ExtendedKeyMetadata], ' ')
			fs.putEntry(req.Directory, req.Entry.Name, rewritten)
			return nil
		}
		if result := f.copy(t); !result.committed || result.rows != 4 || result.files != 1 {
			t.Fatalf("the retry did not commit: %+v", result)
		}
		if f.fs.updateCalls != 2 {
			t.Fatalf("%d table updates, want a refused one and its retry", f.fs.updateCalls)
		}
		assertEachOffsetOnce(t, f.allRows(t), map[string][]int64{topictable.PartitionName(f.topic, p): offsetsFrom(0, 4)})
	})

	t.Run("another writer copied one of the partitions", func(t *testing.T) {
		f := newTopicTableFixture(t, nil)
		a, b := partitionOf(gen2, 0, 2048), partitionOf(gen2, 2048, 4096)
		f.writeLog(t, a, ts, entries(0, 4, ts)...)
		f.writeLog(t, a, ts, entries(4, 5, ts)...)
		f.writeLog(t, b, ts, entries(0, 3, ts)...)
		f.writeLog(t, b, ts, entries(3, 4, ts)...)
		nameA, nameB := topictable.PartitionName(f.topic, a), topictable.PartitionName(f.topic, b)
		runBytes := topicTableRunBytes
		t.Cleanup(func() { topicTableRunBytes = runBytes })
		var otherErr error
		f.fs.beforeUpdate = func(*fakeFilerServer, *filer_pb.UpdateEntryRequest) error {
			// the other run stops after its first partition
			topicTableRunBytes = 1
			defer func() { topicTableRunBytes = runBytes }()
			_, otherErr = (&Handler{}).copyTopicTable(context.Background(), f.client, f.topic, f.table, nil)
			return nil
		}
		result := f.copy(t)
		if otherErr != nil {
			t.Fatal(otherErr)
		}
		if !result.committed || result.rows != 3 || result.files != 1 {
			t.Fatalf("the retry committed %+v, want only %s's 3 rows in 1 file", result, nameB)
		}
		assertEachOffsetOnce(t, f.allRows(t), map[string][]int64{nameA: offsetsFrom(0, 4), nameB: offsetsFrom(0, 3)})
		if got := f.committedOffsets(t); got[nameA] != 4 || got[nameB] != 3 {
			t.Fatalf("offsets %v", got)
		}
		if got := len(f.fs.listDir(path.Join(s3tables.TablesPath, "lake", f.setup.dataPath(), "data", nameA))); got != 1 {
			t.Fatalf("%d data files for %s, want only the other run's", got, nameA)
		}
	})
}

// An update of the table entry that fails without an answer may have landed;
// the run then keeps every file its snapshot may reference.
func TestTopicTableCommitWithALostReply(t *testing.T) {
	ts := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	setup := func(t *testing.T) (*topicTableFixture, string, string) {
		f := newTopicTableFixture(t, nil)
		p := partitionOf(gen2, 0, 4096)
		f.writeLog(t, p, ts, entries(0, 4, ts)...)
		f.writeLog(t, p, ts, entries(4, 6, ts)...)
		name := topictable.PartitionName(f.topic, p)
		return f, name, path.Join(s3tables.TablesPath, "lake", f.setup.dataPath(), "data", name)
	}

	t.Run("the update landed", func(t *testing.T) {
		f, name, dataDir := setup(t)
		f.fs.loseUpdateReply = true
		result, err := (&Handler{}).copyTopicTable(context.Background(), f.client, f.topic, f.table, nil)
		if err != nil || !result.committed {
			t.Fatalf("copy with a lost reply: %+v %v, want the commit found in the table", result, err)
		}
		assertEachOffsetOnce(t, f.allRows(t), map[string][]int64{name: offsetsFrom(0, 4)})
		if got := len(f.fs.listDir(dataDir)); got != 1 {
			t.Fatalf("%d data files, want the committed one kept", got)
		}
		var envelope struct {
			MetadataLocation string `json:"metadataLocation"`
		}
		entry := f.fs.getEntry(path.Join(s3tables.TablesPath, "lake", f.setup.Namespace), f.setup.TableName)
		if err := json.Unmarshal(entry.Extended[s3tables.ExtendedKeyMetadata], &envelope); err != nil {
			t.Fatal(err)
		}
		metaDir := path.Join(s3tables.TablesPath, "lake", f.setup.dataPath(), "metadata")
		if f.fs.getEntry(metaDir, path.Base(envelope.MetadataLocation)) == nil {
			t.Fatalf("metadata file %s the table points at is gone", envelope.MetadataLocation)
		}
		if result := f.copy(t); result.committed {
			t.Fatalf("a rerun committed again: %+v", result)
		}
		assertEachOffsetOnce(t, f.allRows(t), map[string][]int64{name: offsetsFrom(0, 4)})
	})

	t.Run("the update did not land", func(t *testing.T) {
		f, name, dataDir := setup(t)
		f.fs.beforeUpdate = func(*fakeFilerServer, *filer_pb.UpdateEntryRequest) error {
			return status.Error(codes.Unavailable, "connection reset")
		}
		if _, err := (&Handler{}).copyTopicTable(context.Background(), f.client, f.topic, f.table, nil); err == nil {
			t.Fatal("a copy whose commit went unanswered succeeded")
		}
		if snapshot := f.metadata(t).CurrentSnapshot(); snapshot != nil {
			t.Fatalf("snapshot %d committed", snapshot.SnapshotID)
		}
		// not knowing, the run leaves its files to orphan removal
		if got := len(f.fs.listDir(dataDir)); got != 1 {
			t.Fatalf("%d data files after an unanswered commit, want the run's file left", got)
		}
		f.copy(t)
		assertEachOffsetOnce(t, f.allRows(t), map[string][]int64{name: offsetsFrom(0, 4)})
	})
}

func TestTopicTableStopsWhenTheTopicLeavesTheTable(t *testing.T) {
	f := newTopicTableFixture(t, nil)
	p := partitionOf(gen2, 0, 4096)
	ts := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	f.writeLog(t, p, ts, entries(0, 4, ts)...)
	f.writeLog(t, p, ts, entries(4, 6, ts)...)

	// detached between the run's first read of topic.conf and its commit
	confReads := 0
	f.fs.beforeLookup = func(fs *fakeFilerServer, req *filer_pb.LookupDirectoryEntryRequest) {
		if req.Name != filer.TopicConfFile {
			return
		}
		if confReads++; confReads == 2 {
			f.writeConf(t, nil, nil)
		}
	}
	_, err := (&Handler{}).copyTopicTable(context.Background(), f.client, f.topic, f.table, nil)
	if !errors.Is(err, errTopicTableDetached) {
		t.Fatalf("copy after a detach: %v", err)
	}
	if snapshot := f.metadata(t).CurrentSnapshot(); snapshot != nil {
		t.Fatalf("a detached topic committed snapshot %d", snapshot.SnapshotID)
	}
	if got := f.fs.listDir(path.Join(s3tables.TablesPath, "lake", f.setup.dataPath(), "data", topictable.PartitionName(f.topic, p))); len(got) != 0 {
		t.Fatalf("data files left behind: %d", len(got))
	}

	// a topic naming another table is not this job's
	f.fs.beforeLookup = nil
	f.writeConf(t, nil, &mq_pb.TopicTable{TableBucketArn: f.table.TableBucketArn, Namespace: "mq", Name: "other"})
	if _, err := (&Handler{}).copyTopicTable(context.Background(), f.client, f.topic, f.table, nil); !errors.Is(err, errTopicTableDetached) {
		t.Fatalf("copy to a table the topic left: %v", err)
	}
}

// Writing an attempt's manifests takes time a lease can lapse in, or a
// detach can land in; the run looks again right before the table update.
func TestTopicTableChecksAgainBeforeTheTableUpdate(t *testing.T) {
	ts := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	setup := func(t *testing.T) (*topicTableFixture, string) {
		f := newTopicTableFixture(t, nil)
		p := partitionOf(gen2, 0, 4096)
		f.writeLog(t, p, ts, entries(0, 4, ts)...)
		f.writeLog(t, p, ts, entries(4, 6, ts)...)
		return f, path.Join(s3tables.TablesPath, "lake", f.setup.dataPath(), "data", topictable.PartitionName(f.topic, p))
	}
	stopped := func(t *testing.T, f *topicTableFixture, dataDir string, err error) {
		t.Helper()
		if err == nil {
			t.Fatal("the run committed")
		}
		if snapshot := f.metadata(t).CurrentSnapshot(); snapshot != nil {
			t.Fatalf("snapshot %d committed", snapshot.SnapshotID)
		}
		if got := len(f.fs.listDir(dataDir)); got != 0 {
			t.Fatalf("%d data files left behind", got)
		}
	}

	t.Run("the lock lapsed", func(t *testing.T) {
		f, dataDir := setup(t)
		checks := 0
		held := func() bool { checks++; return checks < 2 }
		_, err := (&Handler{}).copyTopicTable(context.Background(), f.client, f.topic, f.table, held)
		if checks != 3 {
			t.Fatalf("the lock was checked %d times, want before and after the manifests, and before the log cleanup", checks)
		}
		stopped(t, f, dataDir, err)
	})

	t.Run("the topic left the table", func(t *testing.T) {
		f, dataDir := setup(t)
		confReads := 0
		f.fs.beforeLookup = func(fs *fakeFilerServer, req *filer_pb.LookupDirectoryEntryRequest) {
			// the run's first read, the attempt's first check, then its last
			if req.Name == filer.TopicConfFile {
				if confReads++; confReads == 3 {
					f.writeConf(t, nil, nil)
				}
			}
		}
		_, err := (&Handler{}).copyTopicTable(context.Background(), f.client, f.topic, f.table, nil)
		if !errors.Is(err, errTopicTableDetached) {
			t.Fatalf("got %v, want the detach", err)
		}
		stopped(t, f, dataDir, err)
	})
}

// The durable metadata save sits before the last look, so a detach landing
// during it stops the run instead of the table taking the topic's history.
func TestTopicTableChecksAfterTheMetadataSave(t *testing.T) {
	f := newTopicTableFixture(t, nil)
	p := partitionOf(gen2, 0, 4096)
	ts := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	f.writeLog(t, p, ts, entries(0, 4, ts)...)
	f.writeLog(t, p, ts, entries(4, 6, ts)...)
	metaDir := path.Join(s3tables.TablesPath, "lake", f.setup.dataPath(), "metadata")
	detached := false
	f.fs.beforeCreate = func(_ *fakeFilerServer, req *filer_pb.CreateEntryRequest) {
		if strings.HasSuffix(req.Entry.Name, ".metadata.json") && !detached {
			detached = true
			f.writeConf(t, nil, nil)
		}
	}
	_, err := (&Handler{}).copyTopicTable(context.Background(), f.client, f.topic, f.table, nil)
	if !errors.Is(err, errTopicTableDetached) {
		t.Fatalf("got %v, want the detach", err)
	}
	if snapshot := f.metadata(t).CurrentSnapshot(); snapshot != nil {
		t.Fatalf("snapshot %d committed", snapshot.SnapshotID)
	}
	if got := len(f.fs.listDir(path.Join(s3tables.TablesPath, "lake", f.setup.dataPath(), "data", topictable.PartitionName(f.topic, p)))); got != 0 {
		t.Fatalf("%d data files left behind", got)
	}
	for _, entry := range f.fs.listDir(metaDir) {
		if strings.HasSuffix(entry.Name, ".metadata.json") || strings.HasPrefix(entry.Name, "snap-") || strings.HasPrefix(entry.Name, "mq-") {
			t.Fatalf("staged %s left behind", entry.Name)
		}
	}
}

// A broker leaving an empty table marks it in a write conditioned on that
// emptiness, after its own check. A copier whose lease lapsed past its last
// look at topic.conf finds the mark, or has its update fail on it, and
// publishes nothing.
func TestTopicTableRefusesATableItsTopicLeft(t *testing.T) {
	for name, markAt := range map[string]func(f *topicTableFixture, mark func()){
		"marked before the update reads the table": func(f *topicTableFixture, mark func()) {
			confReads := 0
			f.fs.beforeLookup = func(_ *fakeFilerServer, req *filer_pb.LookupDirectoryEntryRequest) {
				// the run's first read, the attempt's first check, then its last
				if req.Name == filer.TopicConfFile {
					confReads++
				} else if req.Name == f.setup.TableName && confReads == 3 {
					mark()
				}
			}
		},
		"marked while the update is on its way": func(f *topicTableFixture, mark func()) {
			f.fs.beforeUpdate = func(*fakeFilerServer, *filer_pb.UpdateEntryRequest) error {
				mark()
				return nil
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newTopicTableFixture(t, nil)
			p := partitionOf(gen2, 0, 4096)
			ts := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
			f.writeLog(t, p, ts, entries(0, 4, ts)...)
			f.writeLog(t, p, ts, entries(4, 6, ts)...)
			tableDir := path.Join(s3tables.TablesPath, f.setup.BucketName, f.setup.Namespace)
			markAt(f, func() {
				entry := proto.Clone(f.fs.getEntry(tableDir, f.setup.TableName)).(*filer_pb.Entry)
				entry.Extended[s3tables.ExtendedKeyTopicDetached] = []byte(f.topic.String())
				f.fs.putEntry(tableDir, f.setup.TableName, entry)
				f.writeConf(t, nil, nil)
			})

			_, err := (&Handler{}).copyTopicTable(context.Background(), f.client, f.topic, f.table, nil)
			if !errors.Is(err, errTopicTableDetached) {
				t.Fatalf("got %v, want the detach", err)
			}
			if snapshot := f.metadata(t).CurrentSnapshot(); snapshot != nil {
				t.Fatalf("snapshot %d published onto a table its topic left", snapshot.SnapshotID)
			}
			if got := len(f.fs.listDir(path.Join(s3tables.TablesPath, "lake", f.setup.dataPath(), "data", topictable.PartitionName(f.topic, p)))); got != 0 {
				t.Fatalf("%d data files left behind", got)
			}
			for _, entry := range f.fs.listDir(path.Join(s3tables.TablesPath, "lake", f.setup.dataPath(), "metadata")) {
				if strings.HasSuffix(entry.Name, ".metadata.json") || strings.HasPrefix(entry.Name, "snap-") || strings.HasPrefix(entry.Name, "mq-") {
					t.Fatalf("staged %s left behind", entry.Name)
				}
			}
		})
	}
}

// A mark on a table topic.conf still names is a detach that has not saved
// topic.conf yet, or never will: its broker failed between the two. The run
// fails rather than stopping as if the topic had left.
func TestTopicTableFailsOnAMarkTopicConfDoesNotAgreeWith(t *testing.T) {
	f := newTopicTableFixture(t, nil)
	p := partitionOf(gen2, 0, 4096)
	ts := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	f.writeLog(t, p, ts, entries(0, 4, ts)...)
	f.writeLog(t, p, ts, entries(4, 6, ts)...)
	tableDir := path.Join(s3tables.TablesPath, f.setup.BucketName, f.setup.Namespace)
	entry := proto.Clone(f.fs.getEntry(tableDir, f.setup.TableName)).(*filer_pb.Entry)
	entry.Extended[s3tables.ExtendedKeyTopicDetached] = []byte(f.topic.String())
	f.fs.putEntry(tableDir, f.setup.TableName, entry)

	_, err := (&Handler{}).copyTopicTable(context.Background(), f.client, f.topic, f.table, nil)
	if err == nil || errors.Is(err, errTopicTableDetached) {
		t.Fatalf("got %v, want a failure that is not a detach", err)
	}
	if snapshot := f.metadata(t).CurrentSnapshot(); snapshot != nil {
		t.Fatalf("snapshot %d published onto a marked table", snapshot.SnapshotID)
	}
}

func TestTopicTableStopsAtATableThatReplacedTheTopics(t *testing.T) {
	f := newTopicTableFixture(t, nil)
	p := partitionOf(gen2, 0, 4096)
	ts := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	f.writeLog(t, p, ts, entries(0, 4, ts)...)
	f.writeLog(t, p, ts, entries(4, 6, ts)...)

	// topic.conf recorded the table the topic created, which was dropped and replaced at its name
	recorded := proto.Clone(f.table).(*mq_pb.TopicTable)
	recorded.TableUuid = "00000000-0000-0000-0000-000000000001"
	f.writeConf(t, nil, recorded)
	if _, err := (&Handler{}).copyTopicTable(context.Background(), f.client, f.topic, f.table, nil); !errors.Is(err, errTopicTableDetached) {
		t.Fatalf("copy into a replacement table: %v", err)
	}
	if snapshot := f.metadata(t).CurrentSnapshot(); snapshot != nil {
		t.Fatalf("the replacement got snapshot %d", snapshot.SnapshotID)
	}
}

// A run deletes the log files a commit at least a grace old holds wholly, and
// never the leader's newest file.
func TestTopicTableDeletesLogsAGraceOldCommitHolds(t *testing.T) {
	f := newTopicTableFixture(t, nil)
	p := partitionOf(gen2, 0, 4096)
	ts := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	f.fence(p, false)
	f.writeLog(t, p, ts, entries(0, 5, ts)...)
	f.writeLog(t, p, ts, entries(5, 9, ts)...)
	newest := f.writeLog(t, p, ts, entries(9, 12, ts)...)
	logs := func() (names []string) {
		for _, entry := range f.fs.listDir(topic.PartitionDir(f.topic, p)) {
			if _, err := topic.ParseLogFileTime(entry.Name); err == nil {
				names = append(names, entry.Name)
			}
		}
		return names
	}

	if result := f.copy(t); !result.committed {
		t.Fatalf("copy %+v", result)
	}
	if got := logs(); len(got) != 3 {
		t.Fatalf("logs %v after a commit younger than the grace, want all 3", got)
	}
	conf, err := topicTableOf(context.Background(), f.client, f.topic, nil)
	if err != nil {
		t.Fatal(err)
	}
	cleanup := func(held func() bool) {
		f.h.deleteCoveredLogs(context.Background(), f.client, f.topic, conf.Table, f.setup.BucketName, path.Join(f.table.Namespace, f.table.Name),
			[]topic.Partition{p}, held, time.Now().Add(topictable.LogDeleteGrace))
	}

	// a run that lost its lock, or whose topic left the table, deletes nothing
	cleanup(func() bool { return false })
	f.writeConf(t, nil, nil)
	cleanup(nil)
	if got := logs(); len(got) != 3 {
		t.Fatalf("logs %v after a cleanup without the lock or the table, want all 3", got)
	}
	f.writeConf(t, nil, conf.Table)
	cleanup(func() bool { return true })
	if got := logs(); !slices.Equal(got, []string{newest}) {
		t.Fatalf("logs %v a grace after the commit, want only %s", got, newest)
	}
	assertEachOffsetOnce(t, f.allRows(t), map[string][]int64{topictable.PartitionName(f.topic, p): offsetsFrom(0, 9)})
}

// A metadata save that always stalls past the grace still commits: the
// grace runs from a snapshot's first load, which follows its table update,
// so no log file below it goes until a grace after that.
func TestTopicTableSlowMetadataSaveCommitsAndKeepsTheGrace(t *testing.T) {
	f := newTopicTableFixture(t, nil)
	p := partitionOf(gen2, 0, 4096)
	ts := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	f.fence(p, false)
	f.writeLog(t, p, ts, entries(0, 5, ts)...)
	f.writeLog(t, p, ts, entries(5, 9, ts)...)
	f.writeLog(t, p, ts, entries(9, 12, ts)...)

	// every metadata save takes two graces
	var elapsed atomic.Int64
	clock, sleep := appendClock, appendSleep
	t.Cleanup(func() { appendClock, appendSleep = clock, sleep })
	appendClock = func() time.Time { return time.Now().Add(time.Duration(elapsed.Load())) }
	appendSleep = func(d time.Duration) { elapsed.Add(int64(d)) }
	f.fs.beforeCreate = func(_ *fakeFilerServer, req *filer_pb.CreateEntryRequest) {
		if strings.HasSuffix(req.Entry.Name, ".metadata.json") {
			elapsed.Add(int64(2 * topictable.LogDeleteGrace))
		}
	}
	var deletes int
	f.fs.beforeDelete = func(_ *fakeFilerServer, req *filer_pb.DeleteEntryRequest) {
		if req.Directory == topic.PartitionDir(f.topic, p) {
			deletes++
		}
	}

	// the run's own cleanup follows its commit
	if result := f.copy(t); !result.committed {
		t.Fatalf("copy %+v", result)
	}
	if deletes != 0 {
		t.Fatalf("the run deleted %d log files right after its slow commit", deletes)
	}
	assertEachOffsetOnce(t, f.allRows(t), map[string][]int64{topictable.PartitionName(f.topic, p): offsetsFrom(0, 9)})

	elapsed.Add(int64(topictable.LogDeleteGrace))
	conf, err := topicTableOf(context.Background(), f.client, f.topic, nil)
	if err != nil {
		t.Fatal(err)
	}
	f.h.deleteCoveredLogs(context.Background(), f.client, f.topic, conf.Table, f.setup.BucketName, path.Join(f.table.Namespace, f.table.Name),
		[]topic.Partition{p}, nil, appendClock())
	if deletes == 0 {
		t.Fatal("nothing deleted a grace after the snapshot was first loaded")
	}
}

// A table update that lands past the snapshot's grace is new to readers
// then: no log file below the snapshot goes until a grace after a load first
// returned it, however old its timestamp.
func TestTopicTableLateTableUpdateKeepsTheGrace(t *testing.T) {
	f := newTopicTableFixture(t, nil)
	p := partitionOf(gen2, 0, 4096)
	ts := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	f.fence(p, false)
	f.writeLog(t, p, ts, entries(0, 5, ts)...)
	f.writeLog(t, p, ts, entries(5, 9, ts)...)
	f.writeLog(t, p, ts, entries(9, 12, ts)...)

	var elapsed atomic.Int64
	clock, sleep := appendClock, appendSleep
	t.Cleanup(func() { appendClock, appendSleep = clock, sleep })
	appendClock = func() time.Time { return time.Now().Add(time.Duration(elapsed.Load())) }
	appendSleep = func(d time.Duration) { elapsed.Add(int64(d)) }
	var landed time.Time
	f.fs.beforeUpdate = func(*fakeFilerServer, *filer_pb.UpdateEntryRequest) error {
		// the update reaches the filer two graces after the snapshot was stamped
		elapsed.Add(int64(2 * topictable.LogDeleteGrace))
		landed = appendClock()
		return nil
	}
	var deletes []time.Time
	f.fs.beforeDelete = func(_ *fakeFilerServer, req *filer_pb.DeleteEntryRequest) {
		if req.Directory == topic.PartitionDir(f.topic, p) {
			deletes = append(deletes, appendClock())
		}
	}

	if result := f.copy(t); !result.committed {
		t.Fatalf("copy %+v", result)
	}
	if len(deletes) != 0 {
		t.Fatalf("the run deleted %d log files right after its late table update", len(deletes))
	}

	// a later cleanup, a grace on
	elapsed.Add(int64(topictable.LogDeleteGrace))
	conf, err := topicTableOf(context.Background(), f.client, f.topic, nil)
	if err != nil {
		t.Fatal(err)
	}
	f.h.deleteCoveredLogs(context.Background(), f.client, f.topic, conf.Table, f.setup.BucketName, path.Join(f.table.Namespace, f.table.Name),
		[]topic.Partition{p}, nil, appendClock())
	if len(deletes) == 0 {
		t.Fatal("nothing deleted a grace after the snapshot was first loaded")
	}
	for _, at := range deletes {
		if at.Before(landed.Add(topictable.LogDeleteGrace)) {
			t.Fatalf("a log file went %v after the table update, within the %v grace", at.Sub(landed), topictable.LogDeleteGrace)
		}
	}
}

// A snapshot this worker first loads graces after its timestamp, committed
// by another worker or by an update that landed after its run gave up, is
// new to readers too: a run deletes below it only a grace after loading it.
func TestTopicTableRunWaitsAGraceFromItsFirstLoad(t *testing.T) {
	f := newTopicTableFixture(t, nil)
	p := partitionOf(gen2, 0, 4096)
	ts := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	f.fence(p, false)
	f.writeLog(t, p, ts, entries(0, 5, ts)...)
	f.writeLog(t, p, ts, entries(5, 9, ts)...)
	f.writeLog(t, p, ts, entries(9, 12, ts)...)
	if result, err := (&Handler{}).copyTopicTable(context.Background(), f.client, f.topic, f.table, nil); err != nil || !result.committed {
		t.Fatalf("copy by another worker: %+v %v", result, err)
	}

	var elapsed atomic.Int64
	clock := appendClock
	t.Cleanup(func() { appendClock = clock })
	appendClock = func() time.Time { return time.Now().Add(time.Duration(elapsed.Load())) }
	deletes := 0
	f.fs.beforeDelete = func(_ *fakeFilerServer, req *filer_pb.DeleteEntryRequest) {
		if req.Directory == topic.PartitionDir(f.topic, p) {
			deletes++
		}
	}
	elapsed.Store(int64(2 * topictable.LogDeleteGrace))
	f.copy(t)
	if deletes != 0 {
		t.Fatalf("the run deleted %d log files below a snapshot it first loaded", deletes)
	}
	elapsed.Add(int64(topictable.LogDeleteGrace))
	f.copy(t)
	if deletes != 2 {
		t.Fatalf("a grace after its first load the run deleted %d log files, want 2", deletes)
	}
}

// A table update whose outcome is unknown may still land, past its grace,
// after the run lets go of the lock, so the run's own cleanup deletes nothing.
func TestTopicTableUnknownOutcomeSkipsTheCleanup(t *testing.T) {
	f := newTopicTableFixture(t, nil)
	p := partitionOf(gen2, 0, 4096)
	ts := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	f.fence(p, false)
	f.writeLog(t, p, ts, entries(0, 5, ts)...)
	f.writeLog(t, p, ts, entries(5, 9, ts)...)
	f.writeLog(t, p, ts, entries(9, 12, ts)...)
	if result := f.copy(t); !result.committed {
		t.Fatalf("copy %+v", result)
	}

	// the first commit is a grace old when the next run's update goes unanswered
	clock := appendClock
	t.Cleanup(func() { appendClock = clock })
	appendClock = func() time.Time { return time.Now().Add(2 * topictable.LogDeleteGrace) }
	f.writeLog(t, p, ts, entries(12, 14, ts)...)
	f.fs.beforeUpdate = func(*fakeFilerServer, *filer_pb.UpdateEntryRequest) error {
		return status.Error(codes.Unavailable, "connection reset")
	}
	deletes := 0
	f.fs.beforeDelete = func(_ *fakeFilerServer, req *filer_pb.DeleteEntryRequest) {
		if req.Directory == topic.PartitionDir(f.topic, p) {
			deletes++
		}
	}
	if _, err := f.h.copyTopicTable(context.Background(), f.client, f.topic, f.table, nil); !errors.Is(err, errCommitOutcomeUnknown) {
		t.Fatalf("got %v, want an unknown outcome", err)
	}
	if deletes != 0 {
		t.Fatalf("the run deleted %d log files after an unknown outcome", deletes)
	}
}

// A run whose topic leaves the table, or whose table is dropped or replaced,
// after its cleanup started deletes no further log file: each delete checks
// the lock, topic.conf and the table again first.
func TestTopicTableCleanupStopsWhenTheTableMovesAway(t *testing.T) {
	for name, move := range map[string]func(*testing.T, *topicTableFixture){
		"detached": func(t *testing.T, f *topicTableFixture) { f.writeConf(t, nil, nil) },
		"dropped": func(t *testing.T, f *topicTableFixture) {
			f.fs.mu.Lock()
			delete(f.fs.entries[path.Join(s3tables.TablesPath, f.setup.BucketName, f.setup.Namespace)], f.setup.TableName)
			f.fs.mu.Unlock()
		},
		"replaced": func(t *testing.T, f *topicTableFixture) { populateTable(t, f.fs, f.setup) },
	} {
		t.Run(name, func(t *testing.T) {
			f := newTopicTableFixture(t, nil)
			p := partitionOf(gen2, 0, 4096)
			ts := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
			f.fence(p, false)
			first := f.writeLog(t, p, ts, entries(0, 5, ts)...)
			second := f.writeLog(t, p, ts, entries(5, 9, ts)...)
			newest := f.writeLog(t, p, ts, entries(9, 12, ts)...)
			if result := f.copy(t); !result.committed {
				t.Fatalf("copy %+v", result)
			}
			conf, err := topicTableOf(context.Background(), f.client, f.topic, nil)
			if err != nil {
				t.Fatal(err)
			}
			moved := false
			f.fs.mu.Lock()
			f.fs.beforeDelete = func(_ *fakeFilerServer, req *filer_pb.DeleteEntryRequest) {
				if !moved && req.Name == first {
					moved = true
					move(t, f)
				}
			}
			f.fs.mu.Unlock()
			f.h.deleteCoveredLogs(context.Background(), f.client, f.topic, conf.Table, f.setup.BucketName, path.Join(f.table.Namespace, f.table.Name),
				[]topic.Partition{p}, nil, time.Now().Add(topictable.LogDeleteGrace))
			var logs []string
			for _, entry := range f.fs.listDir(topic.PartitionDir(f.topic, p)) {
				if _, err := topic.ParseLogFileTime(entry.Name); err == nil {
					logs = append(logs, entry.Name)
				}
			}
			if !slices.Equal(logs, []string{second, newest}) {
				t.Fatalf("logs %v, want %s kept after the table moved away", logs, second)
			}
		})
	}
}

// A table the worker has not loaded for topicTableSightingsIdle, such as one
// dropped or replaced, is forgotten; one it still copies to is kept.
func TestHandlerForgetsTheSightingsOfATableItStoppedLoading(t *testing.T) {
	clock := appendClock
	t.Cleanup(func() { appendClock = clock })
	now := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	appendClock = func() time.Time { return now }
	newTable := func() table.Metadata {
		meta, err := table.NewMetadata(newTestSchema(), iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "s3://test-bucket/ns/tbl", nil)
		if err != nil {
			t.Fatal(err)
		}
		return meta
	}
	h := &Handler{}
	gone, kept := newTable(), newTable()
	h.sight("test-bucket", "ns/tbl", gone)
	h.sight("test-bucket", "ns/tbl", kept)
	now = now.Add(topicTableSightingsIdle / 2)
	h.sight("test-bucket", "ns/tbl", kept)
	now = now.Add(topicTableSightingsIdle/2 + time.Second)
	h.sight("test-bucket", "ns/tbl", kept)
	if _, ok := h.sightings["test-bucket/ns/tbl/"+gone.TableUUID().String()]; ok {
		t.Fatalf("still holds the sightings of a table last loaded %v ago", topicTableSightingsIdle+time.Second)
	}
	if _, ok := h.sightings["test-bucket/ns/tbl/"+kept.TableUUID().String()]; !ok {
		t.Fatal("forgot the table it still loads")
	}
}

// Two tables with one UUID keep their own sightings.
func TestHandlerKeepsTheSightingsOfTablesSharingAUUID(t *testing.T) {
	clock := appendClock
	t.Cleanup(func() { appendClock = clock })
	now := time.Now()
	appendClock = func() time.Time { return now }
	withSnapshot := func(base table.Metadata, id int64) table.Metadata {
		builder, err := table.MetadataBuilderFromBase(base, "")
		if err != nil {
			t.Fatal(err)
		}
		if err := builder.AddSnapshot(&table.Snapshot{SnapshotID: id, SequenceNumber: 1, TimestampMs: now.UnixMilli(), ManifestList: "s3://test-bucket/l.avro", Summary: &table.Summary{Operation: table.OpAppend}}); err != nil {
			t.Fatal(err)
		}
		meta, err := builder.Build()
		if err != nil {
			t.Fatal(err)
		}
		return meta
	}
	base, err := table.NewMetadata(newTestSchema(), iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "s3://test-bucket/ns/tbl", nil)
	if err != nil {
		t.Fatal(err)
	}
	first := now
	h := &Handler{}
	h.sight("test-bucket", "ns/a", withSnapshot(base, 1))
	now = now.Add(time.Minute)
	if seen := h.sight("test-bucket", "ns/b", withSnapshot(base, 1)); !seen[1].Equal(now) {
		t.Fatalf("ns/b's snapshot sighted at %v, want its first load at %v", seen[1], now)
	}
	h.sight("test-bucket", "ns/b", withSnapshot(base, 2))
	if seen := h.sight("test-bucket", "ns/a", withSnapshot(base, 1)); !seen[1].Equal(first) {
		t.Fatalf("ns/a's snapshot sighted at %v, want %v", seen[1], first)
	}
}
