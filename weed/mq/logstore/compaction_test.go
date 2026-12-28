package logstore

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/schema"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// compactionFiler keeps a filer's entries and a volume server's blobs in memory,
// enough to compact a partition and read the result back.
type compactionFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu      sync.Mutex
	entries map[string]*filer_pb.Entry
	blobs   map[string][]byte
	volume  *httptest.Server
	// failConfReads is how many more topic.conf lookups fail
	failConfReads    int
	configuration    *filer_pb.GetFilerConfigurationResponse
	configurationErr error
}

// compactionFileKeys numbers file ids across fixtures, as the parquet reader's
// chunk cache is package-wide and keyed by file id.
var compactionFileKeys atomic.Int64

func newCompactionFileId() string {
	return fmt.Sprintf("3,%x12345678", compactionFileKeys.Add(1))
}

func (f *compactionFiler) volumeUrl() string { return strings.TrimPrefix(f.volume.URL, "http://") }

func (f *compactionFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream grpc.ServerStreamingServer[filer_pb.ListEntriesResponse]) error {
	f.mu.Lock()
	var children []*filer_pb.Entry
	for path, entry := range f.entries {
		if dir, _ := util.FullPath(path).DirAndName(); dir == req.Directory {
			children = append(children, proto.Clone(entry).(*filer_pb.Entry))
		}
	}
	f.mu.Unlock()
	sort.Slice(children, func(i, j int) bool { return children[i].Name < children[j].Name })
	for _, entry := range children {
		if entry.Name < req.StartFromFileName || (!req.InclusiveStartFrom && entry.Name == req.StartFromFileName) {
			continue
		}
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: entry}); err != nil {
			return err
		}
	}
	return nil
}

func (f *compactionFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if req.Name == "topic.conf" && f.failConfReads > 0 {
		f.failConfReads--
		return nil, fmt.Errorf("filer unavailable")
	}
	entry, found := f.entries[string(util.NewFullPath(req.Directory, req.Name))]
	if !found {
		return nil, fmt.Errorf("%s/%s: %w", req.Directory, req.Name, filer_pb.ErrNotFound)
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: proto.Clone(entry).(*filer_pb.Entry)}, nil
}

func (f *compactionFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries[string(util.NewFullPath(req.Directory, req.Entry.Name))] = proto.Clone(req.Entry).(*filer_pb.Entry)
	return &filer_pb.CreateEntryResponse{}, nil
}

func (f *compactionFiler) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	if f.configurationErr != nil {
		return nil, f.configurationErr
	}
	if f.configuration == nil {
		return &filer_pb.GetFilerConfigurationResponse{}, nil
	}
	return f.configuration, nil
}

func (f *compactionFiler) AssignVolume(context.Context, *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	return &filer_pb.AssignVolumeResponse{FileId: newCompactionFileId(), Location: &filer_pb.Location{Url: f.volumeUrl()}}, nil
}

func (f *compactionFiler) LookupVolume(_ context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	resp := &filer_pb.LookupVolumeResponse{LocationsMap: map[string]*filer_pb.Locations{}}
	for _, vid := range req.VolumeIds {
		resp.LocationsMap[vid] = &filer_pb.Locations{Locations: []*filer_pb.Location{{Url: f.volumeUrl()}}}
	}
	return resp, nil
}

func (f *compactionFiler) serveVolume(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		f.mu.Lock()
		blob, found := f.blobs[r.URL.Path]
		f.mu.Unlock()
		if !found {
			http.NotFound(w, r)
			return
		}
		http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(blob))
		return
	}
	// an encrypted chunk comes as a part with no file name, which FormFile skips
	reader, err := r.MultipartReader()
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	part, err := reader.NextPart()
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	blob, _ := io.ReadAll(part)
	f.mu.Lock()
	f.blobs[r.URL.Path] = blob
	f.mu.Unlock()
	w.WriteHeader(http.StatusCreated)
	fmt.Fprintf(w, `{"size":%d}`, len(blob))
}

func newCompactionFiler(t *testing.T) (*compactionFiler, listingFilerClient) {
	f := &compactionFiler{entries: map[string]*filer_pb.Entry{}, blobs: map[string][]byte{}}
	f.volume = httptest.NewServer(http.HandlerFunc(f.serveVolume))
	t.Cleanup(f.volume.Close)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, f)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	return f, listingFilerClient{address: pb.NewServerAddressWithGrpcPort(listener.Addr().String(), listener.Addr().(*net.TCPAddr).Port)}
}

var (
	compactionTopic     = topic.NewTopic("test", "events")
	compactionPartition = topic.Partition{RingSize: 2520, RangeStop: 2520, UnixTimeNs: 1}
)

// putTopicConf stores a schemaless topic's configuration.
func (f *compactionFiler) putTopicConf(t *testing.T) {
	conf, err := protojson.Marshal(&mq_pb.ConfigureTopicResponse{
		MessageRecordType: schema.RecordTypeBegin().WithField(SW_COLUMN_NAME_VALUE, schema.TypeBytes).RecordTypeEnd(),
	})
	if err != nil {
		t.Fatal(err)
	}
	f.entries[compactionTopic.Dir()+"/topic.conf"] = &filer_pb.Entry{Name: "topic.conf", Content: conf, Attributes: &filer_pb.FuseAttributes{}}
}

// putLogFile stores a flushed window holding one message per timestamp, numbered from minOffset.
func (f *compactionFiler) putLogFile(t *testing.T, start time.Time, minOffset int64, tsNs ...int64) {
	var entries []*filer_pb.LogEntry
	for i, ts := range tsNs {
		offset := minOffset + int64(i)
		entries = append(entries, &filer_pb.LogEntry{TsNs: ts, Key: []byte(fmt.Sprintf("k%d", offset)), Data: []byte(fmt.Sprintf("value-%d", offset)), Offset: offset})
	}
	f.putLogEntries(t, start, entries...)
}

// putLogEntries stores a flushed window holding entries, which are numbered in order.
func (f *compactionFiler) putLogEntries(t *testing.T, start time.Time, entries ...*filer_pb.LogEntry) {
	var buf []byte
	for _, entry := range entries {
		data, err := proto.Marshal(entry)
		if err != nil {
			t.Fatal(err)
		}
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(data)))
		buf = append(buf, data...)
	}
	minOffset, maxOffset := entries[0].Offset, entries[len(entries)-1].Offset
	fileId := newCompactionFileId()
	f.mu.Lock()
	defer f.mu.Unlock()
	f.blobs["/"+fileId] = buf
	name := topic.LogFileName(start, minOffset)
	f.entries[topic.PartitionDir(compactionTopic, compactionPartition)+"/"+name] = &filer_pb.Entry{
		Name:       name,
		Chunks:     []*filer_pb.FileChunk{{FileId: fileId, Size: uint64(len(buf))}},
		Attributes: &filer_pb.FuseAttributes{Crtime: 1, Mtime: 1, FileSize: uint64(len(buf))},
		Extended: map[string][]byte{
			mq.ExtendedAttrOffsetMin: binary.BigEndian.AppendUint64(nil, uint64(minOffset)),
			mq.ExtendedAttrOffsetMax: binary.BigEndian.AppendUint64(nil, uint64(maxOffset)),
		},
	}
}

// putLegacyLogFile stores a window flushed before files recorded offsets: named by
// its start second alone, with no offset range.
func (f *compactionFiler) putLegacyLogFile(t *testing.T, start time.Time, firstKey int64, tsNs ...int64) {
	f.putLogFile(t, start, firstKey, tsNs...)
	f.mu.Lock()
	defer f.mu.Unlock()
	dir := topic.PartitionDir(compactionTopic, compactionPartition) + "/"
	entry := f.entries[dir+topic.LogFileName(start, firstKey)]
	delete(f.entries, dir+entry.Name)
	entry.Name = start.UTC().Format(topic.TIME_FORMAT)
	entry.Extended = nil
	f.entries[dir+entry.Name] = entry
}

// removeLogFiles leaves only the partition's parquet files, so reads come from them.
func (f *compactionFiler) removeLogFiles() {
	f.mu.Lock()
	defer f.mu.Unlock()
	dir := topic.PartitionDir(compactionTopic, compactionPartition) + "/"
	for path, entry := range f.entries {
		if strings.HasPrefix(path, dir) && !strings.HasSuffix(entry.Name, ".parquet") {
			delete(f.entries, path)
		}
	}
}

func (f *compactionFiler) parquetFiles() (files []*filer_pb.Entry) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, entry := range f.entries {
		if strings.HasSuffix(entry.Name, ".parquet") {
			files = append(files, entry)
		}
	}
	return files
}

// compactSchemaless compacts the test partition the way mq.topic.compact does for a schemaless topic.
func compactSchemaless(t *testing.T, client listingFilerClient) {
	recordType := schema.RecordTypeBegin().WithField(SW_COLUMN_NAME_VALUE, schema.TypeBytes).RecordTypeEnd()
	recordType = schema.NewRecordTypeBuilder(recordType).
		WithField(SW_COLUMN_NAME_TS, schema.TypeInt64).
		WithField(SW_COLUMN_NAME_KEY, schema.TypeBytes).
		RecordTypeEnd()
	if err := compactTopicPartitionDir(client, compactionTopic.Name, topic.PartitionDir(compactionTopic, compactionPartition), 0, recordType, &operation.StoragePreference{}); err != nil {
		t.Fatal(err)
	}
}

// Timestamps are not ordered across reloads, so a parquet file records the
// lowest and highest of its rows, not its first and last.
func TestCompactionRecordsTheTimestampRangeOfAllRows(t *testing.T) {
	f, client := newCompactionFiler(t)
	f.putTopicConf(t)
	base := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	f.putLogFile(t, base, 0, base.Add(5*time.Second).UnixNano(), base.Add(9*time.Second).UnixNano())
	f.putLogFile(t, base.Add(time.Second), 2, base.Add(time.Second).UnixNano(), base.Add(7*time.Second).UnixNano())
	compactSchemaless(t, client)

	files := f.parquetFiles()
	if len(files) != 1 {
		t.Fatalf("%d parquet files, want 1", len(files))
	}
	tsMin := int64(binary.BigEndian.Uint64(files[0].Extended[mq.ExtendedAttrTimestampMin]))
	tsMax := int64(binary.BigEndian.Uint64(files[0].Extended[mq.ExtendedAttrTimestampMax]))
	if tsMin != base.Add(time.Second).UnixNano() || tsMax != base.Add(9*time.Second).UnixNano() {
		t.Errorf("timestamp range %v..%v, want %v..%v", time.Unix(0, tsMin).UTC(), time.Unix(0, tsMax).UTC(), base.Add(time.Second), base.Add(9*time.Second))
	}
}

// readParquetAtOffsets fetches from offset 0 on through a partition whose older
// offsets are only in its parquet files, as a Kafka fetch does.
func readParquetAtOffsets(t *testing.T, client listingFilerClient, end int64) (got []*filer_pb.LogEntry) {
	lb := log_buffer.NewLogBuffer("test", time.Hour, nil, GenParquetReadFunc(client, compactionTopic, compactionPartition), func() {})
	t.Cleanup(lb.ShutdownLogBuffer)
	if err := lb.InitializeOffsetFromExistingData(func() (int64, error) { return end - 1, nil }); err != nil {
		t.Fatal(err)
	}
	for next := int64(0); next < end; {
		messages, nextOffset, _, _, err := lb.ReadMessagesAtOffset(next, 3, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		if len(messages) == 0 {
			break
		}
		got = append(got, messages...)
		next = nextOffset
	}
	return got
}

// putTenMessages stores offsets 0..9 in two flushed windows.
func (f *compactionFiler) putTenMessages(t *testing.T) {
	base := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC).UnixNano()
	f.putLogFile(t, time.Unix(0, base), 0, base+1, base+2, base+3, base+4, base+5)
	f.putLogFile(t, time.Unix(0, base).Add(time.Second), 5, base+6, base+7, base+8, base+9, base+10)
}

// A parquet file compacted before the _offset column existed is read by its own
// columns, and its rows, which carry no offset, are not placed at any offset.
func TestParquetRowsWithoutOffsetsAreNotPlacedByOffset(t *testing.T) {
	f, client := newCompactionFiler(t)
	f.putTopicConf(t)
	f.putTenMessages(t)
	recordType := schema.RecordTypeBegin().
		WithField(SW_COLUMN_NAME_VALUE, schema.TypeBytes).
		WithField(SW_COLUMN_NAME_TS, schema.TypeInt64).
		WithField(SW_COLUMN_NAME_KEY, schema.TypeBytes).
		RecordTypeEnd()
	parquetSchema, err := schema.ToParquetSchema(compactionTopic.Name, recordType)
	if err != nil {
		t.Fatal(err)
	}
	parquetLevels, err := schema.ToParquetLevels(recordType)
	if err != nil {
		t.Fatal(err)
	}
	partitionDir := topic.PartitionDir(compactionTopic, compactionPartition)
	var logFiles []*filer_pb.Entry
	if err := filer_pb.ReadDirAllEntries(context.Background(), client, util.FullPath(partitionDir), "", func(entry *filer_pb.Entry, isLast bool) error {
		logFiles = append(logFiles, entry)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := writeLogFilesToParquet(client, partitionDir, recordType, logFiles, parquetSchema, parquetLevels, &operation.StoragePreference{}); err != nil {
		t.Fatal(err)
	}
	f.removeLogFiles()

	if got := readParquetAtOffsets(t, client, 10); len(got) != 0 {
		t.Errorf("placed %d rows that record no offset: %v", len(got), got)
	}
	var keys []string
	read := GenParquetReadFunc(client, compactionTopic, compactionPartition)
	if _, _, err := read(log_buffer.NewMessagePosition(1, -2), 0, func(entry *filer_pb.LogEntry) (bool, error) {
		if entry.Offset != -1 {
			t.Errorf("row %q read with offset %d", entry.Key, entry.Offset)
		}
		keys = append(keys, string(entry.Key))
		return false, nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(keys) != 10 || keys[0] != "k0" || keys[9] != "k9" {
		t.Errorf("read rows %v, want k0..k9", keys)
	}
}

// A legacy log file without offsets is compacted apart from files that record
// them, so their rows keep their offsets.
func TestCompactionKeepsOffsetsBesideALegacyLogFile(t *testing.T) {
	f, client := newCompactionFiler(t)
	f.putTopicConf(t)
	base := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	f.putLegacyLogFile(t, base, 100, base.UnixNano()+1, base.UnixNano()+2)
	f.putLogFile(t, base.Add(time.Second), 0, base.UnixNano()+3, base.UnixNano()+4, base.UnixNano()+5, base.UnixNano()+6, base.UnixNano()+7)
	compactSchemaless(t, client)
	f.removeLogFiles()

	got := readParquetAtOffsets(t, client, 5)
	if len(got) != 5 {
		t.Fatalf("read %d records by offset, want 5: %v", len(got), got)
	}
	for i, entry := range got {
		if entry.Offset != int64(i) || string(entry.Key) != fmt.Sprintf("k%d", i) {
			t.Errorf("record %d: offset %d key %q", i, entry.Offset, entry.Key)
		}
	}
}

// A schemaless topic's parquet rows keep their offsets and values, so a fetch by
// offset returns every record at its own offset with the bytes it was published with.
func TestCompactedSchemalessRowsKeepTheirOffsets(t *testing.T) {
	f, client := newCompactionFiler(t)
	f.putTopicConf(t)
	f.putTenMessages(t)
	compactSchemaless(t, client)
	f.removeLogFiles()

	got := readParquetAtOffsets(t, client, 10)
	if len(got) != 10 {
		t.Fatalf("read %d records, want 10: %v", len(got), got)
	}
	for i, entry := range got {
		if entry.Offset != int64(i) || string(entry.Key) != fmt.Sprintf("k%d", i) || string(entry.Data) != fmt.Sprintf("value-%d", i) {
			t.Errorf("record %d: offset %d key %q data %q", i, entry.Offset, entry.Key, entry.Data)
		}
	}
}

// A schematized topic's compacted message reads back as its log held it: the record without the
// columns compaction added, and no key where it had none
func TestCompactedRecordsReadAsProduced(t *testing.T) {
	f, client := newCompactionFiler(t)
	recordType := schema.RecordTypeBegin().WithField("name", schema.TypeString).RecordTypeEnd()
	conf, err := protojson.Marshal(&mq_pb.ConfigureTopicResponse{MessageRecordType: recordType})
	if err != nil {
		t.Fatal(err)
	}
	f.entries[compactionTopic.Dir()+"/topic.conf"] = &filer_pb.Entry{Name: "topic.conf", Content: conf, Attributes: &filer_pb.FuseAttributes{}}
	record := &schema_pb.RecordValue{Fields: map[string]*schema_pb.Value{"name": {Kind: &schema_pb.Value_StringValue{StringValue: "ann"}}}}
	data, err := proto.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	f.putLogEntries(t, start,
		&filer_pb.LogEntry{TsNs: start.UnixNano() + 1, Data: data, Offset: 0},
		&filer_pb.LogEntry{TsNs: start.UnixNano() + 2, Key: []byte("k1"), Data: data, Offset: 1})
	// as mq.topic.compact calls it
	compactType := schema.NewRecordTypeBuilder(schema.RecordTypeBegin().WithField("name", schema.TypeString).RecordTypeEnd()).
		WithField(SW_COLUMN_NAME_TS, schema.TypeInt64).
		WithField(SW_COLUMN_NAME_KEY, schema.TypeBytes).
		RecordTypeEnd()
	if err := compactTopicPartitionDir(client, compactionTopic.Name, topic.PartitionDir(compactionTopic, compactionPartition), 0, compactType, &operation.StoragePreference{}); err != nil {
		t.Fatal(err)
	}
	f.removeLogFiles()

	var keys [][]byte
	read := GenMergedReadFunc(client, filer.NewFilerChunkLocator(client), compactionTopic, compactionPartition, nil)
	if _, _, err := read(log_buffer.NewMessagePositionFromOffset(0), 0, func(entry *filer_pb.LogEntry) (bool, error) {
		got := &schema_pb.RecordValue{}
		if err := proto.Unmarshal(entry.Data, got); err != nil || !proto.Equal(got, record) {
			t.Errorf("offset %d: record %v (%v), want %v", entry.Offset, got, err, record)
		}
		keys = append(keys, entry.Key)
		return false, nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(keys) != 2 || keys[0] != nil || string(keys[1]) != "k1" {
		t.Errorf("keys %#v, want none and k1", keys)
	}
}

// Only a publisher's close marker, an entry with neither key nor value, is
// left out of parquet: a keyless message, a message without a value, and a
// value that happens to parse as a control message are data.
func TestCompactionKeepsKeylessAndValuelessMessages(t *testing.T) {
	// a JSON string whose bytes parse as a DataMessage carrying a Ctrl
	jsonString := []byte(`" ` + strings.Repeat("h1", 15) + `h"`)
	if parsed := (&mq_pb.DataMessage{}); proto.Unmarshal(jsonString, parsed) != nil || parsed.Ctrl == nil {
		t.Fatalf("%s does not parse as a control message", jsonString)
	}
	f, client := newCompactionFiler(t)
	f.putTopicConf(t)
	base := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC).UnixNano()
	f.putLogEntries(t, time.Unix(0, base),
		&filer_pb.LogEntry{TsNs: base + 1, Data: []byte("keyless"), Offset: 0},
		&filer_pb.LogEntry{TsNs: base + 2, Key: []byte("tombstone"), Offset: 1},
		&filer_pb.LogEntry{TsNs: base + 3, Key: []byte("json"), Data: jsonString, Offset: 2},
		&filer_pb.LogEntry{TsNs: base + 4, Offset: 3}, // a close marker an older broker logged
		&filer_pb.LogEntry{TsNs: base + 5, Key: []byte("k4"), Data: []byte("value-4"), Offset: 4})
	compactSchemaless(t, client)
	f.removeLogFiles()

	var got []string
	for _, entry := range readParquetAtOffsets(t, client, 5) {
		got = append(got, fmt.Sprintf("%d:%s:%s", entry.Offset, entry.Key, entry.Data))
	}
	want := []string{"0::keyless", "1:tombstone:", "2:json:" + string(jsonString), "4:k4:value-4"}
	if !slices.Equal(got, want) {
		t.Errorf("read %q, want %q", got, want)
	}
}

// compactNames compacts the test partition of a topic of records with a name, after storing bytes
// as the data of the messages from offset on, keyed k<offset>.
func compactNames(t *testing.T, client listingFilerClient) error {
	recordType := &schema_pb.RecordType{Fields: []*schema_pb.Field{{Name: "name", Type: schema.TypeString}}}
	recordType = schema.NewRecordTypeBuilder(recordType).
		WithField(SW_COLUMN_NAME_TS, schema.TypeInt64).
		WithField(SW_COLUMN_NAME_KEY, schema.TypeBytes).
		RecordTypeEnd()
	return compactTopicPartitionDir(client, compactionTopic.Name, topic.PartitionDir(compactionTopic, compactionPartition), 0, recordType, &operation.StoragePreference{})
}

func (f *compactionFiler) putMessages(t *testing.T, offset int64, data ...[]byte) {
	start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC).Add(time.Duration(offset) * time.Second)
	var entries []*filer_pb.LogEntry
	for i, value := range data {
		entries = append(entries, &filer_pb.LogEntry{TsNs: start.UnixNano() + int64(i), Key: fmt.Appendf(nil, "k%d", offset+int64(i)), Data: value, Offset: offset + int64(i)})
	}
	f.putLogEntries(t, start, entries...)
}

func nameRecord(t *testing.T, name string) []byte {
	data, err := proto.Marshal(&schema_pb.RecordValue{Fields: map[string]*schema_pb.Value{"name": {Kind: &schema_pb.Value_StringValue{StringValue: name}}}})
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// A message parquet would lose, bytes that are not a record of the topic or a deletion, ends the
// compaction there: its file and the later ones stay logs, where reads find them.
func TestCompactionStopsAtWhatParquetWouldLose(t *testing.T) {
	for name, message := range map[string][]byte{
		"not a record":                  []byte("raw text"),
		"parses as a record of another": {0x0a, 0x05, 0x0a, 0x03, 'b', 'o', 'b'}, // a field "bob"
		"a deletion":                    nil,
	} {
		f, client := newCompactionFiler(t)
		f.putTopicConf(t)
		f.putMessages(t, 0, nameRecord(t, "a"), nameRecord(t, "b"))
		f.putMessages(t, 2, message)
		f.putMessages(t, 3, nameRecord(t, "c"))

		for run := range 2 {
			err := compactNames(t, client)
			// the message names the file and the offset, and quotes no key
			if err == nil || !strings.Contains(err.Error(), "offset 2") || strings.Contains(err.Error(), "k2") {
				t.Fatalf("%s, run %d: %v, want the message at offset 2", name, run, err)
			}
			files := f.parquetFiles()
			if len(files) != 1 {
				t.Fatalf("%s, run %d: %d parquet files, want 1", name, run, len(files))
			}
			var sources []string
			if err := json.Unmarshal(files[0].Extended[mq.ExtendedAttrSources], &sources); err != nil || len(sources) != 1 {
				t.Errorf("%s, run %d: parquet made from %v (%v), want the file of offsets 0 and 1", name, run, sources, err)
			}
		}
	}
}

// A partition that cannot be compacted does not stop the next one.
func TestCompactionGoesOnPastAFailedPartition(t *testing.T) {
	f, client := newCompactionFiler(t)
	f.putTopicConf(t)
	partitionDir := topic.PartitionDir(compactionTopic, compactionPartition)
	versionDir, version := path.Split(path.Dir(partitionDir))
	f.entries[versionDir+version] = &filer_pb.Entry{Name: version, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
	for _, name := range []string{"0000-1260", path.Base(partitionDir)} {
		f.entries[versionDir+version+"/"+name] = &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
	}
	// the first partition holds a log file whose chunk is gone
	f.putMessages(t, 0, nameRecord(t, "lost"))
	for key, entry := range f.entries {
		if path.Dir(key) == partitionDir {
			delete(f.entries, key)
			delete(f.blobs, "/"+entry.Chunks[0].FileId)
			f.entries[versionDir+version+"/0000-1260/"+entry.Name] = entry
		}
	}
	f.putMessages(t, 1, nameRecord(t, "e"))

	recordType := schema.NewRecordTypeBuilder(&schema_pb.RecordType{Fields: []*schema_pb.Field{{Name: "name", Type: schema.TypeString}}}).
		WithField(SW_COLUMN_NAME_TS, schema.TypeInt64).
		WithField(SW_COLUMN_NAME_KEY, schema.TypeBytes).
		RecordTypeEnd()
	err := CompactTopicPartitions(client, compactionTopic, 0, recordType, &operation.StoragePreference{})
	if err == nil || !strings.Contains(err.Error(), "0000-1260") {
		t.Errorf("error %v, want the first partition's", err)
	}
	if files := f.parquetFiles(); len(files) != 1 {
		t.Errorf("%d parquet files, want the second partition's", len(files))
	}
}

// A record with a part parquet has no column for, or that it would give back otherwise, stays a log;
// the copies of a key's fields, which the key column holds, do not
func TestCompactionKeepsRecordsParquetCannotHold(t *testing.T) {
	list := func(element *schema_pb.Type) *schema_pb.Type {
		return &schema_pb.Type{Kind: &schema_pb.Type_ListType{ListType: &schema_pb.ListType{ElementType: element}}}
	}
	item := &schema_pb.RecordType{Fields: []*schema_pb.Field{{Name: "sku", Type: schema.TypeString}, {Name: "codes", Type: list(schema.TypeString)}}}
	record := &schema_pb.Type{Kind: &schema_pb.Type_RecordType{RecordType: item}}
	fields := []*schema_pb.Field{
		{Name: "name", Type: schema.TypeString}, {Name: "age", Type: schema.TypeInt32},
		{Name: "tags", Type: list(schema.TypeString)}, {Name: "addr", Type: record}, {Name: "at", Type: schema.TypeTimestamp},
	}

	str := func(v string) *schema_pb.Value {
		return &schema_pb.Value{Kind: &schema_pb.Value_StringValue{StringValue: v}}
	}
	rec := func(fields map[string]*schema_pb.Value) *schema_pb.Value {
		return &schema_pb.Value{Kind: &schema_pb.Value_RecordValue{RecordValue: &schema_pb.RecordValue{Fields: fields}}}
	}
	values := func(v ...*schema_pb.Value) *schema_pb.Value {
		return &schema_pb.Value{Kind: &schema_pb.Value_ListValue{ListValue: &schema_pb.ListValue{Values: v}}}
	}
	id := &schema_pb.Value{Kind: &schema_pb.Value_Int64Value{Int64Value: 5}}
	other := &schema_pb.Value{Kind: &schema_pb.Value_Int64Value{Int64Value: 7}}
	// a field 99 this build does not know
	unknown := func(m proto.Message) { m.ProtoReflect().SetUnknown(protoreflect.RawFields{0x98, 0x06, 0x01}) }
	extraValue := str("a")
	unknown(extraValue)
	onlyUnknown := &schema_pb.Value{}
	unknown(onlyUnknown)
	stamp := &schema_pb.TimestampValue{TimestampMicros: 1, IsUtc: true}
	unknown(stamp)
	nested := rec(map[string]*schema_pb.Value{"sku": str("s"), "codes": values(str("c"))})
	unknown(nested.GetRecordValue())
	keyRecord, err := proto.Marshal(&schema_pb.RecordValue{Fields: map[string]*schema_pb.Value{"id": id}})
	if err != nil {
		t.Fatal(err)
	}
	// each case changes a record that sets every field: a nil value leaves the field out
	for _, c := range []struct {
		name    string
		key     []byte
		changes map[string]*schema_pb.Value
		kept    bool
	}{
		{"declared fields", nil, nil, true},
		{"a left out scalar", nil, map[string]*schema_pb.Value{"age": nil}, true},
		{"a left out record", nil, map[string]*schema_pb.Value{"addr": nil}, false},
		{"a left out list", nil, map[string]*schema_pb.Value{"tags": nil}, false},
		{"a left out nested list", nil, map[string]*schema_pb.Value{"addr": rec(map[string]*schema_pb.Value{"sku": str("s")})}, false},
		{"a null record", nil, map[string]*schema_pb.Value{"addr": {}}, false},
		{"an empty list", nil, map[string]*schema_pb.Value{"tags": values()}, false},
		{"a null list", nil, map[string]*schema_pb.Value{"tags": {}}, false},
		{"a null in a list", nil, map[string]*schema_pb.Value{"tags": values(&schema_pb.Value{}, str("x"))}, false},
		{"unknown bytes in a value", nil, map[string]*schema_pb.Value{"name": extraValue}, false},
		{"a value of unknown bytes alone", nil, map[string]*schema_pb.Value{"age": onlyUnknown}, false},
		{"a timestamp", nil, map[string]*schema_pb.Value{"at": {Kind: &schema_pb.Value_TimestampValue{TimestampValue: &schema_pb.TimestampValue{TimestampMicros: 1, IsUtc: true}}}}, true},
		{"unknown bytes in a timestamp", nil, map[string]*schema_pb.Value{"at": {Kind: &schema_pb.Value_TimestampValue{TimestampValue: stamp}}}, false},
		{"unknown bytes in a nested record", nil, map[string]*schema_pb.Value{"addr": nested}, false},
		{"the key's fields", keyRecord, map[string]*schema_pb.Value{"key_id": id}, true},
		{"a key_ field beside a framed key", []byte{0, 0, 0, 0, 1, 10}, map[string]*schema_pb.Value{"key_id": id}, false},
		{"another field", nil, map[string]*schema_pb.Value{"extra": str("e")}, false},
		{"a key_ field the key does not have", []byte("plain"), map[string]*schema_pb.Value{"key_id": id}, false},
		{"a key_ field with another value than the key's", keyRecord, map[string]*schema_pb.Value{"key_id": other}, false},
		{"text in an int column", nil, map[string]*schema_pb.Value{"age": str("abc")}, false},
		{"another nested field", nil, map[string]*schema_pb.Value{"addr": rec(map[string]*schema_pb.Value{"sku": str("s"), "codes": values(str("c")), "extra": str("e")})}, false},
		{"text for a record", nil, map[string]*schema_pb.Value{"addr": str("x")}, false},
		{"text for a list", nil, map[string]*schema_pb.Value{"tags": str("x")}, false},
		{"a list of records", nil, map[string]*schema_pb.Value{"items": values(nested)}, false},
	} {
		recordFields := map[string]*schema_pb.Value{"name": str("a"), "age": id, "tags": values(str("x")), "addr": rec(map[string]*schema_pb.Value{"sku": str("s"), "codes": values(str("c"))})}
		recordType := &schema_pb.RecordType{Fields: slices.Clone(fields)}
		for name, value := range c.changes {
			if value == nil {
				delete(recordFields, name)
				continue
			}
			recordFields[name] = value
		}
		if _, found := c.changes["items"]; found {
			recordType.Fields = append(recordType.Fields, &schema_pb.Field{Name: "items", Type: list(record)})
		}
		recordType = schema.NewRecordTypeBuilder(recordType).WithField(SW_COLUMN_NAME_TS, schema.TypeInt64).WithField(SW_COLUMN_NAME_KEY, schema.TypeBytes).RecordTypeEnd()
		f, client := newCompactionFiler(t)
		f.putTopicConf(t)
		data, err := proto.Marshal(&schema_pb.RecordValue{Fields: recordFields})
		if err != nil {
			t.Fatal(err)
		}
		start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
		f.putLogEntries(t, start, &filer_pb.LogEntry{TsNs: start.UnixNano(), Key: c.key, Data: data})
		err = compactTopicPartitionDir(client, compactionTopic.Name, topic.PartitionDir(compactionTopic, compactionPartition), 0, recordType, &operation.StoragePreference{})
		if compacted := len(f.parquetFiles()) == 1; compacted != c.kept || (err == nil) != c.kept {
			t.Errorf("%s: compacted %v, error %v, want compacted %v", c.name, compacted, err, c.kept)
		}
	}
}

// Files are compacted in offset order, so none above the one that ends the run is written first
func TestCompactionStopsBeforeHigherOffsets(t *testing.T) {
	f, client := newCompactionFiler(t)
	f.putTopicConf(t)
	// the clock stepped back: the file of offset 1 is named before the file of offset 0
	start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	f.putLogEntries(t, start, &filer_pb.LogEntry{TsNs: start.UnixNano(), Data: nameRecord(t, "b"), Offset: 1})
	f.putLogEntries(t, start.Add(time.Second), &filer_pb.LogEntry{TsNs: start.UnixNano(), Key: []byte("k"), Offset: 0})
	for _, entry := range f.entries {
		entry.Attributes.FileSize = 100 << 20 // each file fills a group of its own
	}
	if err := compactNames(t, client); err == nil || !strings.Contains(err.Error(), "offset 0") {
		t.Fatalf("%v, want the deletion at offset 0", err)
	}
	if files := f.parquetFiles(); len(files) != 0 {
		t.Errorf("wrote %s, which holds offsets above the deletion", files[0].Name)
	}
}

// putLegacyEntry stores a window flushed without offsets, named by its start second alone
func (f *compactionFiler) putLegacyEntry(t *testing.T, at time.Time, entry *filer_pb.LogEntry) {
	f.putLogEntries(t, at, entry)
	dir := topic.PartitionDir(compactionTopic, compactionPartition) + "/"
	stored := f.entries[dir+topic.LogFileName(at, entry.Offset)]
	delete(f.entries, dir+stored.Name)
	stored.Name, stored.Extended = at.Format(topic.TIME_FORMAT), nil
	f.entries[dir+stored.Name] = stored
}

// Offset order can compact a file named after a legacy file before it: a retry must still report the
// legacy file that stopped the run
func TestCompactionRetriesALegacyFileNamedBetweenOthers(t *testing.T) {
	f, client := newCompactionFiler(t)
	f.putTopicConf(t)
	start := time.Date(2026, 11, 30, 10, 0, 5, 0, time.UTC)
	later := start.Add(15 * time.Second).UnixNano()
	// by name: offsets 10, the legacy file, offsets 0; by offset the last comes first
	f.putLogEntries(t, start, &filer_pb.LogEntry{TsNs: later, Data: nameRecord(t, "c"), Offset: 10})
	f.putLegacyEntry(t, start.Add(5*time.Second), &filer_pb.LogEntry{TsNs: later, Data: []byte("raw text"), Offset: 5})
	f.putLogEntries(t, start.Add(15*time.Second), &filer_pb.LogEntry{TsNs: later, Data: nameRecord(t, "a"), Offset: 0})
	for run := range 2 {
		if err := compactNames(t, client); err == nil || !strings.Contains(err.Error(), start.Add(5*time.Second).Format(topic.TIME_FORMAT)+" ") {
			t.Fatalf("run %d: %v, want the legacy file", run, err)
		}
	}
}

// A retried compaction reports the same legacy file again: what it wrote before the stop must not
// pass for that file by the time of its newest row
func TestCompactionRetriesAStoppedLegacyFile(t *testing.T) {
	f, client := newCompactionFiler(t)
	f.putTopicConf(t)
	// windows flushed without offsets, each named by its start second alone
	start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	for i, data := range [][]byte{nameRecord(t, "a"), []byte("raw text")} {
		at := start.Add(time.Duration(i) * 10 * time.Second)
		f.putLegacyEntry(t, at, &filer_pb.LogEntry{TsNs: start.Add(20 * time.Second).UnixNano(), Data: data, Offset: int64(i)})
	}
	for run := range 2 {
		if err := compactNames(t, client); err == nil || !strings.Contains(err.Error(), start.Add(10*time.Second).Format(topic.TIME_FORMAT)) {
			t.Fatalf("run %d: %v, want the second file", run, err)
		}
	}
}

// A callback that says it is done stops a read of compacted rows too.
func TestParquetReadStopsWhenTheCallbackIsDone(t *testing.T) {
	f, client := newCompactionFiler(t)
	f.putTopicConf(t)
	f.putTenMessages(t)
	compactSchemaless(t, client)
	f.removeLogFiles()

	var keys []string
	_, isDone, err := GenMergedReadFunc(client, filer.NewFilerChunkLocator(client), compactionTopic, compactionPartition, nil)(log_buffer.NewMessagePosition(1, -2), 0, func(entry *filer_pb.LogEntry) (bool, error) {
		keys = append(keys, string(entry.Key))
		return len(keys) == 3, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 3 || !isDone {
		t.Errorf("read %v done %v, want three rows and done", keys, isDone)
	}
}

func readParquetTimestamps(t *testing.T, read log_buffer.LogReadFromDiskFuncType, startTsNs, stopTsNs int64) (got []int64) {
	t.Helper()
	if _, _, err := read(log_buffer.NewMessagePosition(startTsNs, -2), stopTsNs, func(entry *filer_pb.LogEntry) (bool, error) {
		got = append(got, entry.TsNs)
		return false, nil
	}); err != nil {
		t.Fatal(err)
	}
	return got
}

// A parquet file is named after its first source log, which can start seconds before
// rows it holds; a timestamp resume after its name still reads those rows, and rows
// out of time order are each kept or dropped by the stop time.
func TestParquetReadResumesInsideAnEarlierFile(t *testing.T) {
	f, client := newCompactionFiler(t)
	f.putTopicConf(t)
	base := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	at := func(sec int) int64 { return base.Add(time.Duration(sec) * time.Second).UnixNano() }
	f.putLogFile(t, base, 0, at(5), at(9))
	f.putLogFile(t, base.Add(time.Second), 2, at(1), at(7))
	compactSchemaless(t, client)
	f.removeLogFiles()
	read := GenParquetReadFunc(client, compactionTopic, compactionPartition)

	// once from cold and once with the reader having listed the partition before
	for range 2 {
		if got, want := readParquetTimestamps(t, read, at(6), 0), []int64{at(9), at(7)}; !slices.Equal(got, want) {
			t.Errorf("resumed at 6s, read %v, want %v", got, want)
		}
	}
	if got, want := readParquetTimestamps(t, read, 1, at(8)), []int64{at(5), at(1), at(7)}; !slices.Equal(got, want) {
		t.Errorf("stopping at 8s read %v, want %v", got, want)
	}
}

// The stop time is inclusive, as for log files: a row at it is read, and so is a
// file whose first row is at it.
func TestParquetReadIncludesARowAtTheStopTime(t *testing.T) {
	f, client := newCompactionFiler(t)
	f.putTopicConf(t)
	base := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	at := func(sec int) int64 { return base.Add(time.Duration(sec) * time.Second).UnixNano() }
	f.putLogFile(t, base, 0, at(1), at(5), at(9))
	compactSchemaless(t, client)
	f.removeLogFiles()
	read := GenParquetReadFunc(client, compactionTopic, compactionPartition)

	if got, want := readParquetTimestamps(t, read, 1, at(5)), []int64{at(1), at(5)}; !slices.Equal(got, want) {
		t.Errorf("stopping at 5s read %v, want %v", got, want)
	}
	if got, want := readParquetTimestamps(t, read, 1, at(1)), []int64{at(1)}; !slices.Equal(got, want) {
		t.Errorf("stopping at the file's first row read %v, want %v", got, want)
	}
}

// putWindows stores count offsets from first in windows of size, one second apart.
func (f *compactionFiler) putWindows(t *testing.T, first, count, size int) {
	base := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	for start := first; start < first+count; start += size {
		var tsNs []int64
		for o := start; o < start+size; o++ {
			tsNs = append(tsNs, base.UnixNano()+int64(o))
		}
		f.putLogFile(t, base.Add(time.Duration(start/size)*time.Second), int64(start), tsNs...)
	}
}

// fetchOffsets fetches through the broker's merged reader as a Kafka fetch does.
func fetchOffsets(t *testing.T, client listingFilerClient, end, start int64) (got []int64) {
	t.Helper()
	lb := log_buffer.NewLogBuffer("test", time.Hour, nil, GenMergedReadFunc(client, filer.NewFilerChunkLocator(client), compactionTopic, compactionPartition, nil), func() {})
	t.Cleanup(lb.ShutdownLogBuffer)
	if err := lb.InitializeOffsetFromExistingData(func() (int64, error) { return end - 1, nil }); err != nil {
		t.Fatal(err)
	}
	messages, _, _, _, err := lb.ReadMessagesAtOffset(start, 3, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range messages {
		got = append(got, m.Offset)
	}
	return got
}

// A fetch fills a whole disk chunk around its offset and stops after as many entries
// outside it; rows of compacted files below the offset must not count toward that.
func TestFetchFromCompactedFilesPastTheirFirstChunk(t *testing.T) {
	f, client := newCompactionFiler(t)
	f.putTopicConf(t)
	f.putWindows(t, 0, 2000, 500)
	compactSchemaless(t, client)
	f.removeLogFiles()

	if got := fetchOffsets(t, client, 2000, 1000); !slices.Equal(got, []int64{1000, 1001, 1002}) {
		t.Errorf("fetch at 1000 returned %v", got)
	}
}

// Compaction turns the oldest windows into parquet, so a fetch of them must reach the
// parquet files before later log files fill up the chunk's allowance of other offsets.
func TestFetchFromCompactedFilesBelowTheLogFiles(t *testing.T) {
	f, client := newCompactionFiler(t)
	f.putTopicConf(t)
	f.putWindows(t, 0, 1000, 500)
	compactSchemaless(t, client)
	f.removeLogFiles()
	f.putWindows(t, 1000, 1000, 500)

	for _, start := range []int64{0, 500, 1000, 1999} {
		want := offsetsFrom(start, min(start+3, 2000))
		if got := fetchOffsets(t, client, 2000, start); !slices.Equal(got, want) {
			t.Errorf("fetch at %d returned %v, want %v", start, got, want)
		}
	}
}

// Compaction leaves a parquet file's source logs in place until retention removes
// them, so a merged offset read must not deliver their offsets a second time.
func TestMergedOffsetReadDeliversCompactedOffsetsOnce(t *testing.T) {
	f, client := newCompactionFiler(t)
	f.putTopicConf(t)
	f.putWindows(t, 0, 1000, 500)
	compactSchemaless(t, client)
	f.putWindows(t, 1000, 1000, 500)

	for _, start := range []int64{0, 700} {
		var got []int64
		if _, _, err := GenMergedReadFunc(client, filer.NewFilerChunkLocator(client), compactionTopic, compactionPartition, nil)(log_buffer.NewMessagePositionFromOffset(start), 0, func(entry *filer_pb.LogEntry) (bool, error) {
			got = append(got, entry.Offset)
			return false, nil
		}); err != nil {
			t.Fatal(err)
		}
		if want := offsetsFrom(start, 2000); !slices.Equal(got, want) {
			t.Errorf("read from %d delivered %d offsets, want %d once each in order", start, len(got), len(want))
		}
	}
	// the source logs still hold these offsets, so they are read as written
	var first *filer_pb.LogEntry
	if _, _, err := GenMergedReadFunc(client, filer.NewFilerChunkLocator(client), compactionTopic, compactionPartition, nil)(log_buffer.NewMessagePositionFromOffset(0), 0, func(entry *filer_pb.LogEntry) (bool, error) {
		first = entry
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if first == nil || first.Offset != 0 || string(first.Data) != "value-0" {
		t.Errorf("read %v at offset 0, want the logged value-0", first)
	}
	for _, start := range []int64{0, 500, 1000, 1999} {
		want := offsetsFrom(start, min(start+3, 2000))
		if got := fetchOffsets(t, client, 2000, start); !slices.Equal(got, want) {
			t.Errorf("fetch at %d returned %v, want %v", start, got, want)
		}
	}
}

// A keyless message is in its log and in its parquet row; the merged read
// delivers it once.
func TestMergedOffsetReadDeliversAKeylessMessageOnce(t *testing.T) {
	f, client := newCompactionFiler(t)
	f.putTopicConf(t)
	base := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC).UnixNano()
	f.putLogEntries(t, time.Unix(0, base),
		&filer_pb.LogEntry{TsNs: base + 1, Data: []byte("keyless"), Offset: 0},
		&filer_pb.LogEntry{TsNs: base + 2, Key: []byte("k1"), Data: []byte("value-1"), Offset: 1},
		&filer_pb.LogEntry{TsNs: base + 3, Key: []byte("k2"), Data: []byte("value-2"), Offset: 2})
	compactSchemaless(t, client)
	if len(f.parquetFiles()) != 1 {
		t.Fatalf("%d parquet files, want 1", len(f.parquetFiles()))
	}

	var got []string
	if _, _, err := GenMergedReadFunc(client, filer.NewFilerChunkLocator(client), compactionTopic, compactionPartition, nil)(log_buffer.NewMessagePositionFromOffset(0), 0, func(entry *filer_pb.LogEntry) (bool, error) {
		got = append(got, fmt.Sprintf("%d:%s", entry.Offset, entry.Data))
		return false, nil
	}); err != nil {
		t.Fatal(err)
	}
	if want := []string{"0:keyless", "1:value-1", "2:value-2"}; !slices.Equal(got, want) {
		t.Errorf("read %v, want %v", got, want)
	}
}

// A topic whose schema cannot be laid out as parquet fails a read that reaches
// parquet, rather than calling a reader that was never built.
func TestMergedReadFailsWhenParquetCannotBeSetUp(t *testing.T) {
	f, client := newCompactionFiler(t)
	conf, err := protojson.Marshal(&mq_pb.ConfigureTopicResponse{
		MessageRecordType: &schema_pb.RecordType{Fields: []*schema_pb.Field{{Name: "v", Type: &schema_pb.Type{}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	f.entries[compactionTopic.Dir()+"/topic.conf"] = &filer_pb.Entry{Name: "topic.conf", Content: conf, Attributes: &filer_pb.FuseAttributes{}}

	read := GenMergedReadFunc(client, filer.NewFilerChunkLocator(client), compactionTopic, compactionPartition, nil)
	_, _, err = read(log_buffer.NewMessagePositionFromOffset(0), 0, func(*filer_pb.LogEntry) (bool, error) { return false, nil })
	if err == nil {
		t.Fatal("a read reaching parquet with an unusable schema returned no error")
	}
}

// A topic.conf read failing when the reader is built fails the reads that need
// parquet until it succeeds, rather than finding no compacted rows: a sealed
// partition's reader would otherwise skip them to the high water mark.
func TestMergedReadRetriesATopicConfReadThatFailed(t *testing.T) {
	f, client := newCompactionFiler(t)
	f.putTopicConf(t)
	f.putWindows(t, 0, 1000, 500)
	compactSchemaless(t, client)
	f.removeLogFiles()
	f.putWindows(t, 1000, 1000, 500)

	f.mu.Lock()
	f.failConfReads = 1
	f.mu.Unlock()
	read, cache := GenMergedReadFunc(client, filer.NewFilerChunkLocator(client), compactionTopic, compactionPartition, nil), log_buffer.NewDiskChunkCache()
	if messages, next, end, err := log_buffer.ReadFlushedMessagesAtOffset(read, cache, 0, 2000, 0, 3, 1<<20); err == nil {
		t.Fatalf("read with topic.conf unreadable: %d messages, next %d, end %v; want an error", len(messages), next, end)
	}
	messages, _, _, err := log_buffer.ReadFlushedMessagesAtOffset(read, cache, 0, 2000, 0, 3, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	var got []int64
	for _, m := range messages {
		got = append(got, m.Offset)
	}
	if !slices.Equal(got, []int64{0, 1, 2}) {
		t.Errorf("read once topic.conf is back: %v, want [0 1 2]", got)
	}
}

// Log files named out of offset order, as under clock skew, compact into rows in offset
// order, so an offset read delivers them in order and a stop returns the next offset.
func TestCompactionWritesRowsInOffsetOrder(t *testing.T) {
	f, client := newCompactionFiler(t)
	f.putTopicConf(t)
	base := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	at := func(sec int) int64 { return base.Add(time.Duration(sec) * time.Second).UnixNano() }
	f.putLogFile(t, base, 2, at(1), at(2))
	f.putLogFile(t, base.Add(time.Second), 0, at(3), at(4))
	compactSchemaless(t, client)
	f.removeLogFiles()

	var got []int64
	position, isDone, err := GenParquetReadFunc(client, compactionTopic, compactionPartition)(log_buffer.NewMessagePositionFromOffset(0), 0, func(entry *filer_pb.LogEntry) (bool, error) {
		got = append(got, entry.Offset)
		return len(got) == 2, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []int64{0, 1}) || !isDone || position.Offset != 2 {
		t.Errorf("read %v done %v, next offset %d; want [0 1] done, next offset 2", got, isDone, position.Offset)
	}
}

// A log file whose last record is cut short fails the read instead of ending
// after the records before it: compaction deletes the files it read.
func TestIterateLogEntriesRefusesAFileCutShort(t *testing.T) {
	f, client := newCompactionFiler(t)
	base := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	f.putLogFile(t, base, 0, base.UnixNano(), base.UnixNano()+1)
	entry := f.entries[topic.PartitionDir(compactionTopic, compactionPartition)+"/"+topic.LogFileName(base, 0)]
	chunk := entry.Chunks[0]
	f.blobs["/"+chunk.FileId] = f.blobs["/"+chunk.FileId][:chunk.Size-3]
	chunk.Size -= 3
	entry.Attributes.FileSize = chunk.Size

	var got []int64
	err := IterateLogEntries(client, entry, func(logEntry *filer_pb.LogEntry) error {
		got = append(got, logEntry.Offset)
		return nil
	})
	if err == nil {
		t.Fatalf("read %v and no error from a file whose last record is cut short", got)
	}
}

// The volume servers of a filer run with -encryptVolumeData hold no plaintext,
// so a compacted parquet file is encrypted there too, and reads back by the
// keys its entry holds.
func TestCompactionFollowsTheFilersCipher(t *testing.T) {
	for _, encrypt := range []bool{false, true} {
		t.Run(fmt.Sprintf("encrypt=%v", encrypt), func(t *testing.T) {
			f, client := newCompactionFiler(t)
			f.configuration = &filer_pb.GetFilerConfigurationResponse{Cipher: encrypt}
			f.putTopicConf(t)
			f.putTenMessages(t)
			compactSchemaless(t, client)

			files := f.parquetFiles()
			if len(files) != 1 || len(files[0].GetChunks()) == 0 {
				t.Fatalf("got %d parquet files, want 1 with chunks", len(files))
			}
			var stored []byte
			for _, chunk := range files[0].Chunks {
				if got := len(chunk.CipherKey) > 0; got != encrypt {
					t.Errorf("chunk at %d: has a key is %v, want %v", chunk.Offset, got, encrypt)
				}
				f.mu.Lock()
				stored = append(stored, f.blobs["/"+chunk.FileId]...)
				f.mu.Unlock()
			}
			if got := !bytes.Contains(stored, []byte("value-")); got != encrypt {
				t.Errorf("encrypted on the volume server is %v, want %v", got, encrypt)
			}

			f.removeLogFiles()
			checkTenMessages(t, readParquetAtOffsets(t, client, 10))
		})
	}
}

func checkTenMessages(t *testing.T, got []*filer_pb.LogEntry) {
	t.Helper()
	if len(got) != 10 {
		t.Fatalf("read %d records, want 10", len(got))
	}
	for i, entry := range got {
		if entry.Offset != int64(i) || string(entry.Key) != fmt.Sprintf("k%d", i) || string(entry.Data) != fmt.Sprintf("value-%d", i) {
			t.Errorf("record %d: offset %d key %q data %q", i, entry.Offset, entry.Key, entry.Data)
		}
	}
}

// A compaction that cannot learn whether the filer encrypts writes nothing and
// leaves the log files for the next run.
func TestCompactionNeedsTheFilersConfiguration(t *testing.T) {
	f, client := newCompactionFiler(t)
	f.configurationErr = status.Error(codes.Unavailable, "filer is restarting")
	f.putTopicConf(t)
	f.putTenMessages(t)
	recordType := schema.RecordTypeBegin().WithField(SW_COLUMN_NAME_VALUE, schema.TypeBytes).RecordTypeEnd()
	recordType = schema.NewRecordTypeBuilder(recordType).
		WithField(SW_COLUMN_NAME_TS, schema.TypeInt64).
		WithField(SW_COLUMN_NAME_KEY, schema.TypeBytes).
		RecordTypeEnd()
	err := compactTopicPartitionDir(client, compactionTopic.Name, topic.PartitionDir(compactionTopic, compactionPartition), 0, recordType, &operation.StoragePreference{})
	if err == nil || !strings.Contains(err.Error(), "filer is restarting") {
		t.Errorf("compaction: %v, want the filer's error", err)
	}
	if files := f.parquetFiles(); len(files) != 0 {
		t.Errorf("%d parquet files written", len(files))
	}

	f.configurationErr = nil
	compactSchemaless(t, client)
	if files := f.parquetFiles(); len(files) != 1 {
		t.Fatalf("%d parquet files after the retry, want 1", len(files))
	}
	f.removeLogFiles()
	checkTenMessages(t, readParquetAtOffsets(t, client, 10))
}
