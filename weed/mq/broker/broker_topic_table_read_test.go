package broker

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/logstore"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable/topictabletest"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	icebergcatalog "github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

var (
	tieredDay1 = time.Date(2026, 11, 30, 23, 59, 0, 0, time.UTC)
	tieredDay2 = time.Date(2026, 12, 1, 0, 1, 0, 0, time.UTC)
)

// tieredMessage is the message at offset, published on day 1 below offset 6, day 2 from it.
func tieredMessage(t *testing.T, offset int64) *filer_pb.LogEntry {
	t.Helper()
	data, err := proto.Marshal(&schema_pb.RecordValue{Fields: map[string]*schema_pb.Value{
		"id":   {Kind: &schema_pb.Value_Int64Value{Int64Value: offset}},
		"body": {Kind: &schema_pb.Value_StringValue{StringValue: fmt.Sprintf("message %d", offset)}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	day := tieredDay1
	if offset >= 6 {
		day = tieredDay2
	}
	return &filer_pb.LogEntry{Offset: offset, TsNs: day.Add(time.Duration(offset) * time.Second).UnixNano(), Key: fmt.Appendf(nil, "k%d", offset), Data: data}
}

func tieredMessages(t *testing.T, offsets ...int64) (entries []*filer_pb.LogEntry) {
	for _, offset := range offsets {
		entries = append(entries, tieredMessage(t, offset))
	}
	return entries
}

// putTieredLogFile stores entries as one flushed log file of the test partition.
func (f *fencingFiler) putTieredLogFile(t *testing.T, entries ...*filer_pb.LogEntry) string {
	t.Helper()
	data, extended := topictabletest.EncodeLogFile(t, entries...)
	fileID := fmt.Sprintf("3,%02x01637037d6", entries[0].Offset)
	f.mu.Lock()
	f.chunks[fileID] = data
	f.mu.Unlock()
	name := topic.LogFileName(time.Unix(0, entries[0].TsNs), entries[0].Offset)
	f.put(topic.PartitionDir(fenceTestTopic, fenceTestPartition)+"/"+name, &filer_pb.Entry{
		Name:       name,
		Chunks:     []*filer_pb.FileChunk{{FileId: fileID, Size: uint64(len(data))}},
		Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(data)), Mtime: time.Now().Unix(), Crtime: time.Now().Unix()},
		Extended:   extended,
	})
	return name
}

// tieredPartition is the test partition of a topic whose table holds offsets
// 2..9, 5 being a control entry the writer left out, with the high-water mark
// at 10, and whose log files hold 8..11, a crash's leftover straddling the
// mark, and 12..14.
func tieredPartition(t *testing.T) (*fencingFiler, *MessageQueueBroker, *topic.LocalPartition) {
	f, b := newFencingFiler(t)
	tf := topictabletest.StartFiler(t)
	tb := topictabletest.NewTable(t, tf, fenceTestTopic, testRecordType)
	b.topicTables, b.tableFilers = tb.Catalog, tf.FilerClient()
	name := topictable.PartitionName(fenceTestTopic, fenceTestPartition)
	tb.Append(t, map[string]int64{name: 6}, topictabletest.File{Partition: name, Entries: tieredMessages(t, 2, 3, 4)})
	tb.Append(t, map[string]int64{name: 10}, topictabletest.File{Partition: name, Entries: tieredMessages(t, 6, 7, 8, 9)})
	f.putTieredLogFile(t, tieredMessages(t, 8, 9, 10, 11)...)
	f.putTieredLogFile(t, tieredMessages(t, 12, 13, 14)...)
	b.topicCache[fenceTestTopic.String()] = &topicCacheEntry{
		conf:      &mq_pb.ConfigureTopicResponse{MessageRecordType: testRecordType, Table: tb.Ref, BrokerPartitionAssignments: assignments([]topic.Partition{fenceTestPartition}, "127.0.0.1:17777")},
		expiresAt: time.Now().Add(time.Hour),
	}
	return f, b, loadTestPartition(t, b)
}

func loadTestPartition(t *testing.T, b *MessageQueueBroker) *topic.LocalPartition {
	t.Helper()
	b.localTopicManager = topic.NewLocalTopicManager()
	lp := topic.NewLocalPartition(fenceTestPartition, 3600, nil, logstore.GenMergedReadFunc(b, b.chunkLocator(), fenceTestTopic, fenceTestPartition, b.partitionTable(fenceTestTopic, fenceTestPartition)))
	t.Cleanup(lp.Shutdown)
	if err := b.initializePartitionOffsetFromExistingData(context.Background(), lp, fenceTestTopic, fenceTestPartition); err != nil {
		t.Fatal(err)
	}
	b.localTopicManager.AddLocalPartition(fenceTestTopic, lp)
	return lp
}

func fetchTiered(t *testing.T, b *MessageQueueBroker, offset int64) *mq_pb.FetchMessageResponse {
	t.Helper()
	resp, err := b.FetchMessage(context.Background(), &mq_pb.FetchMessageRequest{
		Topic:       fenceTestTopic.ToPbTopic(),
		Partition:   fenceTestPartition.ToPbPartition(),
		StartOffset: offset,
		MaxMessages: 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func fetchedOffsets(t *testing.T, resp *mq_pb.FetchMessageResponse) (offsets []int64) {
	t.Helper()
	for _, m := range resp.Messages {
		want := tieredMessage(t, m.GetOffset())
		var got, wantRecord schema_pb.RecordValue
		if err := proto.Unmarshal(m.Value, &got); err != nil {
			t.Fatal(err)
		}
		_ = proto.Unmarshal(want.Data, &wantRecord)
		if string(m.Key) != string(want.Key) || m.TsNs != want.TsNs || !proto.Equal(&got, &wantRecord) {
			t.Errorf("offset %d: got key %q ts %d %v, want %q %d %v", m.GetOffset(), m.Key, m.TsNs, &got, want.Key, want.TsNs, &wantRecord)
		}
		offsets = append(offsets, m.GetOffset())
	}
	return offsets
}

func TestFetchFromATopicTableAndOnIntoItsLogs(t *testing.T) {
	_, b, lp := tieredPartition(t)
	if start, hwm := lp.LogBuffer.GetLogStartOffset(), lp.LogBuffer.GetHighWaterMark(); start != 2 || hwm != 15 {
		t.Fatalf("log start %d high-water mark %d, want the table's lowest offset 2 and 15", start, hwm)
	}

	for _, c := range []struct {
		name  string
		start int64
		want  []int64
	}{
		{"inside the table", 3, []int64{3, 4, 6, 7, 8, 9, 10, 11, 12, 13, 14}},
		{"at the control entry's gap", 5, []int64{6, 7, 8, 9, 10, 11, 12, 13, 14}},
		{"at the mark", 10, []int64{10, 11, 12, 13, 14}},
		{"inside the logs", 12, []int64{12, 13, 14}},
	} {
		resp := fetchTiered(t, b, c.start)
		if resp.Error != "" {
			t.Fatalf("%s: %s", c.name, resp.Error)
		}
		if got := fetchedOffsets(t, resp); !slices.Equal(got, c.want) {
			t.Errorf("%s: fetched %v, want %v", c.name, got, c.want)
		}
		if resp.NextOffset != 15 || resp.HighWaterMark != 15 || resp.LogStartOffset != 2 {
			t.Errorf("%s: next %d high-water mark %d log start %d", c.name, resp.NextOffset, resp.HighWaterMark, resp.LogStartOffset)
		}
	}

	resp := fetchTiered(t, b, 1)
	if resp.ErrorCode != BrokerErrorOffsetOutOfRange || resp.LogStartOffset != 2 || len(resp.Messages) != 0 {
		t.Errorf("below the table's lowest offset: code %d log start %d %d messages", resp.ErrorCode, resp.LogStartOffset, len(resp.Messages))
	}
	resp = fetchTiered(t, b, 15)
	if resp.Error != "" || len(resp.Messages) != 0 || !resp.EndOfPartition || resp.NextOffset != 15 {
		t.Errorf("at the high-water mark: %+v", resp)
	}
}

// A time read takes the table's rows, then the logs' from the mark, never a
// leftover the logs still hold below it.
func TestReadByTimeFromATopicTableAndOnIntoItsLogs(t *testing.T) {
	_, _, lp := tieredPartition(t)
	var got []int64
	_, _, err := lp.LogBuffer.ReadFromDiskFn(log_buffer.NewMessagePosition(tieredMessage(t, 6).TsNs, -2), 0, func(entry *filer_pb.LogEntry) (bool, error) {
		got = append(got, entry.Offset)
		return false, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := []int64{7, 8, 9, 10, 11, 12, 13, 14}; !slices.Equal(got, want) {
		t.Errorf("read %v, want %v", got, want)
	}
}

// A rollback landing between retention choosing what expired and deleting
// it keeps the groups the table no longer holds, on a live partition and on a
// retired range alike.
func TestRetentionStopsWhenTheTableRollsBack(t *testing.T) {
	retired := generation(2, time.Second.Nanoseconds())[0]
	for name, live := range map[string]bool{"live": true, "retired": false} {
		t.Run(name, func(t *testing.T) {
			f, b := newFencingFiler(t)
			partition := fenceTestPartition
			var p *topic.LocalPartition
			if live {
				p, _ = newFencedPartition(t, b)
			} else {
				b.localTopicManager = topic.NewLocalTopicManager()
				partition = retired
				f.put(topic.PartitionFencePath(fenceTestTopic, retired), fenceAt("127.0.0.1:17777", "1", time.Now().Unix(), true))
			}
			tf := topictabletest.StartFiler(t)
			tb := topictabletest.NewTable(t, tf, fenceTestTopic, testRecordType)
			b.topicTables, b.tableFilers = tb.Catalog, tf.FilerClient()
			tableName := topictable.PartitionName(fenceTestTopic, partition)
			now := time.Now()
			tb.AppendAt(t, now, map[string]int64{tableName: 6}, topictabletest.File{Partition: tableName, Entries: tieredMessages(t, 0, 1, 2, 3, 4)})
			tb.AppendAt(t, now.Add(time.Minute), map[string]int64{tableName: 10}, topictabletest.File{Partition: tableName, Entries: tieredMessages(t, 6, 7, 8, 9)})
			useTopicConf(f, b, &mq_pb.ConfigureTopicResponse{Table: tb.Ref, BrokerPartitionAssignments: assignments(generation(4, 2*time.Second.Nanoseconds()), "127.0.0.1:17777")})
			deletableNow = func() time.Time { return now.Add(time.Minute + topictable.LogDeleteGrace) }
			t.Cleanup(func() { deletableNow = time.Now })

			old := now.Add(-3 * time.Hour)
			f.putWindow(t, partition, 0, 5, old)
			f.putWindow(t, partition, 6, 9, old.Add(time.Minute))
			f.putWindow(t, partition, 10, 19, old.Add(2*time.Minute))
			rolledBack := false
			f.beforeApply = func() {
				if !rolledBack {
					rolledBack = true
					tb.RollBack(t, 1)
				}
			}
			var err error
			if live {
				err = b.purgeExpiredLogFiles(context.Background(), fenceTestTopic, p, now.Add(-time.Hour))
			} else {
				err = b.purgeRetiredPartition(context.Background(), fenceTestTopic, retired, now.Add(-time.Hour))
			}
			if err != nil {
				t.Fatal(err)
			}
			var left []string
			f.mu.Lock()
			for path := range f.entries {
				if name, found := strings.CutPrefix(path, topic.PartitionDir(fenceTestTopic, partition)+"/"); found && name != topic.PartitionFenceName {
					left = append(left, name)
				}
			}
			f.mu.Unlock()
			slices.Sort(left)
			if !slices.Equal(left, []string{topic.LogFileName(old.Add(time.Minute), 6), topic.LogFileName(old.Add(2*time.Minute), 10)}) {
				t.Fatalf("files left %v, want 6-9 kept once the table no longer held it", left)
			}
		})
	}
}

// Retention on a table-backed topic leaves every log file whose offsets the
// table does not hold yet, past retention or not: with the writer behind, the
// logs are the only copy. Only files below a grace-old table mark go.
func TestRetentionKeepsLogsATopicTableDoesNotHoldYet(t *testing.T) {
	f, b := newFencingFiler(t)
	p, _ := newFencedPartition(t, b)
	tf := topictabletest.StartFiler(t)
	tb := topictabletest.NewTable(t, tf, fenceTestTopic, testRecordType)
	b.topicTables, b.tableFilers = tb.Catalog, tf.FilerClient()
	name := topictable.PartitionName(fenceTestTopic, fenceTestPartition)
	tb.Append(t, map[string]int64{name: 6}, topictabletest.File{Partition: name, Entries: tieredMessages(t, 2, 3, 4)})
	useTopicConf(f, b, &mq_pb.ConfigureTopicResponse{Table: tb.Ref})

	now := time.Now()
	start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	f.putLogFile(start, 0, 5, now.Add(-3*time.Hour))
	f.putLogFile(start.Add(time.Minute), 6, 9, now.Add(-2*time.Hour))
	f.putLogFile(start.Add(2*time.Minute), 10, 19, now.Add(-2*time.Hour))
	if err := b.purgeExpiredLogFiles(context.Background(), fenceTestTopic, p, now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	// the table's mark is not yet a grace old, so it covers nothing to delete
	if files := f.partitionFiles(); len(files) != 3 {
		t.Fatalf("purged past retention what the table does not hold: %v left", files)
	}
	if groups, _, err := b.expiredLogFiles(context.Background(), fenceTestTopic, fenceTestPartition, now.Add(-time.Hour)); err != nil || len(groups) != 0 {
		t.Errorf("expired %v %v, want nothing", groups, err)
	}
}

// A table catalog that stalls while a table-backed partition loads fails the
// load within the bound on a load's reads, a retryable error, and leaves
// accessLock to every other partition operation.
func TestPartitionLoadGivesUpOnAStalledTable(t *testing.T) {
	defer func(timeout time.Duration) { fenceTakeTimeout = timeout }(fenceTakeTimeout)
	fenceTakeTimeout = 300 * time.Millisecond
	f, b := newFencingFiler(t)
	b.localTopicManager = topic.NewLocalTopicManager()
	tf := topictabletest.StartFiler(t)
	tb := topictabletest.NewTable(t, tf, fenceTestTopic, testRecordType)
	b.topicTables, b.tableFilers = tb.Catalog, tf.FilerClient()
	useTopicConf(f, b, &mq_pb.ConfigureTopicResponse{Table: tb.Ref, BrokerPartitionAssignments: assignments([]topic.Partition{fenceTestPartition}, "127.0.0.1:17777")})
	f.putTieredLogFile(t, tieredMessages(t, 8, 9, 10, 11)...)

	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	tf.OnLookup = func(dir, _ string) {
		if strings.HasPrefix(dir, "/buckets") {
			<-release
		}
	}
	done := make(chan error, 1)
	go func() {
		_, err := b.GetOrGenerateLocalPartition(fenceTestTopic, fenceTestPartition)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("loaded a table-backed partition whose table never answered")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a partition load outlived its bound on a stalled table")
	}
	if !b.accessLock.TryLock() {
		t.Fatal("accessLock is still held after the load gave up")
	}
	b.accessLock.Unlock()
}

// A retired range of a table-backed topic, whose logs below the table's mark
// are gone, is read from the table below the mark and its files from it.
func TestRetiredRangeOfATopicTableIsReadFromTheTable(t *testing.T) {
	f, b := newFencingFiler(t)
	b.localTopicManager = topic.NewLocalTopicManager()
	retired := generation(2, time.Second.Nanoseconds())[0]
	tf := topictabletest.StartFiler(t)
	tb := topictabletest.NewTable(t, tf, fenceTestTopic, nil)
	b.topicTables, b.tableFilers = tb.Catalog, tf.FilerClient()
	name := topictable.PartitionName(fenceTestTopic, retired)
	var rows []*filer_pb.LogEntry
	for offset := int64(0); offset < 4; offset++ {
		rows = append(rows, &filer_pb.LogEntry{TsNs: time.Now().Add(-time.Minute).UnixNano() + offset, Offset: offset, Key: []byte("k"), Data: []byte(fmt.Sprint(offset))})
	}
	tb.Append(t, map[string]int64{name: 4}, topictabletest.File{Partition: name, Entries: rows})
	f.putWindow(t, retired, 4, 5, time.Now())
	f.put(topic.PartitionFencePath(fenceTestTopic, retired), fenceAt("127.0.0.1:17777", "1", time.Now().Unix(), true))
	conf := &mq_pb.ConfigureTopicResponse{Table: tb.Ref, BrokerPartitionAssignments: assignments(generation(4, 2*time.Second.Nanoseconds()), "127.0.0.1:17777")}
	b.topicCache[fenceTestTopic.String()] = &topicCacheEntry{conf: conf, expiresAt: time.Now().Add(time.Hour)}

	resp := fetch(t, b, retired, 0)
	var got []int64
	for _, m := range resp.Messages {
		if string(m.Value) != fmt.Sprint(m.GetOffset()) {
			t.Errorf("offset %d holds %q", m.GetOffset(), m.Value)
		}
		got = append(got, m.GetOffset())
	}
	if resp.Error != "" || !slices.Equal(got, []int64{0, 1, 2, 3, 4, 5}) || resp.LogStartOffset != 0 || resp.HighWaterMark != 6 {
		t.Fatalf("fetch at 0: %q, offsets %v, log start %d, high-water mark %d; want 0..5 from 0 to 6", resp.Error, got, resp.LogStartOffset, resp.HighWaterMark)
	}
	listed, err := b.listRetiredPartitions(context.Background(), fenceTestTopic, conf)
	if err != nil || len(listed) != 1 || listed[0].LogStartOffset != 0 || listed[0].HighWaterMark != 6 {
		t.Fatalf("listed %v, %v; want the retired range from 0 to 6", listed, err)
	}
}

// A stalled table catalog holds a retired range's reader only until the
// caller's deadline, as its filer reads already are.
func TestRetiredRangeGivesUpOnAStalledTableAtItsDeadline(t *testing.T) {
	f, b := newFencingFiler(t)
	b.localTopicManager = topic.NewLocalTopicManager()
	retired := generation(2, time.Second.Nanoseconds())[0]
	tf := topictabletest.StartFiler(t)
	tb := topictabletest.NewTable(t, tf, fenceTestTopic, nil)
	b.topicTables, b.tableFilers = tb.Catalog, tf.FilerClient()
	f.putWindow(t, retired, 4, 5, time.Now())
	f.put(topic.PartitionFencePath(fenceTestTopic, retired), fenceAt("127.0.0.1:17777", "1", time.Now().Unix(), true))
	conf := &mq_pb.ConfigureTopicResponse{Table: tb.Ref, BrokerPartitionAssignments: assignments(generation(4, 2*time.Second.Nanoseconds()), "127.0.0.1:17777")}
	b.topicCache[fenceTestTopic.String()] = &topicCacheEntry{conf: conf, expiresAt: time.Now().Add(time.Hour)}

	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	tf.OnLookup = func(string, string) { <-release }

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := b.retiredPartitionReader(ctx, fenceTestTopic, retired)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("read a retired range's bounds from a table that never answered")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the retired range's table read outlived its caller's deadline")
	}
}

// A topic without a table reads its log files as before, leftovers included.
func TestFetchWithoutATopicTableReadsTheLogs(t *testing.T) {
	f, b := newFencingFiler(t)
	f.putTieredLogFile(t, tieredMessages(t, 8, 9, 10, 11)...)
	f.putTieredLogFile(t, tieredMessages(t, 12, 13, 14)...)
	b.topicCache[fenceTestTopic.String()] = &topicCacheEntry{conf: &mq_pb.ConfigureTopicResponse{MessageRecordType: testRecordType, BrokerPartitionAssignments: assignments([]topic.Partition{fenceTestPartition}, "127.0.0.1:17777")}, expiresAt: time.Now().Add(time.Hour)}
	lp := loadTestPartition(t, b)
	if start, hwm := lp.LogBuffer.GetLogStartOffset(), lp.LogBuffer.GetHighWaterMark(); start != 8 || hwm != 15 {
		t.Fatalf("log start %d high-water mark %d", start, hwm)
	}
	if got := fetchedOffsets(t, fetchTiered(t, b, 8)); !slices.Equal(got, []int64{8, 9, 10, 11, 12, 13, 14}) {
		t.Errorf("fetched %v", got)
	}
	if resp := fetchTiered(t, b, 7); resp.ErrorCode != BrokerErrorOffsetOutOfRange {
		t.Errorf("below the logs: code %d", resp.ErrorCode)
	}
}

// The broker's table catalog reads a table tracked by the location of a
// chunk-backed metadata file, as one whose metadata outgrew a request is.
func TestBrokerCatalogReadsChunkBackedTableMetadata(t *testing.T) {
	tf := topictabletest.StartFiler(t)
	tb := topictabletest.NewTable(t, tf, fenceTestTopic, testRecordType)
	name := topictable.PartitionName(fenceTestTopic, fenceTestPartition)
	tb.Append(t, map[string]int64{name: 6}, topictabletest.File{Partition: name, Entries: tieredMessages(t, 2, 3, 4)})
	tb.TrackByLocation(t)

	listener := tf.Address
	port, _ := strconv.Atoi(listener[strings.LastIndex(listener, ":")+1:])
	b := &MessageQueueBroker{grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()), currentFiler: pb.NewServerAddressWithGrpcPort(listener, port)}
	catalog := icebergcatalog.NewServer(b.newTopicTableFilers(), nil)
	_, meta, err := catalog.LoadTable(context.Background(), topictabletest.Bucket, []string{topictabletest.Namespace}, fenceTestTopic.Name, "")
	if err != nil {
		t.Fatal(err)
	}
	offsets, err := topictable.CommittedOffsets(meta)
	if err != nil || offsets[name] != 6 {
		t.Fatalf("offsets %v %v, want the chunk-backed metadata's", offsets, err)
	}
}
