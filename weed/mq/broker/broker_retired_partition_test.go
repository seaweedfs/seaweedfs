package broker

import (
	"context"
	"encoding/binary"
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer_client"
	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// generation splits the ring into count ranges created at unixTimeNs.
func generation(count int32, unixTimeNs int64) (partitions []topic.Partition) {
	width := pub_balancer.MaxPartitionCount / count
	for i := int32(0); i < count; i++ {
		stop := (i + 1) * width
		if i == count-1 {
			stop = pub_balancer.MaxPartitionCount
		}
		partitions = append(partitions, topic.Partition{RingSize: pub_balancer.MaxPartitionCount, RangeStart: i * width, RangeStop: stop, UnixTimeNs: unixTimeNs})
	}
	return partitions
}

func assignments(partitions []topic.Partition, leader string) (out []*mq_pb.BrokerPartitionAssignment) {
	for _, p := range partitions {
		out = append(out, &mq_pb.BrokerPartitionAssignment{Partition: p.ToPbPartition(), LeaderBroker: leader, Epoch: 1})
	}
	return out
}

// otherBroker is a second broker on first's filer, holding no partitions.
func otherBroker(first *MessageQueueBroker, conf *mq_pb.ConfigureTopicResponse) *MessageQueueBroker {
	b := &MessageQueueBroker{
		option:            &MessageQueueBrokerOption{Ip: "127.0.0.1", Port: 17778},
		grpcDialOption:    first.grpcDialOption,
		currentFiler:      first.currentFiler,
		flushCtx:          first.flushCtx,
		localTopicManager: topic.NewLocalTopicManager(),
		topicCache:        map[string]*topicCacheEntry{fenceTestTopic.String(): {conf: conf, expiresAt: time.Now().Add(time.Hour)}},
	}
	b.fca = &filer_client.FilerClientAccessor{
		GetGrpcDialOption: b.GetGrpcDialOption,
		GetFilers:         func() []pb.ServerAddress { return []pb.ServerAddress{b.GetFiler()} },
	}
	return b
}

// repartitioned publishes to four ranges, then drains them as a repartition to
// two does, and returns a broker that never held the four, the new generation's.
func repartitioned(t *testing.T, records int) (*fencingFiler, *MessageQueueBroker, []topic.Partition) {
	t.Helper()
	f, first := newFencingFiler(t)
	f.keepUploads = true
	first.localTopicManager = topic.NewLocalTopicManager()
	old := generation(4, time.Second.Nanoseconds())
	ctx := context.Background()
	if _, err := first.AssignTopicPartitions(ctx, &mq_pb.AssignTopicPartitionsRequest{
		Topic: fenceTestTopic.ToPbTopic(), BrokerPartitionAssignments: assignments(old, ""),
	}); err != nil {
		t.Fatal(err)
	}
	for i, p := range old {
		local := first.localTopicManager.GetLocalPartition(fenceTestTopic, p)
		for j := 0; j < records; j++ {
			key := fmt.Sprintf("k%d", j%3)
			if _, err := local.PublishWithOffset(&mq_pb.DataMessage{Key: []byte(key), Value: []byte(fmt.Sprintf("p%d-%d", i, j)), TsNs: time.Now().UnixNano()}); err != nil {
				t.Fatal(err)
			}
		}
	}
	// the records are still in memory when the repartition drains the ranges
	if _, err := first.AssignTopicPartitions(ctx, &mq_pb.AssignTopicPartitionsRequest{
		Topic: fenceTestTopic.ToPbTopic(), BrokerPartitionAssignments: assignments(old, ""), IsDraining: true,
	}); err != nil {
		t.Fatal(err)
	}
	conf := &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: assignments(generation(2, 2*time.Second.Nanoseconds()), "127.0.0.1:17777")}
	return f, otherBroker(first, conf), old
}

func fetch(t *testing.T, b *MessageQueueBroker, p topic.Partition, from int64) *mq_pb.FetchMessageResponse {
	t.Helper()
	resp, err := b.FetchMessage(context.Background(), &mq_pb.FetchMessageRequest{
		Topic: fenceTestTopic.ToPbTopic(), Partition: p.ToPbPartition(), StartOffset: from, MaxMessages: 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func TestRepartitionedRangesAreReadFromTheirFilesByAnyBroker(t *testing.T) {
	_, reader, old := repartitioned(t, 7)
	for i, p := range old {
		resp := fetch(t, reader, p, 0)
		if resp.Error != "" || resp.HighWaterMark != 7 || resp.NextOffset != 7 || len(resp.Messages) != 7 {
			t.Fatalf("range %v: %q, high-water mark %d, next %d, %d messages; want all 7", p, resp.Error, resp.HighWaterMark, resp.NextOffset, len(resp.Messages))
		}
		for j, m := range resp.Messages {
			if string(m.Value) != fmt.Sprintf("p%d-%d", i, j) || m.GetOffset() != int64(j) {
				t.Fatalf("range %v message %d: %s at offset %d", p, j, m.Value, m.GetOffset())
			}
		}
		if rest := fetch(t, reader, p, 7); rest.Error != "" || len(rest.Messages) != 0 || !rest.EndOfPartition || rest.HighWaterMark != 7 {
			t.Fatalf("range %v past its end: %+v", p, rest)
		}
		if mid := fetch(t, reader, p, 5); len(mid.Messages) != 2 || mid.Messages[0].GetOffset() != 5 {
			t.Fatalf("range %v from 5: %d messages", p, len(mid.Messages))
		}
	}
}

// A range the topic no longer assigns whose fence is not sealed may still take
// writes, so it is not served.
func TestUnsealedUnassignedRangeIsRefused(t *testing.T) {
	f, reader, old := repartitioned(t, 3)
	path := topic.PartitionFencePath(fenceTestTopic, old[0])
	f.put(path, fenceAt("127.0.0.1:17777", "1", time.Now().Unix(), false))
	resp := fetch(t, reader, old[0], 0)
	if resp.ErrorCode != 1 || len(resp.Messages) != 0 {
		t.Fatalf("unsealed range served: code %d %q, %d messages", resp.ErrorCode, resp.Error, len(resp.Messages))
	}
	if resp := fetch(t, reader, old[1], 0); resp.Error != "" || len(resp.Messages) != 3 {
		t.Fatalf("sealed range: %q, %d messages", resp.Error, len(resp.Messages))
	}
}

// putWindow stores a flushed window of p holding offsets first..last, written at at.
func (f *fencingFiler) putWindow(t *testing.T, p topic.Partition, first, last int64, at time.Time) {
	t.Helper()
	var entries []*filer_pb.LogEntry
	for offset := first; offset <= last; offset++ {
		entries = append(entries, &filer_pb.LogEntry{TsNs: at.UnixNano() + offset, Offset: offset, Key: []byte("k"), Data: []byte(fmt.Sprint(offset))})
	}
	data := encodeLogEntries(t, entries...)
	fileId := fmt.Sprintf("4,%02x637037d6", f.fileIds.Add(1))
	name := topic.LogFileName(at, first)
	f.mu.Lock()
	f.chunks[fileId] = data
	f.mu.Unlock()
	f.put(topic.PartitionDir(fenceTestTopic, p)+"/"+name, &filer_pb.Entry{
		Name:       name,
		Chunks:     []*filer_pb.FileChunk{{FileId: fileId, Size: uint64(len(data))}},
		Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(data)), Crtime: at.Unix(), Mtime: at.Unix()},
		Extended: map[string][]byte{
			mq.ExtendedAttrOffsetMin:    binary.BigEndian.AppendUint64(nil, uint64(first)),
			mq.ExtendedAttrOffsetMax:    binary.BigEndian.AppendUint64(nil, uint64(last)),
			mq.ExtendedAttrTimestampMin: binary.BigEndian.AppendUint64(nil, uint64(at.UnixNano()+first)),
			mq.ExtendedAttrTimestampMax: binary.BigEndian.AppendUint64(nil, uint64(at.UnixNano()+last)),
		},
	})
}

// A generation change that keeps the ranges: a fetch naming the old generation
// is never served from the live partition of the new one. Unsealed it is
// refused, sealed it is read from its own files, and the new generation is live.
func TestAFetchGetsOnlyTheGenerationItNames(t *testing.T) {
	f, b := newFencingFiler(t)
	f.keepUploads = true
	b.localTopicManager = topic.NewLocalTopicManager()
	old, current := generation(2, time.Second.Nanoseconds()), generation(2, 2*time.Second.Nanoseconds())
	conf := &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: assignments(current, "127.0.0.1:17777")}
	b.topicCache[fenceTestTopic.String()] = &topicCacheEntry{conf: conf, expiresAt: time.Now().Add(time.Hour)}
	if _, err := b.AssignTopicPartitions(context.Background(), &mq_pb.AssignTopicPartitionsRequest{
		Topic: fenceTestTopic.ToPbTopic(), BrokerPartitionAssignments: assignments(current[:1], ""),
	}); err != nil {
		t.Fatal(err)
	}
	live := b.localTopicManager.GetLocalPartition(fenceTestTopic, current[0])
	if _, err := live.PublishWithOffset(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("live"), TsNs: time.Now().UnixNano()}); err != nil {
		t.Fatal(err)
	}
	f.putWindow(t, old[0], 0, 1, time.Now())
	oldFence := topic.PartitionFencePath(fenceTestTopic, old[0])
	f.put(oldFence, fenceAt("127.0.0.1:18888", "1", time.Now().Unix(), false))

	if resp := fetch(t, b, old[0], 0); resp.ErrorCode != 1 || len(resp.Messages) != 0 {
		t.Fatalf("unsealed old generation: code %d %q, %d messages; want it refused", resp.ErrorCode, resp.Error, len(resp.Messages))
	}
	f.put(oldFence, fenceAt("127.0.0.1:18888", "1", time.Now().Unix(), true))
	if resp := fetch(t, b, old[0], 0); resp.Error != "" || len(resp.Messages) != 2 || string(resp.Messages[0].Value) != "0" {
		t.Fatalf("sealed old generation: %q, %d messages; want its own two", resp.Error, len(resp.Messages))
	}
	if resp := fetch(t, b, current[0], 0); resp.Error != "" || len(resp.Messages) != 1 || string(resp.Messages[0].Value) != "live" {
		t.Fatalf("current generation: %q, %d messages; want the live record", resp.Error, len(resp.Messages))
	}
}

// After a split, the old range still loaded while its drain is pending is
// neither assigned nor sealed, and a fetch naming it is refused until the drain
// seals it, even though its buffer is right here.
func TestALoadedRangeTheTopicNoLongerAssignsIsNotServed(t *testing.T) {
	f, b := newFencingFiler(t)
	b.localTopicManager = topic.NewLocalTopicManager()
	old := generation(1, time.Second.Nanoseconds())
	if _, err := b.AssignTopicPartitions(context.Background(), &mq_pb.AssignTopicPartitionsRequest{
		Topic: fenceTestTopic.ToPbTopic(), BrokerPartitionAssignments: assignments(old, ""),
	}); err != nil {
		t.Fatal(err)
	}
	loaded := b.localTopicManager.GetLocalPartition(fenceTestTopic, old[0])
	if _, err := loaded.PublishWithOffset(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("v"), TsNs: time.Now().UnixNano()}); err != nil {
		t.Fatal(err)
	}
	conf := &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: assignments(generation(2, 3*time.Second.Nanoseconds()), "127.0.0.1:17777")}
	f.put(topicConfPath, topicConfEntry(conf))
	b.topicCacheMu.Lock()
	b.topicCache[fenceTestTopic.String()] = &topicCacheEntry{conf: conf, expiresAt: time.Now().Add(time.Hour)}
	b.topicCacheMu.Unlock()

	if resp := fetch(t, b, old[0], 0); resp.ErrorCode != 1 || len(resp.Messages) != 0 {
		t.Fatalf("unassigned, unsealed loaded range: code %d %q, %d messages; want it refused", resp.ErrorCode, resp.Error, len(resp.Messages))
	}

	// a cache that predates the assignment does not refuse what topic.conf assigns
	f.put(topicConfPath, topicConfEntry(&mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: assignments(old, "")}))
	b.topicCacheMu.Lock()
	b.topicCache[fenceTestTopic.String()] = &topicCacheEntry{conf: conf, expiresAt: time.Now().Add(time.Hour)}
	b.topicCacheMu.Unlock()
	if resp := fetch(t, b, old[0], 0); resp.Error != "" || len(resp.Messages) != 1 {
		t.Fatalf("assigned in topic.conf, stale cache: %q, %d messages; want the record", resp.Error, len(resp.Messages))
	}
}

// A fetch in a stretch of a retired range that no stored entry holds moves on
// to the next offset that does, so a consumer does not ask again forever.
func TestRetiredFetchMovesPastAGap(t *testing.T) {
	f, b := newFencingFiler(t)
	b.localTopicManager = topic.NewLocalTopicManager()
	retired := generation(2, time.Second.Nanoseconds())[0]
	f.putWindow(t, retired, 0, 1, time.Now().Add(-time.Minute))
	f.putWindow(t, retired, 2500, 2501, time.Now())
	f.put(topic.PartitionFencePath(fenceTestTopic, retired), fenceAt("127.0.0.1:17777", "1", time.Now().Unix(), true))
	conf := &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: assignments(generation(4, 2*time.Second.Nanoseconds()), "127.0.0.1:17777")}
	b.topicCache[fenceTestTopic.String()] = &topicCacheEntry{conf: conf, expiresAt: time.Now().Add(time.Hour)}

	resp := fetch(t, b, retired, 2)
	if resp.Error != "" || len(resp.Messages) != 2 || resp.Messages[0].GetOffset() != 2500 || resp.NextOffset != 2502 || !resp.EndOfPartition {
		t.Fatalf("fetch at 2: %q, %d messages, next %d, end %v; want 2500..2501, next 2502, the end", resp.Error, len(resp.Messages), resp.NextOffset, resp.EndOfPartition)
	}
}

// The retention pass purges a retired range as it does a live one: its expired
// files go, its newest stays, and a read below the new log start is out of range.
func TestRetentionPurgesARetiredRange(t *testing.T) {
	f, b := newFencingFiler(t)
	b.localTopicManager = topic.NewLocalTopicManager()
	retired := generation(2, time.Second.Nanoseconds())[0]
	long := time.Now().Add(-2 * time.Hour).Truncate(time.Second)
	f.putWindow(t, retired, 0, 1, long)
	f.putWindow(t, retired, 2, 3, long.Add(time.Second))
	f.putWindow(t, retired, 4, 5, time.Now())
	f.put(topic.PartitionFencePath(fenceTestTopic, retired), fenceAt("127.0.0.1:17777", "1", long.Unix(), true))
	conf := &mq_pb.ConfigureTopicResponse{
		BrokerPartitionAssignments: assignments(generation(4, 2*time.Second.Nanoseconds()), "127.0.0.1:17777"),
		Retention:                  &mq_pb.TopicRetention{RetentionSeconds: 3600, Enabled: true},
	}
	f.put(topicConfPath, topicConfEntry(conf))
	b.topicCache[fenceTestTopic.String()] = &topicCacheEntry{conf: conf, expiresAt: time.Now().Add(time.Hour)}

	if resp := fetch(t, b, retired, 0); resp.Error != "" || len(resp.Messages) != 6 {
		t.Fatalf("before the purge: %q, %d messages", resp.Error, len(resp.Messages))
	}
	b.loadPartitionsPastRetention(context.Background())

	var left []string
	f.mu.Lock()
	for path := range f.entries {
		if dir, name := util.FullPath(path).DirAndName(); dir == topic.PartitionDir(fenceTestTopic, retired) && isPartitionDataFile(name) {
			left = append(left, name)
		}
	}
	f.mu.Unlock()
	if len(left) != 1 {
		t.Fatalf("files left %v, want only the newest", left)
	}
	if resp := fetch(t, b, retired, 0); resp.ErrorCode != BrokerErrorOffsetOutOfRange || resp.LogStartOffset != 4 || resp.HighWaterMark != 6 {
		t.Fatalf("read below the purge: code %d %q, log start %d, high-water mark %d", resp.ErrorCode, resp.Error, resp.LogStartOffset, resp.HighWaterMark)
	}
	if resp := fetch(t, b, retired, 4); resp.Error != "" || len(resp.Messages) != 2 {
		t.Fatalf("read of what is left: %q, %d messages", resp.Error, len(resp.Messages))
	}
	listed, err := b.listRetiredPartitions(context.Background(), fenceTestTopic, conf)
	if err != nil || len(listed) != 1 || listed[0].LogStartOffset != 4 || listed[0].HighWaterMark != 6 {
		t.Fatalf("listed %v, %v", listed, err)
	}
}

// A retired range's reader holds no write buffer, and readers past their
// time are dropped on the next read of any retired range.
func TestRetiredReadersAreSmallAndExpireOnAccess(t *testing.T) {
	_, reader, old := repartitioned(t, 2)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for _, p := range old {
		if resp := fetch(t, reader, p, 0); resp.Error != "" || len(resp.Messages) != 2 {
			t.Fatalf("range %v: %q, %d messages", p, resp.Error, len(resp.Messages))
		}
	}
	runtime.ReadMemStats(&after)
	// a log buffer alone allocated 8 MiB
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 4<<20 {
		t.Fatalf("reading four retired ranges allocated %d bytes", allocated)
	}

	first := topic.PartitionDir(fenceTestTopic, old[0])
	reader.retiredReadersMu.Lock()
	reader.retiredReaders[first].created = time.Now().Add(-2 * retiredReaderTTL)
	reader.retiredReadersMu.Unlock()
	fetch(t, reader, old[1], 0)
	reader.retiredReadersMu.Lock()
	_, kept := reader.retiredReaders[first]
	cached := len(reader.retiredReaders)
	reader.retiredReadersMu.Unlock()
	if kept || cached != 3 {
		t.Fatalf("expired reader kept %v, %d cached, want it dropped and 3 left", kept, cached)
	}
}

// A filer that stops answering the offset scan holds a retired read only as
// long as its caller waits, and the retention pass only up to its deadline.
func TestStalledFilerHoldsRetiredReadsOnlyUntilTheirDeadline(t *testing.T) {
	f, reader, old := repartitioned(t, 2)
	f.mu.Lock()
	f.stallLists = true
	f.mu.Unlock()
	t.Cleanup(func() {
		f.mu.Lock()
		f.stallLists = false
		f.mu.Unlock()
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		reader.FetchMessage(ctx, &mq_pb.FetchMessageRequest{Topic: fenceTestTopic.ToPbTopic(), Partition: old[0].ToPbPartition(), MaxMessages: 10})
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("a fetch of a retired range outlived its caller on a stalled filer")
	}

	defer func(timeout time.Duration) { generationPassTimeout = timeout }(generationPassTimeout)
	generationPassTimeout = 300 * time.Millisecond
	purged := make(chan struct{})
	go func() {
		defer close(purged)
		reader.purgeRetiredPartitions(context.Background(), fenceTestTopic, reader.topicCache[fenceTestTopic.String()].conf, time.Now())
	}()
	select {
	case <-purged:
	case <-time.After(10 * time.Second):
		t.Fatal("the retention pass waited on a stalled filer")
	}
}

func TestLookupListsTheRetiredRangesHoldingData(t *testing.T) {
	f, reader, old := repartitioned(t, 4)
	lock := cluster.NewLockClient(reader.grpcDialOption, reader.currentFiler).NewBlockingLongLivedLock(pub_balancer.LockBrokerBalancer, string(reader.option.BrokerAddress()), time.Hour)
	if lock == nil {
		t.Fatal("balancer lock not granted")
	}
	t.Cleanup(func() { lock.Stop() })
	reader.lockAsBalancer.Store(lock)
	// an unsealed range may still take writes, so it is not offered
	f.put(topic.PartitionFencePath(fenceTestTopic, old[3]), fenceAt("127.0.0.1:17777", "1", time.Now().Unix(), false))

	lookup := func(includeRetired bool) *mq_pb.LookupTopicBrokersResponse {
		t.Helper()
		resp, err := reader.LookupTopicBrokers(context.Background(), &mq_pb.LookupTopicBrokersRequest{Topic: fenceTestTopic.ToPbTopic(), IncludeRetired: includeRetired})
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	if resp := lookup(false); len(resp.RetiredPartitions) != 0 || len(resp.BrokerPartitionAssignments) != 2 {
		t.Fatalf("plain lookup: %d assignments, %d retired", len(resp.BrokerPartitionAssignments), len(resp.RetiredPartitions))
	}
	resp := lookup(true)
	if len(resp.BrokerPartitionAssignments) != 2 || len(resp.RetiredPartitions) != 3 {
		t.Fatalf("%d assignments, %d retired; want 2 and the 3 sealed old ranges", len(resp.BrokerPartitionAssignments), len(resp.RetiredPartitions))
	}
	for i, retired := range resp.RetiredPartitions {
		p := topic.FromPbPartition(retired.Partition)
		if !sameGeneration(fenceTestTopic, p, old[i]) || retired.LogStartOffset != 0 || retired.HighWaterMark != 4 {
			t.Fatalf("retired %d: %v log start %d high-water mark %d, want %v 0..4", i, p, retired.LogStartOffset, retired.HighWaterMark, old[i])
		}
		// what the listing names, a fetch serves
		if got := fetch(t, reader, p, 0); got.Error != "" || len(got.Messages) != 4 {
			t.Fatalf("retired %v: %q, %d messages", p, got.Error, len(got.Messages))
		}
	}
}
