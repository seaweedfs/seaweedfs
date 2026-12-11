package broker

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"google.golang.org/protobuf/proto"
)

func (f *fencingFiler) putParquetFile(sourceName string, sources []string, newestMessage, compactedAt time.Time) string {
	name := sourceName + ".parquet"
	sourcesJson, _ := json.Marshal(sources)
	f.put(topic.PartitionDir(fenceTestTopic, fenceTestPartition)+"/"+name, &filer_pb.Entry{
		Name:       name,
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 4}},
		Attributes: &filer_pb.FuseAttributes{FileSize: 4, Crtime: compactedAt.Unix(), Mtime: compactedAt.Unix()},
		Extended: map[string][]byte{
			mq.ExtendedAttrSources:      sourcesJson,
			mq.ExtendedAttrTimestampMax: binary.BigEndian.AppendUint64(nil, uint64(newestMessage.UnixNano())),
		},
	})
	return name
}

// partitionFiles lists the test partition's file names other than its fence.
func (f *fencingFiler) partitionFiles() (names []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	dir := topic.PartitionDir(fenceTestTopic, fenceTestPartition) + "/"
	for path := range f.entries {
		if name, found := strings.CutPrefix(path, dir); found && name != topic.PartitionFenceName {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

func TestPurgeDeletesFilesPastRetentionAndKeepsTheNewest(t *testing.T) {
	f, b := newFencingFiler(t)
	p, _ := newFencedPartition(t, b)
	now := time.Now()
	start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	f.putLogFile(start, 0, 99, now.Add(-3*time.Hour))
	f.putLogFile(start.Add(time.Minute), 100, 199, now.Add(-2*time.Hour))
	f.putLogFile(start.Add(2*time.Minute), 200, 299, now.Add(-2*time.Hour))
	// past retention too, but it holds the highest offset
	newest := f.putLogFile(start.Add(3*time.Minute), 300, 399, now.Add(-2*time.Hour))
	before := len(f.transactions())

	if err := b.purgeExpiredLogFiles(context.Background(), fenceTestTopic, p, now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if files := f.partitionFiles(); !slices.Equal(files, []string{newest}) {
		t.Fatalf("files left %v, want only %s", files, newest)
	}
	if lso := p.LogBuffer.GetLogStartOffset(); lso != 300 {
		t.Errorf("log start %d, want 300", lso)
	}
	txns := f.transactions()[before:]
	if len(txns) != 3 {
		t.Fatalf("%d transactions, want one per file", len(txns))
	}
	for _, txn := range txns {
		clauses := txn.Condition.GetClauses()
		if len(clauses) != 1 || clauses[0].Kind != filer_pb.WriteCondition_IF_ETAG_MATCH || !slices.Equal(clauses[0].Etags, []string{p.Fence.Token()}) {
			t.Errorf("delete condition %v, want the fence token", clauses)
		}
		if m := txn.Mutations[0]; m.Type != filer_pb.ObjectMutation_DELETE || !m.IsDeleteData {
			t.Errorf("mutation %v, want a delete of the data", m)
		}
	}
	if f.entry(p.Fence.Path) == nil {
		t.Error("purged the fence")
	}
}

// Only the oldest run of expired files goes, so the retained offsets stay contiguous.
func TestPurgeStopsAtTheFirstRetainedFile(t *testing.T) {
	f, b := newFencingFiler(t)
	p, _ := newFencedPartition(t, b)
	now := time.Now()
	start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	f.putLogFile(start, 0, 99, now.Add(-3*time.Hour))
	second := f.putLogFile(start.Add(time.Minute), 100, 199, now.Add(-time.Minute))
	third := f.putLogFile(start.Add(2*time.Minute), 200, 299, now.Add(-3*time.Hour))
	fourth := f.putLogFile(start.Add(3*time.Minute), 300, 399, now)

	if err := b.purgeExpiredLogFiles(context.Background(), fenceTestTopic, p, now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if files := f.partitionFiles(); !slices.Equal(files, []string{second, third, fourth}) {
		t.Fatalf("files left %v", files)
	}
	if lso := p.LogBuffer.GetLogStartOffset(); lso != 100 {
		t.Errorf("log start %d, want 100", lso)
	}
}

// A parquet file that records no range can still serve its purged source's offsets,
// so neither a purge nor a reload starts the log above them.
func TestLogStartStaysBelowAnUnrangedParquetFile(t *testing.T) {
	f, b := newFencingFiler(t)
	p, _ := newFencedPartition(t, b)
	now := time.Now()
	start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	f.putLogFile(start.Add(-time.Minute), 0, 49, now.Add(-3*time.Hour))
	// the parquet file's first source, 50..99, is already gone
	first := topic.LogFileName(start, 50)
	second := f.putLogFile(start.Add(time.Minute), 100, 199, now.Add(-time.Minute))
	parquet := f.putParquetFile(first, []string{first, second}, now.Add(-time.Minute), now)
	newest := f.putLogFile(start.Add(2*time.Minute), 200, 299, now)

	if err := b.purgeExpiredLogFiles(context.Background(), fenceTestTopic, p, now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if files := f.partitionFiles(); !slices.Equal(files, []string{parquet, second, newest}) {
		t.Fatalf("files left %v", files)
	}
	if lso := p.LogBuffer.GetLogStartOffset(); lso != 0 {
		t.Errorf("log start %d after the purge, want 0: the parquet file still holds 50..99", lso)
	}

	stored, err := b.getOffsetRangeFromChunkMetadata(context.Background(), fenceTestTopic, fenceTestPartition)
	if earliest, _ := stored.Bounds(); err != nil || earliest != 0 {
		t.Errorf("stored earliest offset %d, %v; want 0", earliest, err)
	}
}

// A log file's Mtime is in whole seconds, so a file flushed in the cutoff's
// second may hold messages after the cutoff and is kept.
func TestPurgeKeepsAFileFlushedInTheCutoffSecond(t *testing.T) {
	f, b := newFencingFiler(t)
	p, _ := newFencedPartition(t, b)
	flushed := time.Unix(time.Now().Add(-2*time.Hour).Unix(), 0)
	start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	f.putLogFile(start, 0, 99, flushed.Add(-time.Minute))
	kept := f.putLogFile(start.Add(time.Minute), 100, 199, flushed)
	newest := f.putLogFile(start.Add(2*time.Minute), 200, 299, time.Now())

	if err := b.purgeExpiredLogFiles(context.Background(), fenceTestTopic, p, flushed.Add(500*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if files := f.partitionFiles(); !slices.Equal(files, []string{kept, newest}) {
		t.Fatalf("files left %v, want %s kept", files, kept)
	}
}

// File names need not sort in offset order, as after a reload whose first window
// carries an earlier timestamp; the purge still takes the lowest offsets first.
func TestPurgeWalksFilesInOffsetOrder(t *testing.T) {
	now := time.Now()
	start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)

	f, b := newFencingFiler(t)
	p, _ := newFencedPartition(t, b)
	retained := f.putLogFile(start.Add(5*time.Minute), 0, 99, now.Add(-time.Minute))
	expired := f.putLogFile(start, 100, 199, now.Add(-3*time.Hour))
	newest := f.putLogFile(start.Add(10*time.Minute), 200, 299, now)
	if err := b.purgeExpiredLogFiles(context.Background(), fenceTestTopic, p, now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if files := f.partitionFiles(); !slices.Equal(files, []string{expired, retained, newest}) {
		t.Fatalf("files left %v; a later file went before a retained earlier one", files)
	}

	f, b = newFencingFiler(t)
	p, _ = newFencedPartition(t, b)
	f.putLogFile(start.Add(5*time.Minute), 0, 99, now.Add(-3*time.Hour))
	f.putLogFile(start, 100, 199, now.Add(-2*time.Hour))
	newest = f.putLogFile(start.Add(time.Minute), 200, 299, now.Add(-2*time.Hour))
	if err := b.purgeExpiredLogFiles(context.Background(), fenceTestTopic, p, now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if files := f.partitionFiles(); !slices.Equal(files, []string{newest}) {
		t.Fatalf("files left %v, want only %s", files, newest)
	}
	if lso := p.LogBuffer.GetLogStartOffset(); lso != 200 {
		t.Errorf("log start %d, want 200", lso)
	}
}

// A compacted parquet file goes with its sources, and is judged by its newest row.
func TestPurgeDeletesAParquetFileWithItsSources(t *testing.T) {
	f, b := newFencingFiler(t)
	p, _ := newFencedPartition(t, b)
	now := time.Now()
	start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	first := f.putLogFile(start, 0, 99, now.Add(-3*time.Hour))
	second := f.putLogFile(start.Add(time.Minute), 100, 199, now.Add(-2*time.Hour))
	f.putParquetFile(first, []string{first, second}, now.Add(-2*time.Hour), now.Add(-10*time.Minute))
	newest := f.putLogFile(start.Add(2*time.Minute), 200, 299, now)

	if err := b.purgeExpiredLogFiles(context.Background(), fenceTestTopic, p, now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if files := f.partitionFiles(); !slices.Equal(files, []string{newest}) {
		t.Fatalf("files left %v, want only %s", files, newest)
	}

	// a source still retained keeps its expired parquet file, as timestamps are not ordered across reloads
	f3, b3 := newFencingFiler(t)
	p3, _ := newFencedPartition(t, b3)
	first = f3.putLogFile(start, 0, 99, now.Add(-3*time.Hour))
	second = f3.putLogFile(start.Add(time.Minute), 100, 199, now.Add(-time.Minute))
	third := f3.putLogFile(start.Add(2*time.Minute), 200, 299, now.Add(-3*time.Hour))
	parquet := f3.putParquetFile(first, []string{first, second, third}, now.Add(-2*time.Hour), now.Add(-10*time.Minute))
	newest = f3.putLogFile(start.Add(3*time.Minute), 300, 399, now)
	if err := b3.purgeExpiredLogFiles(context.Background(), fenceTestTopic, p3, now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	// the first source stays too, as the retained parquet file starts at its offsets
	if files := f3.partitionFiles(); !slices.Equal(files, []string{first, parquet, second, third, newest}) {
		t.Fatalf("files left %v; the retained source %s must stay", files, second)
	}

	// a parquet file whose newest row is retained keeps it and what follows
	f2, b2 := newFencingFiler(t)
	p2, _ := newFencedPartition(t, b2)
	first = f2.putLogFile(start, 0, 99, now.Add(-3*time.Hour))
	second = f2.putLogFile(start.Add(time.Minute), 100, 199, now.Add(-3*time.Hour))
	parquet = f2.putParquetFile(first, []string{first, second}, now.Add(-time.Minute), now)
	newest = f2.putLogFile(start.Add(2*time.Minute), 200, 299, now)
	if err := b2.purgeExpiredLogFiles(context.Background(), fenceTestTopic, p2, now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if files := f2.partitionFiles(); !slices.Equal(files, []string{first, parquet, second, newest}) {
		t.Fatalf("files left %v", files)
	}
}

// An expired parquet file whose sources straddle a retained file stays, or its
// upper source would go and leave a hole above the retained one.
func TestPurgeKeepsAParquetGroupStraddlingARetainedFile(t *testing.T) {
	f, b := newFencingFiler(t)
	p, _ := newFencedPartition(t, b)
	now := time.Now()
	start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	first := f.putLogFile(start, 0, 99, now.Add(-3*time.Hour))
	second := f.putLogFile(start.Add(time.Minute), 100, 199, now.Add(-time.Minute))
	third := f.putLogFile(start.Add(2*time.Minute), 200, 299, now.Add(-3*time.Hour))
	parquet := f.putParquetFile(first, []string{first, third}, now.Add(-2*time.Hour), now.Add(-2*time.Hour))
	newest := f.putLogFile(start.Add(3*time.Minute), 300, 399, now)

	if err := b.purgeExpiredLogFiles(context.Background(), fenceTestTopic, p, now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if files := f.partitionFiles(); !slices.Equal(files, []string{first, parquet, second, third, newest}) {
		t.Fatalf("files left %v; %s above the retained %s must stay", files, third, second)
	}
}

func TestPurgeKeepsEverythingWithoutRetention(t *testing.T) {
	for name, retention := range map[string]*mq_pb.TopicRetention{
		"unset":    nil,
		"disabled": {RetentionSeconds: 60, Enabled: false},
		"zero":     {RetentionSeconds: 0, Enabled: true},
		"one hour": {RetentionSeconds: 3600, Enabled: true},
	} {
		t.Run(name, func(t *testing.T) {
			f, b := newFencingFiler(t)
			newFencedPartition(t, b)
			b.topicCache = map[string]*topicCacheEntry{fenceTestTopic.String(): {
				conf: &mq_pb.ConfigureTopicResponse{
					BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{{Partition: fenceTestPartition.ToPbPartition(), Epoch: 1}},
					Retention:                  retention,
				},
				expiresAt: time.Now().Add(time.Hour),
			}}
			now := time.Now()
			start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
			old := f.putLogFile(start, 0, 99, now.Add(-30*24*time.Hour))
			newest := f.putLogFile(start.Add(time.Minute), 100, 199, now)

			b.purgeTopicsPastRetention(context.Background())

			want := []string{old, newest}
			if retention.GetEnabled() && retention.GetRetentionSeconds() > 0 {
				want = []string{newest}
			}
			if files := f.partitionFiles(); !slices.Equal(files, want) {
				t.Fatalf("files left %v, want %v", files, want)
			}
		})
	}
}

// A leader whose fence another broker took deletes nothing.
func TestDeposedLeaderPurgesNothing(t *testing.T) {
	f, b := newFencingFiler(t)
	p, _ := newFencedPartition(t, b)
	now := time.Now()
	start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	f.putLogFile(start, 0, 99, now.Add(-3*time.Hour))
	f.putLogFile(start.Add(time.Minute), 100, 199, now.Add(-3*time.Hour))
	f.putLogFile(start.Add(2*time.Minute), 200, 299, now)
	taken := proto.Clone(f.entry(p.Fence.Path)).(*filer_pb.Entry)
	taken.Extended[s3_constants.ExtETagKey] = []byte("another broker's token")
	taken.Extended[mq.ExtendedAttrFenceEpoch] = []byte("2")
	f.put(p.Fence.Path, taken)
	files := f.partitionFiles()

	if err := b.purgeExpiredLogFiles(context.Background(), fenceTestTopic, p, now.Add(-time.Hour)); !errors.Is(err, errFenceLost) {
		t.Fatalf("purge under a taken fence: %v", err)
	}
	if left := f.partitionFiles(); !slices.Equal(left, files) {
		t.Fatalf("files left %v, want %v", left, files)
	}
	if !p.IsFenced() {
		t.Error("the refused purge did not mark the fence lost")
	}

	// once known lost, it does not try again
	before := len(f.transactions())
	if err := b.purgeExpiredLogFiles(context.Background(), fenceTestTopic, p, now.Add(-time.Hour)); !errors.Is(err, errFenceLost) {
		t.Fatalf("purge under a lost fence: %v", err)
	}
	if len(f.transactions()) != before {
		t.Error("sent a delete under a fence known lost")
	}
}

// A data file that records no offsets cannot be placed in offset order, so the
// purge keeps everything rather than risk deleting past a retained offset.
func TestPurgeKeepsAPartitionWithAFileOfUnknownOffsets(t *testing.T) {
	now := time.Now()
	start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	f, b := newFencingFiler(t)
	p, _ := newFencedPartition(t, b)
	// an expired file of unknown offsets, which may hold offsets above the retained one
	legacy := start.Add(5 * time.Minute).Format(topic.TIME_FORMAT)
	f.put(topic.PartitionDir(fenceTestTopic, fenceTestPartition)+"/"+legacy, &filer_pb.Entry{Name: legacy, Attributes: &filer_pb.FuseAttributes{Mtime: now.Add(-3 * time.Hour).Unix()}})
	retained := f.putLogFile(start, 0, 99, now.Add(-time.Minute))
	newest := f.putLogFile(start.Add(10*time.Minute), 200, 299, now)
	if err := b.purgeExpiredLogFiles(context.Background(), fenceTestTopic, p, now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if files := f.partitionFiles(); !slices.Equal(files, []string{retained, legacy, newest}) {
		t.Fatalf("files left %v, want all three kept", files)
	}
}

// An unranged parquet file whose source is gone may still hold that source's
// offsets past a retained file, so its group stays.
func TestPurgeKeepsAParquetGroupWhoseEndIsUnknown(t *testing.T) {
	f, b := newFencingFiler(t)
	p, _ := newFencedPartition(t, b)
	now := time.Now()
	start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	first := f.putLogFile(start, 0, 99, now.Add(-3*time.Hour))
	second := f.putLogFile(start.Add(time.Minute), 100, 199, now.Add(-time.Minute))
	gone := topic.LogFileName(start.Add(2*time.Minute), 200)
	parquet := f.putParquetFile(first, []string{first, gone}, now.Add(-2*time.Hour), now.Add(-2*time.Hour))
	newest := f.putLogFile(start.Add(3*time.Minute), 300, 399, now)

	if err := b.purgeExpiredLogFiles(context.Background(), fenceTestTopic, p, now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if files := f.partitionFiles(); !slices.Equal(files, []string{first, parquet, second, newest}) {
		t.Fatalf("files left %v; %s may hold offsets above the retained %s", files, parquet, second)
	}
}

// A partition is purged as soon as its leader loads it, so a topic too cold to
// stay loaded until the next periodic purge does not keep its expired files.
func TestLoadingAPartitionPurgesItsExpiredFiles(t *testing.T) {
	loads := map[string]func(b *MessageQueueBroker, conf *mq_pb.ConfigureTopicResponse) error{
		"assignment": func(b *MessageQueueBroker, conf *mq_pb.ConfigureTopicResponse) error {
			_, err := b.AssignTopicPartitions(context.Background(), &mq_pb.AssignTopicPartitionsRequest{
				Topic:                      fenceTestTopic.ToPbTopic(),
				BrokerPartitionAssignments: conf.BrokerPartitionAssignments,
			})
			return err
		},
		"lookup": func(b *MessageQueueBroker, conf *mq_pb.ConfigureTopicResponse) error {
			_, err := b.GetOrGenerateLocalPartition(fenceTestTopic, fenceTestPartition)
			return err
		},
	}
	for name, load := range loads {
		t.Run(name, func(t *testing.T) {
			f, b := newFencingFiler(t)
			b.localTopicManager = topic.NewLocalTopicManager()
			t.Cleanup(b.localTopicManager.Shutdown)
			conf := &mq_pb.ConfigureTopicResponse{
				BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: "127.0.0.1:17777", Epoch: 1}},
				Retention:                  &mq_pb.TopicRetention{RetentionSeconds: 3600, Enabled: true},
			}
			b.topicCache = map[string]*topicCacheEntry{fenceTestTopic.String(): {conf: conf, expiresAt: time.Now().Add(time.Hour)}}
			now := time.Now()
			start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
			f.putLogFile(start, 0, 99, now.Add(-3*time.Hour))
			f.putLogFile(start.Add(time.Minute), 100, 199, now.Add(-2*time.Hour))
			newest := f.putLogFile(start.Add(2*time.Minute), 200, 299, now)

			if err := load(b, conf); err != nil {
				t.Fatal(err)
			}
			for deadline := time.Now().Add(10 * time.Second); !slices.Equal(f.partitionFiles(), []string{newest}); time.Sleep(10 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatalf("files left %v after the load, want %v", f.partitionFiles(), []string{newest})
				}
			}
			p := b.localTopicManager.GetLocalPartition(fenceTestTopic, fenceTestPartition)
			for deadline := time.Now().Add(10 * time.Second); p.LogBuffer.GetLogStartOffset() != 200; time.Sleep(10 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatalf("log starts at %d, want 200", p.LogBuffer.GetLogStartOffset())
				}
			}
		})
	}
}

// A partition nothing loads still loses its expired files: the balancer hands it
// to its leader, whose load purges them. One with nothing to purge is left unloaded.
func TestBalancerLoadsAPartitionPastRetention(t *testing.T) {
	f, balancer := newFencingFiler(t)
	electBalancer(t, balancer)
	leader, leaderAddr := startBroker(t, balancer.currentFiler, nil)
	f.put("/topics/test", &filer_pb.Entry{Name: "test", IsDirectory: true})
	f.put(fenceTestTopic.Dir(), &filer_pb.Entry{Name: fenceTestTopic.Name, IsDirectory: true})
	if err := balancer.fca.SaveTopicConfToFiler(context.Background(), fenceTestTopic, &mq_pb.ConfigureTopicResponse{
		BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: leaderAddr, Epoch: 1}},
		Retention:                  &mq_pb.TopicRetention{RetentionSeconds: 3600, Enabled: true},
	}, nil); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	newest := f.putLogFile(start.Add(2*time.Minute), 200, 299, now.Add(-2*time.Hour))

	balancer.loadPartitionsPastRetention(context.Background())
	if p := leader.localTopicManager.GetLocalPartition(fenceTestTopic, fenceTestPartition); p != nil {
		t.Fatal("loaded a partition whose only file is the newest")
	}

	f.putLogFile(start, 0, 99, now.Add(-3*time.Hour))
	f.putLogFile(start.Add(time.Minute), 100, 199, now.Add(-2*time.Hour))
	balancer.loadPartitionsPastRetention(context.Background())
	for deadline := time.Now().Add(10 * time.Second); !slices.Equal(f.partitionFiles(), []string{newest}); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("files left %v, want %v", f.partitionFiles(), []string{newest})
		}
	}
}

// A leader that takes the hand-over of a partition past retention and never answers
// holds the balancer's retention pass only until the hand-over deadline.
func TestStalledLeaderDoesNotHoldTheRetentionPass(t *testing.T) {
	f, balancer := newFencingFiler(t)
	electBalancer(t, balancer)
	_, stalledAddr := startBroker(t, balancer.currentFiler, func(b *MessageQueueBroker) mq_pb.SeaweedMessagingServer {
		return stalledLeader{b}
	})
	f.put("/topics/test", &filer_pb.Entry{Name: "test", IsDirectory: true})
	f.put(fenceTestTopic.Dir(), &filer_pb.Entry{Name: fenceTestTopic.Name, IsDirectory: true})
	if err := balancer.fca.SaveTopicConfToFiler(context.Background(), fenceTestTopic, &mq_pb.ConfigureTopicResponse{
		BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: stalledAddr, Epoch: 1}},
		Retention:                  &mq_pb.TopicRetention{RetentionSeconds: 3600, Enabled: true},
	}, nil); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	f.putLogFile(start, 0, 99, now.Add(-3*time.Hour))
	f.putLogFile(start.Add(time.Minute), 100, 199, now.Add(-2*time.Hour))
	f.putLogFile(start.Add(2*time.Minute), 200, 299, now)

	defer func(timeout time.Duration) { generationPassTimeout = timeout }(generationPassTimeout)
	generationPassTimeout = 500 * time.Millisecond
	done := make(chan struct{})
	go func() {
		balancer.loadPartitionsPastRetention(context.Background())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("retention pass still waiting on a leader that never answers")
	}
}

// A filer that accepts the topic listing and stops answering must not hold the
// balancer's scans: the listing gives up and reports it.
func TestStoredTopicsListingGivesUpOnAStalledFiler(t *testing.T) {
	f, b := newFencingFiler(t)
	defer func(timeout time.Duration) { storedTopicsListTimeout = timeout }(storedTopicsListTimeout)
	storedTopicsListTimeout = 200 * time.Millisecond
	f.mu.Lock()
	f.stallLists = true
	f.mu.Unlock()

	done := make(chan error, 1)
	go func() {
		_, err := b.listStoredTopics(context.Background())
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a stalled listing reported success")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the topic listing waited on a stalled filer")
	}
}
