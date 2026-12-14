package broker

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable/topictabletest"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
)

// A leader deletes, under its fence, the log files a grace-old snapshot of its
// table holds wholly, and keeps the rest and the newest file.
func TestLeaderDeletesLogFilesItsTableHolds(t *testing.T) {
	f, b := newFencingFiler(t)
	p, _ := newFencedPartition(t, b)
	tf := topictabletest.StartFiler(t)
	tb := topictabletest.NewTable(t, tf, fenceTestTopic, testRecordType)
	b.topicTables, b.tableFilers = tb.Catalog, tf.FilerClient()
	name := topictable.PartitionName(fenceTestTopic, fenceTestPartition)
	now := time.Now()
	tb.AppendAt(t, now, map[string]int64{name: 10}, topictabletest.File{Partition: name, Entries: tieredMessages(t, 0, 1, 2, 3, 4)})
	tb.AppendAt(t, now.Add(time.Minute), map[string]int64{name: 12}, topictabletest.File{Partition: name, Entries: tieredMessages(t, 10, 11)})
	useTopicConf(f, b, &mq_pb.ConfigureTopicResponse{Table: tb.Ref})

	start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	below := f.putLogFile(start, 0, 9, now)
	straddling := f.putLogFile(start.Add(time.Minute), 10, 11, now)
	newest := f.putLogFile(start.Add(2*time.Minute), 12, 14, now)
	before := len(f.transactions())

	if err := b.deleteTableCoveredLogs(context.Background(), fenceTestTopic, p, now); err != nil {
		t.Fatal(err)
	}
	if files := f.partitionFiles(); len(files) != 3 {
		t.Fatalf("deleted below a snapshot younger than the grace: %v left", files)
	}
	// the pass above first saw the snapshots
	seen := time.Now()

	if err := b.deleteTableCoveredLogs(context.Background(), fenceTestTopic, p, seen.Add(topictable.LogDeleteGrace)); err != nil {
		t.Fatal(err)
	}
	if files := f.partitionFiles(); !slices.Equal(files, []string{straddling, newest}) {
		t.Fatalf("files left %v, want %s deleted only", files, below)
	}
	txns := f.transactions()[before:]
	if len(txns) != 1 || txns[0].Mutations[0].Type != filer_pb.ObjectMutation_DELETE || txns[0].Condition.GetClauses()[0].Etags[0] != p.Fence.Token() {
		t.Errorf("transactions %v, want one fenced delete", txns)
	}

	if err := b.deleteTableCoveredLogs(context.Background(), fenceTestTopic, p, now.Add(time.Minute+topictable.LogDeleteGrace)); err != nil {
		t.Fatal(err)
	}
	if files := f.partitionFiles(); !slices.Equal(files, []string{newest}) {
		t.Fatalf("files left %v, want only %s", files, newest)
	}
}

// A snapshot whose table update landed long after its timestamp is new to
// readers then, and the leader cannot tell when it landed: it deletes below
// it, and its retention purge does too, only a grace after it first saw it.
func TestLeaderWaitsAGraceFromWhenItFirstSawASnapshot(t *testing.T) {
	f, b := newFencingFiler(t)
	p, _ := newFencedPartition(t, b)
	tf := topictabletest.StartFiler(t)
	tb := topictabletest.NewTable(t, tf, fenceTestTopic, testRecordType)
	b.topicTables, b.tableFilers = tb.Catalog, tf.FilerClient()
	name := topictable.PartitionName(fenceTestTopic, fenceTestPartition)
	stamped := time.Now()
	tb.AppendAt(t, stamped, map[string]int64{name: 10}, topictabletest.File{Partition: name, Entries: tieredMessages(t, 0, 1, 2, 3, 4)})
	useTopicConf(f, b, &mq_pb.ConfigureTopicResponse{Table: tb.Ref, Retention: &mq_pb.TopicRetention{Enabled: true, RetentionSeconds: 1}})

	start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	// both past the topic's retention too
	below := f.putLogFile(start, 0, 9, start)
	newest := f.putLogFile(start.Add(time.Minute), 10, 14, start)

	// a grace past the stamp, but the leader sees the snapshot only now
	graceOld := stamped.Add(topictable.LogDeleteGrace)
	saved := deletableNow
	t.Cleanup(func() { deletableNow = saved })
	deletableNow = func() time.Time { return graceOld }
	if err := b.deleteTableCoveredLogs(context.Background(), fenceTestTopic, p, graceOld); err != nil {
		t.Fatal(err)
	}
	b.purgePastRetention(context.Background(), fenceTestTopic, f.topicConf(t), p)
	if files := f.partitionFiles(); len(files) != 2 {
		t.Fatalf("deleted below a snapshot just seen: %v left", files)
	}

	seen := time.Now()
	if err := b.deleteTableCoveredLogs(context.Background(), fenceTestTopic, p, seen.Add(topictable.LogDeleteGrace)); err != nil {
		t.Fatal(err)
	}
	if files := f.partitionFiles(); !slices.Equal(files, []string{newest}) {
		t.Fatalf("files left %v a grace after the snapshot was first seen, want %s deleted", files, below)
	}
}

// A table rolled back to a lower mark since its view was cached keeps the
// logs above that mark: a delete checks the table itself, not a cached view.
func TestLeaderDeletesBelowTheMarkOfATableRolledBack(t *testing.T) {
	f, b := newFencingFiler(t)
	p, _ := newFencedPartition(t, b)
	tf := topictabletest.StartFiler(t)
	tb := topictabletest.NewTable(t, tf, fenceTestTopic, testRecordType)
	b.topicTables, b.tableFilers = tb.Catalog, tf.FilerClient()
	name := topictable.PartitionName(fenceTestTopic, fenceTestPartition)
	now := time.Now()
	tb.AppendAt(t, now, map[string]int64{name: 6}, topictabletest.File{Partition: name, Entries: tieredMessages(t, 0, 1, 2, 3, 4)})
	tb.AppendAt(t, now.Add(time.Minute), map[string]int64{name: 10}, topictabletest.File{Partition: name, Entries: tieredMessages(t, 6, 7, 8, 9)})
	useTopicConf(f, b, &mq_pb.ConfigureTopicResponse{Table: tb.Ref})

	start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	f.putLogFile(start, 0, 5, now)
	above := f.putLogFile(start.Add(time.Minute), 6, 9, now)
	newest := f.putLogFile(start.Add(2*time.Minute), 10, 19, now)

	// a reader caches the view at mark 10, then the owner rolls the table back to mark 6
	if _, err := b.topicTableView(context.Background(), fenceTestTopic, topictable.ViewRefresh); err != nil {
		t.Fatal(err)
	}
	tb.RollBack(t, 1)
	if err := b.deleteTableCoveredLogs(context.Background(), fenceTestTopic, p, now.Add(time.Minute+topictable.LogDeleteGrace)); err != nil {
		t.Fatal(err)
	}
	if files := f.partitionFiles(); !slices.Equal(files, []string{above, newest}) {
		t.Fatalf("files left %v, want %s kept: the table no longer holds it", files, above)
	}
}

// useTopicConf makes conf the test topic's, cached and stored, as a delete
// reads it from the filer.
func useTopicConf(f *fencingFiler, b *MessageQueueBroker, conf *mq_pb.ConfigureTopicResponse) {
	b.topicCache[fenceTestTopic.String()] = &topicCacheEntry{conf: conf, expiresAt: time.Now().Add(time.Hour)}
	f.put(topicConfPath, topicConfEntry(conf))
}

// A rollback landing while the leader deletes, after it listed what the
// table covered, keeps the files the table no longer holds; so does a detach.
func TestLeaderStopsDeletingWhenTheTableMovesBack(t *testing.T) {
	for name, move := range map[string]func(*topictabletest.Table, *fencingFiler, *MessageQueueBroker){
		"rolled back": func(tb *topictabletest.Table, _ *fencingFiler, _ *MessageQueueBroker) { tb.RollBack(t, 1) },
		"detached": func(_ *topictabletest.Table, f *fencingFiler, _ *MessageQueueBroker) {
			// as a configure leaving the table saves topic.conf, under the writer's lock this delete holds
			f.entries[topicConfPath] = topicConfEntry(&mq_pb.ConfigureTopicResponse{})
		},
	} {
		t.Run(name, func(t *testing.T) {
			f, b := newFencingFiler(t)
			p, _ := newFencedPartition(t, b)
			tf := topictabletest.StartFiler(t)
			tb := topictabletest.NewTable(t, tf, fenceTestTopic, testRecordType)
			b.topicTables, b.tableFilers = tb.Catalog, tf.FilerClient()
			tableName := topictable.PartitionName(fenceTestTopic, fenceTestPartition)
			now := time.Now()
			tb.AppendAt(t, now, map[string]int64{tableName: 6}, topictabletest.File{Partition: tableName, Entries: tieredMessages(t, 0, 1, 2, 3, 4)})
			tb.AppendAt(t, now.Add(time.Minute), map[string]int64{tableName: 10}, topictabletest.File{Partition: tableName, Entries: tieredMessages(t, 6, 7, 8, 9)})
			useTopicConf(f, b, &mq_pb.ConfigureTopicResponse{Table: tb.Ref})

			start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
			f.putLogFile(start, 0, 5, now)
			above := f.putLogFile(start.Add(time.Minute), 6, 9, now)
			newest := f.putLogFile(start.Add(2*time.Minute), 10, 19, now)
			moved := false
			f.beforeApply = func() {
				if !moved {
					moved = true
					move(tb, f, b)
				}
			}
			if err := b.deleteTableCoveredLogs(context.Background(), fenceTestTopic, p, now.Add(time.Minute+topictable.LogDeleteGrace)); err != nil {
				t.Fatal(err)
			}
			if files := f.partitionFiles(); !slices.Equal(files, []string{above, newest}) {
				t.Fatalf("files left %v, want %s kept", files, above)
			}
		})
	}
}

// A pass that finds no log file below the mark takes no lock, so it neither
// waits on a copy holding it nor holds up the next one.
func TestLeaderTakesNoLockWithNothingToDelete(t *testing.T) {
	saved := topicTableLockWait
	topicTableLockWait = time.Second
	t.Cleanup(func() { topicTableLockWait = saved })
	f, b := newFencingFiler(t)
	f.locks = lock_manager.NewLockManager()
	p, _ := newFencedPartition(t, b)
	tf := topictabletest.StartFiler(t)
	tb := topictabletest.NewTable(t, tf, fenceTestTopic, testRecordType)
	b.topicTables, b.tableFilers = tb.Catalog, tf.FilerClient()
	name := topictable.PartitionName(fenceTestTopic, fenceTestPartition)
	now := time.Now()
	tb.AppendAt(t, now, map[string]int64{name: 10}, topictabletest.File{Partition: name, Entries: tieredMessages(t, 0, 1, 2, 3, 4)})
	useTopicConf(f, b, &mq_pb.ConfigureTopicResponse{Table: tb.Ref})

	start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	above := f.putLogFile(start, 10, 14, now)
	newest := f.putLogFile(start.Add(time.Minute), 15, 19, now)
	writer := holdTopicTableLock(t, b)
	defer writer.Stop()

	if err := b.deleteTableCoveredLogs(context.Background(), fenceTestTopic, p, now.Add(topictable.LogDeleteGrace)); err != nil {
		t.Fatalf("delete with nothing covered while a copy holds the lock: %v", err)
	}
	if n := f.lockRefusals.Load(); n != 0 {
		t.Errorf("asked for the table writer's lock %d times with nothing to delete", n)
	}
	if files := f.partitionFiles(); !slices.Equal(files, []string{above, newest}) {
		t.Fatalf("files left %v", files)
	}
}

// A topic that leaves its table after the leader listed what the table held,
// before the delete takes its guard, keeps every listed file: readers take
// those offsets from the logs again.
func TestLeaderKeepsCoveredLogsOfATopicThatLeftItsTable(t *testing.T) {
	f, b := newFencingFiler(t)
	p, _ := newFencedPartition(t, b)
	tf := topictabletest.StartFiler(t)
	tb := topictabletest.NewTable(t, tf, fenceTestTopic, testRecordType)
	b.topicTables, b.tableFilers = tb.Catalog, tf.FilerClient()
	name := topictable.PartitionName(fenceTestTopic, fenceTestPartition)
	now := time.Now()
	tb.AppendAt(t, now, map[string]int64{name: 10}, topictabletest.File{Partition: name, Entries: tieredMessages(t, 0, 1, 2, 3, 4)})
	useTopicConf(f, b, &mq_pb.ConfigureTopicResponse{Table: tb.Ref})

	start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	f.putLogFile(start, 0, 5, now)
	f.putLogFile(start.Add(time.Minute), 6, 9, now)
	f.putLogFile(start.Add(2*time.Minute), 10, 19, now)
	partitionDir := topic.PartitionDir(fenceTestTopic, fenceTestPartition)
	f.onList = func(dir string) {
		if dir == partitionDir {
			// the owner detaches the topic while the leader lists
			f.put(topicConfPath, topicConfEntry(&mq_pb.ConfigureTopicResponse{}))
		}
	}
	if err := b.deleteTableCoveredLogs(context.Background(), fenceTestTopic, p, now.Add(topictable.LogDeleteGrace)); err != nil {
		t.Fatal(err)
	}
	if files := f.partitionFiles(); len(files) != 3 {
		t.Fatalf("files left %v, want all 3 once the topic left its table", files)
	}
}

// A topic without a table loses no log file to it.
func TestNoTableDeletesNoLogFile(t *testing.T) {
	f, b := newFencingFiler(t)
	p, _ := newFencedPartition(t, b)
	b.topicCache[fenceTestTopic.String()] = &topicCacheEntry{conf: &mq_pb.ConfigureTopicResponse{}, expiresAt: time.Now().Add(time.Hour)}
	start := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	f.putLogFile(start, 0, 9, time.Now())
	f.putLogFile(start.Add(time.Minute), 10, 19, time.Now())
	if err := b.deleteTableCoveredLogs(context.Background(), fenceTestTopic, p, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if files := f.partitionFiles(); len(files) != 2 {
		t.Errorf("files left %v", files)
	}
}
