package broker

import (
	"context"
	"slices"
	"testing"
	"time"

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
	b.topicCache[fenceTestTopic.String()] = &topicCacheEntry{conf: &mq_pb.ConfigureTopicResponse{Table: tb.Ref}, expiresAt: time.Now().Add(time.Hour)}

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

	if err := b.deleteTableCoveredLogs(context.Background(), fenceTestTopic, p, now.Add(topictable.LogDeleteGrace)); err != nil {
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
