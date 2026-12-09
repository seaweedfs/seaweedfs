package iceberg

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestTopicTableDetection(t *testing.T) {
	f := newTopicTableFixture(t, nil)
	p := partitionOf(gen2, 0, 4096)
	now := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	ctx := context.Background()
	due := func() string {
		t.Helper()
		reason, err := topicTableDueReason(ctx, f.client, f.topic, f.table, now)
		if err != nil {
			t.Fatal(err)
		}
		return reason
	}

	// the leader's file alone, however old, is not sealed
	first := f.writeLog(t, p, now.Add(-time.Minute), entries(0, 2, now)...)
	f.writeLog(t, p, now.Add(-time.Hour), entries(2, 4, now)...)
	if reason := due(); reason != "" {
		t.Fatalf("due on a fresh small sealed file and the active one: %s", reason)
	}

	dir := topic.PartitionDir(f.topic, p)
	sealedFile := f.fs.getEntry(dir, first)
	sealedFile.Attributes.Crtime = now.Add(-topicTableDueAge).Unix()
	if reason := due(); !strings.Contains(reason, "sealed file from") {
		t.Fatalf("a sealed file %s old: due %q", topicTableDueAge, reason)
	}

	sealedFile.Attributes.Crtime = now.Unix()
	sealedFile.Attributes.FileSize = topicTableDueBytes
	if reason := due(); !strings.Contains(reason, "sealed bytes") {
		t.Fatalf("%d sealed bytes: due %q", topicTableDueBytes, reason)
	}

	found, scanErrors := scanTopicTables(ctx, f.client, now)
	if len(scanErrors) != 0 || len(found) != 1 || found[0].topic != f.topic || !topictable.SameTable(found[0].table, f.table) {
		t.Fatalf("scan found %+v errors %v", found, scanErrors)
	}

	// copied, nothing sealed is left past the table's offsets
	f.copy(t)
	if reason := due(); reason != "" {
		t.Fatalf("due after the copy: %s", reason)
	}

	// a topic without a table is not looked at
	f.writeConf(t, nil, nil)
	if found, _ := scanTopicTables(ctx, f.client, now); len(found) != 0 {
		t.Fatalf("scan found %+v for a topic without a table", found)
	}
}

// stallTopicConf makes the fixture's filer take every read of topic.conf and
// not answer until the test ends.
func stallTopicConf(t *testing.T, f *topicTableFixture) {
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	f.fs.beforeLookup = func(_ *fakeFilerServer, req *filer_pb.LookupDirectoryEntryRequest) {
		if req.Name == filer.TopicConfFile {
			<-release
		}
	}
}

// A job cancelled while the filer stalls a read of topic.conf ends at once
// and lets the table writer's lock go.
func TestTopicTableJobEndsWithItsContext(t *testing.T) {
	f := newTopicTableFixture(t, nil)
	stallTopicConf(t, f)
	address := pb.NewServerAddressWithGrpcPort(f.address.String(), f.address.Port)
	handler := NewTopicTableHandler(grpc.WithTransportCredentials(insecure.NewCredentials()))
	request := &plugin_pb.ExecuteJobRequest{Job: &plugin_pb.JobSpec{JobId: "j1", JobType: topicTableJobType, Parameters: map[string]*plugin_pb.ConfigValue{
		"topic_namespace":  stringValue(f.topic.Namespace),
		"topic_name":       stringValue(f.topic.Name),
		"table_bucket_arn": stringValue(f.table.TableBucketArn),
		"table_namespace":  stringValue(f.table.Namespace),
		"table_name":       stringValue(f.table.Name),
		"filer_address":    stringValue(string(address)),
	}}}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	sender := &recordingExecutionSender{}
	go func() { done <- handler.Execute(ctx, request, sender) }()
	time.Sleep(500 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("a cancelled job still waits on the stalled filer")
	}
	if sender.completed == nil || sender.completed.Success {
		t.Fatalf("a cancelled job reported %+v", sender.completed)
	}

	lock, err := cluster.NewLockClient(grpc.WithTransportCredentials(insecure.NewCredentials()), address).
		NewBlockingLongLivedLockWithin(topictable.LockKey(f.topic), "next writer", 30*time.Second, 5*time.Second)
	if err != nil {
		t.Fatalf("the table writer's lock after a cancelled job: %v", err)
	}
	lock.Stop()
}

// Detection gives up on a stalled filer when its context ends.
func TestTopicTableDetectionEndsWithItsContext(t *testing.T) {
	f := newTopicTableFixture(t, nil)
	stallTopicConf(t, f)
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	start := time.Now()
	found, scanErrors := scanTopicTables(ctx, f.client, time.Now())
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("the scan took %s", elapsed)
	}
	if len(found) != 0 || len(scanErrors) == 0 {
		t.Fatalf("scan found %+v errors %v, want the stalled read reported", found, scanErrors)
	}
}

// A run deletes logs only a grace after its worker first loaded the snapshot
// holding them, so the run that copied a retired partition's last file may
// leave them all. Once that snapshot is a grace old, detection proposes the
// topic again for a run to delete them.
func TestTopicTableDetectionProposesTheCleanupOfCoveredLogs(t *testing.T) {
	f := newTopicTableFixture(t, nil)
	p := partitionOf(gen2, 0, 4096)
	ts := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	ctx := context.Background()
	f.fence(p, true)
	f.writeLog(t, p, ts, entries(0, 5, ts)...)
	f.writeLog(t, p, ts, entries(5, 9, ts)...)
	f.writeLog(t, p, ts, entries(9, 12, ts)...)
	if result := f.copy(t); !result.committed {
		t.Fatalf("copy %+v", result)
	}
	logs := func() int {
		n := 0
		for _, entry := range f.fs.listDir(topic.PartitionDir(f.topic, p)) {
			if _, err := topic.ParseLogFileTime(entry.Name); err == nil {
				n++
			}
		}
		return n
	}
	if n := logs(); n != 3 {
		t.Fatalf("%d logs right after the copy, want all 3", n)
	}
	due := func(now time.Time) string {
		t.Helper()
		reason, err := topicTableDueReason(ctx, f.client, f.topic, f.table, now)
		if err != nil {
			t.Fatal(err)
		}
		return reason
	}
	if reason := due(time.Now()); reason != "" {
		t.Fatalf("due on logs a fresh snapshot holds: %s", reason)
	}
	later := time.Now().Add(2 * topictable.LogDeleteGrace)
	if reason := due(later); !strings.Contains(reason, "log files its table holds") {
		t.Fatalf("logs a grace-old snapshot holds: due %q", reason)
	}

	clock := appendClock
	t.Cleanup(func() { appendClock = clock })
	appendClock = func() time.Time { return later }
	f.copy(t)
	if n := logs(); n != 1 {
		t.Fatalf("%d logs after the cleanup run, want only the newest", n)
	}
	if reason := due(later); reason != "" {
		t.Fatalf("due after the cleanup run: %s", reason)
	}
}
