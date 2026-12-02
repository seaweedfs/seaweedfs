package iceberg

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable"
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
