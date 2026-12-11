package topictable

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/mq/logstore"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// LogDeleteGrace is how old a snapshot is, and how long ago its deleter first
// loaded it, before the log files below its offsets go. A reader's view of
// the table is at most ViewRefresh old, so it already reads those offsets
// from the table, never from a file being deleted.
const LogDeleteGrace = time.Minute

// Sightings maps a table's snapshots to when a load of the table first
// returned them. A load returns a snapshot only once its table update has
// landed, so its sighting bounds when readers could first see it, however
// late the update landed after the snapshot's timestamp.
type Sightings map[int64]time.Time

// Sight is s with the snapshots of meta it lacks sighted at at, and without
// the ones meta no longer holds.
func (s Sightings) Sight(meta table.Metadata, at time.Time) Sightings {
	sighted := make(Sightings, len(meta.Snapshots()))
	for _, snapshot := range meta.Snapshots() {
		if seen, ok := s[snapshot.SnapshotID]; ok {
			sighted[snapshot.SnapshotID] = seen
		} else {
			sighted[snapshot.SnapshotID] = at
		}
	}
	return sighted
}

// DeletableOffsets maps each _partition to the offset its log files may be
// deleted below at now: the offset map of the newest snapshot in the current
// ancestry committed and sighted in seen LogDeleteGrace before now, empty
// when there is none.
func DeletableOffsets(meta table.Metadata, seen Sightings, now time.Time) (map[string]int64, error) {
	cutoff := now.Add(-LogDeleteGrace)
	for snapshot := meta.CurrentSnapshot(); snapshot != nil; {
		if sighted, ok := seen[snapshot.SnapshotID]; ok && !sighted.After(cutoff) && snapshot.TimestampMs <= cutoff.UnixMilli() {
			return offsetsAsOf(meta, snapshot)
		}
		if snapshot.ParentSnapshotID == nil {
			break
		}
		snapshot = meta.SnapshotByID(*snapshot.ParentSnapshotID)
	}
	return map[string]int64{}, nil
}

// CoveredLogFiles lists the log files and compacted parquet of partition p
// of t that hold only offsets below mark, which the table holds and readers
// take from it. A file recording no offset range is kept, and so is the one
// holding the partition's highest offset: the leader may still flush past it
// and a reload continues the partition's offsets from it.
func CoveredLogFiles(ctx context.Context, client filer_pb.SeaweedFilerClient, t topic.Topic, p topic.Partition, mark int64) ([]*filer_pb.Entry, error) {
	if mark <= 0 {
		return nil, nil
	}
	var files []*filer_pb.Entry
	newest, newestOffset := -1, int64(math.MinInt64)
	err := filer_pb.SeaweedList(ctx, client, topic.PartitionDir(t, p), "", func(entry *filer_pb.Entry, isLast bool) error {
		if entry.IsDirectory {
			return nil
		}
		if _, err := topic.ParseLogFileTime(strings.TrimSuffix(entry.Name, ".parquet")); err != nil {
			return nil
		}
		if _, maxOffset, ok := logstore.LogFileOffsets(entry); ok && maxOffset >= newestOffset {
			newest, newestOffset = len(files), maxOffset
		}
		files = append(files, entry)
		return nil
	}, "", false, math.MaxInt32)
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return nil, err
	}
	var covered []*filer_pb.Entry
	for i, file := range files {
		if _, maxOffset, ok := logstore.LogFileOffsets(file); ok && maxOffset < mark && i != newest {
			covered = append(covered, file)
		}
	}
	return covered, nil
}

// DeleteCoveredLogFiles deletes CoveredLogFiles of partition p of t at mark,
// as the topic's writer does once its commit is LogDeleteGrace old, and
// returns their names. Before each file, recheck, when set, gives the mark
// as it is then; the deletes stop at the first file not below it, or at its
// error.
func DeleteCoveredLogFiles(ctx context.Context, client filer_pb.SeaweedFilerClient, t topic.Topic, p topic.Partition, mark int64, recheck func() (int64, error)) ([]string, error) {
	covered, err := CoveredLogFiles(ctx, client, t, p, mark)
	if err != nil {
		return nil, err
	}
	dir := topic.PartitionDir(t, p)
	var deleted []string
	for _, file := range covered {
		if recheck != nil {
			if mark, err = recheck(); err != nil {
				return deleted, err
			}
			if _, last, _ := logstore.LogFileOffsets(file); last >= mark {
				return deleted, nil
			}
		}
		if err := filer_pb.DoRemove(ctx, client, dir, file.Name, true, false, false, false, nil); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			return deleted, fmt.Errorf("delete %s/%s: %w", dir, file.Name, err)
		}
		deleted = append(deleted, file.Name)
	}
	return deleted, nil
}

// DeletableMark is DeletableOffsets of the view's snapshot for partition, by
// when the views of the table first sighted each snapshot.
func (v *View) DeletableMark(partition string, now time.Time) (int64, error) {
	if v.meta == nil {
		return 0, nil
	}
	offsets, err := DeletableOffsets(v.meta, v.seen, now)
	return offsets[partition], err
}
