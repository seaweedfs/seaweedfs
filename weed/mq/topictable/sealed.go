package topictable

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/logstore"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// PartitionName is a partition's _partition value: its directory under the
// topic, <generation>/<start>-<stop>.
func PartitionName(t topic.Topic, p topic.Partition) string {
	return strings.TrimPrefix(topic.PartitionDir(t, p), t.Dir()+"/")
}

// Partitions lists every partition of every generation of t, oldest
// generation first.
func Partitions(ctx context.Context, client filer_pb.FilerClient, t topic.Topic) ([]topic.Partition, error) {
	dirs, err := t.DiscoverPartitions(ctx, client)
	if err != nil {
		return nil, err
	}
	partitions := make([]topic.Partition, 0, len(dirs))
	for _, dir := range dirs {
		generation, err := topic.ParseTopicVersion(path.Base(path.Dir(dir)))
		if err != nil {
			continue
		}
		start, stop := topic.ParsePartitionBoundary(path.Base(dir))
		partitions = append(partitions, topic.Partition{
			RangeStart: start,
			RangeStop:  stop,
			RingSize:   topic.PartitionCount,
			UnixTimeNs: generation.UnixNano(),
		})
	}
	slices.SortFunc(partitions, func(a, b topic.Partition) int {
		return cmp.Or(cmp.Compare(a.UnixTimeNs, b.UnixTimeNs), cmp.Compare(a.RangeStart, b.RangeStart))
	})
	return partitions, nil
}

// Sealed is the part of a partition's flushed data its leader will never
// write again, so the table may take it.
type Sealed struct {
	Partition topic.Partition
	Name      string
	// End is the first offset past the sealed files, 0 when nothing is sealed.
	End int64
	// Files are the sealed log files and compacted parquet files, by first offset.
	Files []*filer_pb.Entry
}

// ReadSealed finds what of partition p of t is sealed. A flushed log file is
// written whole, once, under the fence, so every log file is sealed except
// the one holding the highest offsets, which the leader may still be
// following with a window it has not landed yet. A sealed fence takes no
// more windows, so then every file is. Parquet files mq.topic.compact left
// are rewrites of earlier logs and always sealed. Files recording no offset
// range predate offsets and are never copied.
func ReadSealed(ctx context.Context, client filer_pb.SeaweedFilerClient, t topic.Topic, p topic.Partition) (*Sealed, error) {
	dir := topic.PartitionDir(t, p)
	// the fence is read before the listing, so a file landing after a seal is in a later window
	fenceSealed := false
	resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: topic.PartitionFenceName})
	switch {
	case err == nil:
		fenceSealed = string(resp.Entry.Extended[mq.ExtendedAttrFenceSealed]) == "true"
	case !errors.Is(err, filer_pb.ErrNotFound):
		return nil, fmt.Errorf("read fence of %s: %w", dir, err)
	}

	var logs, parquets []*filer_pb.Entry
	err = filer_pb.SeaweedList(ctx, client, dir, "", func(entry *filer_pb.Entry, isLast bool) error {
		if entry.IsDirectory || entry.Name == topic.PartitionFenceName || strings.HasSuffix(entry.Name, ".offset") {
			return nil
		}
		if _, _, ok := logstore.LogFileOffsets(entry); !ok {
			return nil
		}
		if strings.HasSuffix(entry.Name, ".parquet") {
			parquets = append(parquets, entry)
		} else {
			logs = append(logs, entry)
		}
		return nil
	}, "", false, math.MaxInt32)
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return nil, fmt.Errorf("list %s: %w", dir, err)
	}

	byFirstOffset := func(a, b *filer_pb.Entry) int {
		aMin, _, _ := logstore.LogFileOffsets(a)
		bMin, _, _ := logstore.LogFileOffsets(b)
		return cmp.Compare(aMin, bMin)
	}
	slices.SortStableFunc(logs, byFirstOffset)
	if !fenceSealed && len(logs) > 0 {
		logs = logs[:len(logs)-1]
	}
	sealed := &Sealed{Partition: p, Name: PartitionName(t, p), Files: append(parquets, logs...)}
	slices.SortStableFunc(sealed.Files, byFirstOffset)
	for _, file := range sealed.Files {
		_, maxOffset, _ := logstore.LogFileOffsets(file)
		sealed.End = max(sealed.End, maxOffset+1)
	}
	return sealed, nil
}

// Pending is the size of the sealed files holding offsets at or after from,
// and when the oldest of them was written.
func (s *Sealed) Pending(from int64) (bytes int64, oldest time.Time) {
	for _, file := range s.Files {
		if _, maxOffset, _ := logstore.LogFileOffsets(file); maxOffset < from {
			continue
		}
		bytes += int64(filer.FileSize(file))
		written := time.Unix(file.GetAttributes().GetCrtime(), 0)
		if oldest.IsZero() || written.Before(oldest) {
			oldest = written
		}
	}
	return bytes, oldest
}
