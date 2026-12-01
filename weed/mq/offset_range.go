package mq

import (
	"context"
	"encoding/binary"
	"math"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// OffsetRange accumulates the offset ranges recorded on a partition's files,
// and the newest start second a log file is named by.
type OffsetRange struct {
	earliest, latest       int64
	hasEarliest, hasLatest bool
	newestLogFileTime      time.Time
}

func (r *OffsetRange) Add(entry *filer_pb.Entry) {
	if entry.IsDirectory {
		return
	}
	if b, ok := entry.Extended[ExtendedAttrOffsetMin]; ok && len(b) == 8 {
		if v := int64(binary.BigEndian.Uint64(b)); !r.hasEarliest || v < r.earliest {
			r.earliest, r.hasEarliest = v, true
		}
	}
	if b, ok := entry.Extended[ExtendedAttrOffsetMax]; ok && len(b) == 8 {
		if v := int64(binary.BigEndian.Uint64(b)); !r.hasLatest || v > r.latest {
			r.latest, r.hasLatest = v, true
		}
	}
	// compacted files, the fence and other entries do not parse as log file names
	if t, err := topic.ParseLogFileTime(entry.Name); err == nil && t.After(r.newestLogFileTime) {
		r.newestLogFileTime = t
	}
}

// Bounds is the earliest recorded offset and the offset after the latest,
// both 0 when no file records a range.
func (r *OffsetRange) Bounds() (earliestOffset, highWaterMark int64) {
	if r.hasEarliest {
		earliestOffset = r.earliest
	}
	if r.hasLatest {
		highWaterMark = r.latest + 1
	}
	return
}

// NewestLogFileTime is the latest start second naming a log file, zero when there is none.
func (r *OffsetRange) NewestLogFileTime() time.Time {
	return r.newestLogFileTime
}

// ReadOffsetRange scans every file of a partition directory, not just the
// filer's default listing page, for the offset ranges they record.
func ReadOffsetRange(ctx context.Context, client filer_pb.SeaweedFilerClient, partitionDir string) (r OffsetRange, err error) {
	err = filer_pb.SeaweedList(ctx, client, partitionDir, "", func(entry *filer_pb.Entry, isLast bool) error {
		r.Add(entry)
		return nil
	}, "", false, math.MaxInt32)
	return r, err
}
