package mq

import (
	"context"
	"encoding/binary"
	"math"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// OffsetRange accumulates the offset ranges recorded on a partition's files.
type OffsetRange struct {
	earliest, latest       int64
	hasEarliest, hasLatest bool
}

func (r *OffsetRange) Add(extended map[string][]byte) {
	if b, ok := extended[ExtendedAttrOffsetMin]; ok && len(b) == 8 {
		if v := int64(binary.BigEndian.Uint64(b)); !r.hasEarliest || v < r.earliest {
			r.earliest, r.hasEarliest = v, true
		}
	}
	if b, ok := extended[ExtendedAttrOffsetMax]; ok && len(b) == 8 {
		if v := int64(binary.BigEndian.Uint64(b)); !r.hasLatest || v > r.latest {
			r.latest, r.hasLatest = v, true
		}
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

// ReadOffsetRange scans every file of a partition directory, not just the
// filer's default listing page, for the offset ranges they record.
func ReadOffsetRange(ctx context.Context, client filer_pb.SeaweedFilerClient, partitionDir string) (earliestOffset, highWaterMark int64, err error) {
	var r OffsetRange
	err = filer_pb.SeaweedList(ctx, client, partitionDir, "", func(entry *filer_pb.Entry, isLast bool) error {
		if !entry.IsDirectory {
			r.Add(entry.Extended)
		}
		return nil
	}, "", false, math.MaxInt32)
	if err != nil {
		return 0, 0, err
	}
	earliestOffset, highWaterMark = r.Bounds()
	return
}
