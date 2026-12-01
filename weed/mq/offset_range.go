package mq

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"math"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// OffsetRange accumulates the offset ranges recorded on a partition's files.
type OffsetRange struct {
	earliest, latest       int64
	hasEarliest, hasLatest bool
	// data files that record no range, which may hold offsets below every recorded one
	unrangedLog     bool
	unrangedParquet [][]string
	names           map[string]bool
}

func (r *OffsetRange) Add(entry *filer_pb.Entry) {
	if entry.IsDirectory {
		return
	}
	extended := entry.Extended
	base, isParquet := strings.CutSuffix(entry.Name, ".parquet")
	_, notDataErr := topic.ParseLogFileTime(base)
	if b, ok := extended[ExtendedAttrOffsetMin]; ok && len(b) == 8 {
		if v := int64(binary.BigEndian.Uint64(b)); !r.hasEarliest || v < r.earliest {
			r.earliest, r.hasEarliest = v, true
		}
	} else if notDataErr == nil {
		if isParquet {
			var sources []string
			_ = json.Unmarshal(extended[ExtendedAttrSources], &sources)
			r.unrangedParquet = append(r.unrangedParquet, sources)
		} else {
			r.unrangedLog = true
		}
	}
	if b, ok := extended[ExtendedAttrOffsetMax]; ok && len(b) == 8 {
		if v := int64(binary.BigEndian.Uint64(b)); !r.hasLatest || v > r.latest {
			r.latest, r.hasLatest = v, true
		}
	}
	if r.names == nil {
		r.names = make(map[string]bool)
	}
	r.names[entry.Name] = true
}

// Bounds is the earliest recorded offset and the offset after the latest,
// both 0 when no file records a range. The earliest is 0 while a data file
// records no range, unless it is a parquet file whose sources are all present.
func (r *OffsetRange) Bounds() (earliestOffset, highWaterMark int64) {
	if r.hasEarliest && !r.hasUnknownOffsets() {
		earliestOffset = r.earliest
	}
	if r.hasLatest {
		highWaterMark = r.latest + 1
	}
	return
}

func (r *OffsetRange) hasUnknownOffsets() bool {
	if r.unrangedLog {
		return true
	}
	for _, sources := range r.unrangedParquet {
		if len(sources) == 0 {
			return true
		}
		for _, source := range sources {
			if !r.names[source] {
				return true
			}
		}
	}
	return false
}

// ReadOffsetRange scans every file of a partition directory, not just the
// filer's default listing page, for the offset ranges they record.
func ReadOffsetRange(ctx context.Context, client filer_pb.SeaweedFilerClient, partitionDir string) (earliestOffset, highWaterMark int64, err error) {
	var r OffsetRange
	err = filer_pb.SeaweedList(ctx, client, partitionDir, "", func(entry *filer_pb.Entry, isLast bool) error {
		r.Add(entry)
		return nil
	}, "", false, math.MaxInt32)
	if err != nil {
		return 0, 0, err
	}
	earliestOffset, highWaterMark = r.Bounds()
	return
}
