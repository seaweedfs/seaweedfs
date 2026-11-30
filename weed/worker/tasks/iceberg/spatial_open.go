package iceberg

import (
	"math"
	"time"

	"github.com/apache/iceberg-go"
)

// The spatial strategy leaves a time partition that is still open in the order it was written. A spatially compacted partition is ordered by location, so every row group spans all of
// its time range: on a day of vehicle positions (1.44 M rows), "where is every vehicle now" (the last ten minutes) read
// 2.51 MB of the compacted day against 0.04 MB of the rolls as written, while an area query read 2.74 MB against 19.4.
// So a day or hour partition is compacted only once it has closed and SpatialOpenPartitionGrace has passed (late
// batches still land in it): the rolls it holds by then are the bin min_input_files asks for, and the spatial order
// then serves the area questions a closed partition answers. Other strategies are unchanged (bin-pack keeps the
// write order), and so are coarser time partitions (a month would stay uncompacted for a month).

// timePartitionEnd is when the time range of a partition ends, for the first partition field whose transform is day
// or hour; ok is false when the spec has none (or the value is missing or not a number).
func timePartitionEnd(spec iceberg.PartitionSpec, partition map[int]any) (time.Time, bool) {
	for i := 0; i < spec.NumFields(); i++ {
		field := spec.Field(i)
		var unitSeconds int64
		switch field.Transform.(type) {
		case iceberg.DayTransform:
			unitSeconds = 86400
		case iceberg.HourTransform:
			unitSeconds = 3600
		default:
			continue
		}
		n, ok := partitionOrdinal(partition[field.FieldID])
		// in seconds, not a Duration: nanoseconds overflow outside 1677-2262, and a historical day would be held for
		// centuries
		if !ok || n >= math.MaxInt64/unitSeconds || n < math.MinInt64/unitSeconds {
			continue
		}
		return time.Unix((n+1)*unitSeconds, 0).UTC(), true
	}
	return time.Time{}, false
}

// partitionOrdinal is a day or hour partition value as days or hours since the epoch, however the manifest reader
// typed it.
func partitionOrdinal(v any) (int64, bool) {
	switch n := v.(type) {
	case iceberg.Date:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	case int:
		return int64(n), true
	}
	return 0, false
}

// holdOpenTimePartitions drops, under the spatial strategy, the bins of time partitions that have not closed plus
// the grace, and says when the first of them is released (the zero time when none was held): the planning index
// must not cache "nothing to compact" past it, or a table nobody writes to after midnight would keep its last day
// unordered.
func holdOpenTimePartitions(bins []compactionBin, specs map[int]iceberg.PartitionSpec, plan *compactionRewritePlan,
	config Config, now time.Time) ([]compactionBin, time.Time) {
	if plan == nil || plan.strategy != rewriteStrategySpatial || !config.SpatialHoldOpenPartitions {
		return bins, time.Time{}
	}
	var release time.Time
	kept := make([]compactionBin, 0, len(bins))
	for _, bin := range bins {
		// a drop-only bin writes nothing, and a bin the order cannot be laid over is bin-packed, in write order:
		// nothing to wait for
		if bin.DropOnly {
			kept = append(kept, bin)
			continue
		}
		if plan.spatial != nil {
			if _, ok := plan.spatial.extent(bin.Entries); !ok {
				kept = append(kept, bin)
				continue
			}
		}
		spec, ok := specs[int(bin.SpecID)]
		if ok {
			if end, isTime := timePartitionEnd(spec, bin.Partition); isTime {
				if at := end.Add(config.SpatialOpenPartitionGrace); now.Before(at) {
					if release.IsZero() || at.Before(release) {
						release = at
					}
					continue
				}
			}
		}
		kept = append(kept, bin)
	}
	return kept, release
}
