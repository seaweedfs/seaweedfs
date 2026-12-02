package topictable

import (
	"encoding/json"
	"fmt"

	"github.com/apache/iceberg-go/table"
)

// OffsetsProperty is the snapshot summary property mapping each _partition
// to the first offset not yet in the table, as JSON.
const OffsetsProperty = "seaweedfs.mq.offsets"

// CommittedOffsets is the offset map of the newest snapshot in the current
// snapshot's ancestry that records one: a maintenance rewrite that kept the
// rows may not carry it. A table with no snapshot has copied nothing; one
// whose ancestry records no map holds rows of unknown offsets, which no
// writer may add to.
func CommittedOffsets(meta table.Metadata) (map[string]int64, error) {
	return offsetsAsOf(meta, meta.CurrentSnapshot())
}

// offsetsAsOf is CommittedOffsets as of snapshot, nil for none.
func offsetsAsOf(meta table.Metadata, snapshot *table.Snapshot) (map[string]int64, error) {
	offsets := map[string]int64{}
	if snapshot == nil {
		return offsets, nil
	}
	for current := snapshot; current != nil; {
		if current.Summary != nil {
			if raw, ok := current.Summary.Properties[OffsetsProperty]; ok {
				if err := json.Unmarshal([]byte(raw), &offsets); err != nil {
					return nil, fmt.Errorf("snapshot %d %s: %w", current.SnapshotID, OffsetsProperty, err)
				}
				return offsets, nil
			}
		}
		if current.ParentSnapshotID == nil {
			break
		}
		current = meta.SnapshotByID(*current.ParentSnapshotID)
	}
	return nil, fmt.Errorf("snapshot %d and its ancestors record no %s", snapshot.SnapshotID, OffsetsProperty)
}

// EncodeOffsets renders an offset map for OffsetsProperty.
func EncodeOffsets(offsets map[string]int64) string {
	raw, _ := json.Marshal(offsets)
	return string(raw)
}
