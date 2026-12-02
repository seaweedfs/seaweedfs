package iceberg

import (
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable"
)

func TestSummaryCarriesATopicTablesOffsets(t *testing.T) {
	offsets := `{"v2026-12-01-10-00-00/0000-4096":150}`
	parent := &table.Snapshot{Summary: &table.Summary{Operation: table.OpAppend, Properties: iceberg.Properties{topictable.OffsetsProperty: offsets}}}

	got := snapshotSummary{}.build(table.OpReplace, parent, map[string]string{"maintenance": "rewrite_manifests"})
	if got.Properties[topictable.OffsetsProperty] != offsets {
		t.Fatalf("a rewrite dropped the offset map: %v", got.Properties)
	}

	moved := `{"v2026-12-01-10-00-00/0000-4096":200}`
	got = snapshotSummary{}.build(table.OpAppend, parent, map[string]string{topictable.OffsetsProperty: moved})
	if got.Properties[topictable.OffsetsProperty] != moved {
		t.Fatalf("an append's own map was replaced by its parent's: %v", got.Properties)
	}
}
