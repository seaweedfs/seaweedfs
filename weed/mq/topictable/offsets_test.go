package topictable

import (
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

func metadataWithSnapshots(t *testing.T, summaries ...map[string]string) table.Metadata {
	t.Helper()
	schema := mustSchema(t, nil)
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "s3://bucket/ns/t", nil)
	if err != nil {
		t.Fatal(err)
	}
	builder, err := table.MetadataBuilderFromBase(meta, "")
	if err != nil {
		t.Fatal(err)
	}
	var parent *int64
	for i, props := range summaries {
		id := int64(i + 1)
		snapshot := &table.Snapshot{SnapshotID: id, ParentSnapshotID: parent, SequenceNumber: id, TimestampMs: meta.LastUpdatedMillis() + id,
			ManifestList: "s3://bucket/ns/t/metadata/snap.avro", Summary: &table.Summary{Operation: table.OpAppend, Properties: props}}
		if err := builder.AddSnapshot(snapshot); err != nil {
			t.Fatal(err)
		}
		if err := builder.SetSnapshotRef(table.MainBranch, id, table.BranchRef); err != nil {
			t.Fatal(err)
		}
		parent = &snapshot.SnapshotID
	}
	built, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	return built
}

func TestCommittedOffsets(t *testing.T) {
	offsets, err := CommittedOffsets(metadataWithSnapshots(t))
	if err != nil || len(offsets) != 0 {
		t.Fatalf("no snapshot: %v %v, want an empty map", offsets, err)
	}

	committed := map[string]int64{"v2026-12-01-10-00-00/0000-4096": 150}
	// a maintenance rewrite on top that did not carry the map
	meta := metadataWithSnapshots(t, map[string]string{OffsetsProperty: EncodeOffsets(committed)}, map[string]string{"maintenance": "rewrite_manifests"})
	offsets, err = CommittedOffsets(meta)
	if err != nil || offsets["v2026-12-01-10-00-00/0000-4096"] != 150 || len(offsets) != 1 {
		t.Fatalf("got %v %v, want the ancestor's map", offsets, err)
	}

	if _, err = CommittedOffsets(metadataWithSnapshots(t, map[string]string{"added-records": "3"})); err == nil {
		t.Fatal("a table holding rows of no recorded offsets must not be written to")
	}
}
