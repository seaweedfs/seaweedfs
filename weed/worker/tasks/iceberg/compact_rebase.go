package iceberg

import (
	"context"
	"fmt"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// compactionBase is the table state a compaction's commit builds on: the head
// it planned against, or a later one it was rebased onto.
type compactionBase struct {
	meta             table.Metadata
	metadataFileName string
	snapshot         *table.Snapshot
	specs            map[int]iceberg.PartitionSpec
	manifestsSchema  *iceberg.Schema
	entries          []iceberg.ManifestEntry // live data files
	deleteManifests  []iceberg.ManifestFile
}

// rebaseCompaction is the current head as the base of a compaction planned on
// an earlier one, or errStalePlan when the merge no longer holds there. A merge
// replaces files by one with the same live rows, so it stays right as long as
// every file it replaces is still in the table as it was and no delete file was
// added, removed or rewritten since. What else changed is files the merge did
// not touch, which the new manifests carry on. The schema, the partition spec and
// the format version must not have moved either: the merged files are written
// for them.
func rebaseCompaction(
	ctx context.Context,
	filerClient filer_pb.SeaweedFilerClient,
	bucketName, tablePath, dataPath string,
	config Config,
	planned *compactionBase,
	replaced map[string]struct{},
) (*compactionBase, error) {
	state, err := loadCurrentMetadata(ctx, filerClient, bucketName, tablePath)
	if err != nil {
		return nil, fmt.Errorf("load metadata: %w", err)
	}
	if err := config.bindRegistration(state); err != nil {
		return nil, err
	}
	meta := state.Metadata
	snapshot := meta.CurrentSnapshot()
	switch {
	case meta.TableUUID() != planned.meta.TableUUID() || state.DataPath != dataPath:
		return nil, fmt.Errorf("%w: another table took its place", errStalePlan)
	case snapshot == nil || snapshot.ManifestList == "":
		return nil, fmt.Errorf("%w: no current snapshot", errStalePlan)
	case mainIsBehind(meta):
		return nil, fmt.Errorf("%w: main is behind the table's last commit", errStalePlan)
	case meta.FormatVersion() != planned.meta.FormatVersion():
		return nil, fmt.Errorf("%w: format version changed", errStalePlan)
	case meta.CurrentSchema().ID != planned.meta.CurrentSchema().ID:
		return nil, fmt.Errorf("%w: schema changed", errStalePlan)
	case meta.DefaultPartitionSpec() != planned.meta.DefaultPartitionSpec():
		return nil, fmt.Errorf("%w: partition spec changed", errStalePlan)
	}

	manifests, err := loadCurrentManifests(ctx, filerClient, bucketName, dataPath, meta)
	if err != nil {
		return nil, err
	}
	base := &compactionBase{
		meta: meta, metadataFileName: state.MetadataFileName, snapshot: snapshot,
		specs: specByID(meta), manifestsSchema: manifestSchema(meta),
	}
	if err := checkManifestSpecs(manifests, base.specs, base.manifestsSchema); err != nil {
		return nil, fmt.Errorf("%w: %v", errStalePlan, err)
	}

	deletes := make(map[string]struct{}, len(planned.deleteManifests))
	for _, mf := range planned.deleteManifests {
		deletes[mf.FilePath()] = struct{}{}
	}
	var dataManifests []iceberg.ManifestFile
	for _, mf := range manifests {
		if mf.ManifestContent() == iceberg.ManifestContentData {
			dataManifests = append(dataManifests, mf)
			continue
		}
		if _, ok := deletes[mf.FilePath()]; !ok {
			return nil, fmt.Errorf("%w: delete files changed", errStalePlan)
		}
		base.deleteManifests = append(base.deleteManifests, mf)
	}
	if len(base.deleteManifests) != len(planned.deleteManifests) {
		return nil, fmt.Errorf("%w: delete files changed", errStalePlan)
	}

	merged := make(map[string]iceberg.ManifestEntry, len(replaced))
	for _, entry := range planned.entries {
		if _, ok := replaced[entry.DataFile().FilePath()]; ok {
			merged[entry.DataFile().FilePath()] = entry
		}
	}
	live := 0
	var reader s3tables.ManifestReader
	for _, mf := range dataManifests {
		data, err := loadFileByIcebergPath(ctx, filerClient, bucketName, dataPath, mf.FilePath())
		if err != nil {
			return nil, fmt.Errorf("read manifest %s: %w", mf.FilePath(), err)
		}
		entries, err := reader.ReadManifest(mf, data, true, base.specs, base.manifestsSchema)
		if err != nil {
			return nil, fmt.Errorf("parse manifest %s: %w", mf.FilePath(), err)
		}
		for _, entry := range entries {
			if was, ok := merged[entry.DataFile().FilePath()]; ok {
				// A file added again has a later sequence number: deletes the merge
				// applied to it do not apply any more. And the first commit after an
				// upgrade to v3 gives the rows ids the merged file does not have.
				if entry.DataSequenceNumber() != was.DataSequenceNumber() || !equalInt64(entry.DataFile().FirstRowID(), was.DataFile().FirstRowID()) {
					return nil, fmt.Errorf("%w: %s was added again or got row ids", errStalePlan, entry.DataFile().FilePath())
				}
				live++
			}
		}
		base.entries = append(base.entries, entries...)
	}
	if live != len(replaced) {
		return nil, fmt.Errorf("%w: %d of the %d merged files are in the table", errStalePlan, live, len(replaced))
	}
	return base, nil
}

func equalInt64(a, b *int64) bool {
	return a == nil && b == nil || a != nil && b != nil && *a == *b
}
