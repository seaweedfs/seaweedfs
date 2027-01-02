package iceberg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// planningIndexVersion goes up when the same table can get another answer than
// before, so that one cached by an older version is computed again.
const planningIndexVersion = 5

type planningIndex struct {
	Version           int                            `json:"version,omitempty"`
	SnapshotID        int64                          `json:"snapshotId"`
	ManifestList      string                         `json:"manifestList,omitempty"`
	UpdatedAtMs       int64                          `json:"updatedAtMs"`
	DataManifestCount int64                          `json:"dataManifestCount,omitempty"`
	Compaction        *planningIndexCompaction       `json:"compaction,omitempty"`
	RewriteManifests  *planningIndexRewriteManifests `json:"rewriteManifests,omitempty"`
}

type planningIndexCompaction struct {
	ConfigHash string `json:"configHash"`
	Eligible   bool   `json:"eligible"`
	// RecheckAfterMs: an open time partition was held back (spatial_open.go) and is released then; past it the cached answer
	// is stale even when the table has not changed
	RecheckAfterMs int64 `json:"recheckAfterMs,omitempty"`
}

type planningIndexRewriteManifests struct {
	Threshold int64  `json:"threshold"`
	Where     string `json:"where,omitempty"`
	Eligible  bool   `json:"eligible"`
}

type tableMetadataEnvelope struct {
	// Format is the catalog's own record of what the table is. A native Lance
	// table has no Iceberg metadata at all, so without this the parse below
	// fails and the table is skipped as if it were corrupt.
	Format            string    `json:"format"`
	MetadataVersion   int       `json:"metadataVersion"`
	VersionToken      string    `json:"versionToken,omitempty"`
	MetadataLocation  string    `json:"metadataLocation,omitempty"`
	WarehouseLocation string    `json:"warehouseLocation,omitempty"`
	CreatedAt         time.Time `json:"createdAt"`
	Metadata          *struct {
		FullMetadata json.RawMessage `json:"fullMetadata,omitempty"`
	} `json:"metadata,omitempty"`
	PlanningIndex json.RawMessage `json:"planningIndex,omitempty"`
}

// tableState is the catalog's view of one table: its Iceberg metadata, the
// metadata file backing it, where its files live, and the cached planning index.
type tableState struct {
	Metadata         table.Metadata
	MetadataFileName string
	// MetadataVersion and VersionToken are what the record holds, which a
	// commit must still find there.
	MetadataVersion int
	VersionToken    string
	// MetadataLocation is the record's metadata file pointer, and the only
	// copy for a commit that outgrew the request-size limit.
	MetadataLocation string
	// CreatedAt identifies the registration: commits keep it, a drop and a new
	// registration at the same path do not.
	CreatedAt time.Time
	// DataPath is the bucket-relative directory holding metadata/ and data/.
	DataPath      string
	PlanningIndex *planningIndex
}

// tableTypeProperty is the Hive/Glue-style format marker. Catalogs that have no
// native concept of a non-Iceberg table register one as an Iceberg table with a
// placeholder schema and set this property instead; the Lance namespace's
// Iceberg REST adapter writes table_type=lance.
const tableTypeProperty = "table_type"

// errForeignFormat means the catalog entry belongs to a format this worker does
// not maintain. It is a normal outcome of scanning a mixed catalog, not damage.
var errForeignFormat = errors.New("not an iceberg table")

// isIcebergTableEntry reports whether a catalog entry is an Iceberg table this
// worker may rewrite. Views share the entry shape, and a foreign format
// registered through the catalog shares the location but not the file layout -
// a Lance dataset keeps its fragments under data/, where every one of them is
// unreferenced by the Iceberg metadata and so looks like an orphan.
func isIcebergTableEntry(extended map[string][]byte, meta table.Metadata) bool {
	if s3tables.EntryType(extended) != s3tables.EntryTypeTable {
		return false
	}
	tableType, ok := meta.Properties()[tableTypeProperty]
	return !ok || strings.EqualFold(tableType, "iceberg")
}

func parseTableMetadataEnvelope(metadataBytes []byte, bucketName, tablePath string) (*tableState, error) {
	var envelope tableMetadataEnvelope
	if err := json.Unmarshal(metadataBytes, &envelope); err != nil {
		return nil, fmt.Errorf("parse metadata xattr: %w", err)
	}
	if envelope.Format != "" && envelope.Format != s3tables.FormatIceberg {
		return nil, fmt.Errorf("%w: %s", errForeignFormat, envelope.Format)
	}
	var meta table.Metadata
	if envelope.Metadata != nil && len(envelope.Metadata.FullMetadata) > 0 {
		parsed, err := s3tables.ParseTableMetadata(envelope.Metadata.FullMetadata)
		if err != nil {
			return nil, fmt.Errorf("parse iceberg metadata: %w", err)
		}
		meta = parsed
	} else if envelope.MetadataLocation == "" {
		return nil, fmt.Errorf("no fullMetadata in table xattr")
	}

	var index *planningIndex
	if len(envelope.PlanningIndex) > 0 {
		if err := json.Unmarshal(envelope.PlanningIndex, &index); err != nil {
			glog.V(2).Infof("iceberg maintenance: ignoring invalid planning index cache: %v", err)
			index = nil
		}
	}

	metadataFileName := metadataFileNameFromLocation(envelope.MetadataLocation)
	if metadataFileName == "" {
		metadataFileName = fmt.Sprintf("v%d.metadata.json", envelope.MetadataVersion)
	}
	return &tableState{
		Metadata:         meta,
		MetadataFileName: metadataFileName,
		MetadataVersion:  envelope.MetadataVersion,
		VersionToken:     envelope.VersionToken,
		MetadataLocation: envelope.MetadataLocation,
		CreatedAt:        envelope.CreatedAt,
		DataPath:         tableDataPath(bucketName, tablePath, envelope.MetadataLocation, envelope.WarehouseLocation),
		PlanningIndex:    index,
	}, nil
}

// tableDataPath resolves the bucket-relative directory holding a table's files.
// The catalog records the table's real location in the metadata location, which
// is the catalog path only for tables the catalog placed there itself: a client
// creating a table through the REST catalog can be handed a location elsewhere
// in the bucket, e.g. "ns/table-<uuid>" when the catalog path was occupied.
// Without a metadata location inside the table's own bucket it is the warehouse
// location, as for the catalog, and the catalog path only when there is none.
func tableDataPath(bucketName, tablePath, metadataLocation, warehouseLocation string) string {
	bucketPath := s3tables.GetTableBucketPath(bucketName)
	root := s3tables.CatalogRecordRoot(bucketName, path.Join(bucketPath, tablePath), s3tables.FormatIceberg, metadataLocation, warehouseLocation)
	if rel, ok := cutPathPrefix(root, bucketPath); ok && rel != "" {
		return rel
	}
	return tablePath
}

func (idx *planningIndex) matchesSnapshot(meta table.Metadata) bool {
	if idx == nil || idx.Version != planningIndexVersion {
		return false
	}
	currentSnap := meta.CurrentSnapshot()
	if currentSnap == nil || currentSnap.ManifestList == "" {
		return false
	}
	return idx.SnapshotID == currentSnap.SnapshotID && idx.ManifestList == currentSnap.ManifestList
}

func (idx *planningIndex) compactionEligible(config Config) (bool, bool) {
	if idx == nil || idx.Compaction == nil {
		return false, false
	}
	if idx.Compaction.ConfigHash != compactionPlanningConfigHash(config) {
		return false, false
	}
	if idx.Compaction.RecheckAfterMs > 0 && time.Now().UnixMilli() >= idx.Compaction.RecheckAfterMs {
		return false, false
	}
	return idx.Compaction.Eligible, true
}

func (idx *planningIndex) rewriteManifestsEligible(config Config) (bool, bool) {
	if idx == nil || idx.RewriteManifests == nil {
		return false, false
	}
	if idx.RewriteManifests.Threshold != config.MinManifestsToRewrite || idx.RewriteManifests.Where != config.Where {
		return false, false
	}
	return idx.RewriteManifests.Eligible, true
}

func compactionPlanningConfigHash(config Config) string {
	// The open-partition hold and grace change which bins are eligible, and so does the spatial plan (its sort cap and
	// file order), so a cached answer must not survive a change of any of them. A change of the table property
	// seaweedfs.compaction.spatial-column is not seen here: the index is keyed on the snapshot, so that waits for the
	// next write. v2: older versions answered no for every table with files of several partition specs.
	hash := fmt.Sprintf("v2|target=%d|min=%d|delratio=%d|applydeletes=%t|strategy=%s|sortcap=%d|hold=%t|grace=%d|spatial=%t",
		config.TargetFileSizeBytes, config.MinInputFiles, config.DeleteRatioThresholdPercent, config.ApplyDeletes,
		config.RewriteStrategy, config.SortMaxInputBytes,
		config.SpatialHoldOpenPartitions, int64(config.SpatialOpenPartitionGrace/time.Second), config.SpatialClustering)
	if config.CompactMaxInputBytes > 0 {
		hash += fmt.Sprintf("|maxinput=%d", config.CompactMaxInputBytes)
	}
	if config.Where != "" {
		hash += "|where=" + config.Where
	}
	if config.CompactFullBins {
		hash += "|fullbins"
	}
	if config.SpatialClustering {
		hash += fmt.Sprintf("|tier=%d|tiercap=%d", spatialTierMinFiles, spatialTierMaxInputBytes)
	}
	return hash
}

func operationRequested(ops []string, wanted string) bool {
	for _, op := range ops {
		if op == wanted {
			return true
		}
	}
	return false
}

func mergePlanningIndexSections(index, existing *planningIndex) *planningIndex {
	if index == nil || existing == nil {
		return index
	}
	if index.Version != existing.Version || index.SnapshotID != existing.SnapshotID || index.ManifestList != existing.ManifestList {
		return index
	}
	if index.Compaction == nil && existing.Compaction != nil {
		compactionCopy := *existing.Compaction
		index.Compaction = &compactionCopy
	}
	if index.RewriteManifests == nil && existing.RewriteManifests != nil {
		rewriteCopy := *existing.RewriteManifests
		index.RewriteManifests = &rewriteCopy
	}
	return index
}

func buildPlanningIndexFromManifests(
	ctx context.Context,
	filerClient filer_pb.SeaweedFilerClient,
	bucketName, tablePath, dataPath string,
	meta table.Metadata,
	config Config,
	ops []string,
	manifests []iceberg.ManifestFile,
	predicate *partitionPredicate,
) (*planningIndex, error) {
	currentSnap := meta.CurrentSnapshot()
	if currentSnap == nil || currentSnap.ManifestList == "" {
		return nil, nil
	}

	index := &planningIndex{
		Version:           planningIndexVersion,
		SnapshotID:        currentSnap.SnapshotID,
		ManifestList:      currentSnap.ManifestList,
		UpdatedAtMs:       time.Now().UnixMilli(),
		DataManifestCount: countDataManifests(writableManifests(manifests, meta)),
	}

	if operationRequested(ops, "compact") {
		eligible, release, err := compactionEligibility(ctx, filerClient, bucketName, tablePath, dataPath, manifests, config, meta, predicate)
		if err != nil {
			return nil, err
		}
		index.Compaction = &planningIndexCompaction{
			ConfigHash: compactionPlanningConfigHash(config),
			Eligible:   eligible,
		}
		if !release.IsZero() {
			index.Compaction.RecheckAfterMs = release.UnixMilli()
		}
	}

	if operationRequested(ops, "rewrite_manifests") {
		eligible := index.DataManifestCount >= config.MinManifestsToRewrite
		if eligible && predicate != nil {
			inScope, err := countDataManifestsInScope(ctx, filerClient, bucketName, dataPath, writableManifests(manifests, meta), meta, predicate, config.MinManifestsToRewrite)
			if err != nil {
				return nil, err
			}
			eligible = inScope >= config.MinManifestsToRewrite
		}
		index.RewriteManifests = &planningIndexRewriteManifests{
			Threshold: config.MinManifestsToRewrite,
			Where:     config.Where,
			Eligible:  eligible,
		}
	}

	return index, nil
}

// persistPlanningIndex stores an index computed from the record that held
// versionToken. A commit since then, such as a schema change, may keep the
// snapshot but change the answer, so the index is dropped.
func persistPlanningIndex(
	ctx context.Context,
	client filer_pb.SeaweedFilerClient,
	bucketName, tablePath, versionToken string,
	index *planningIndex,
) error {
	if index == nil {
		return nil
	}

	tableDir := path.Join(s3tables.TablesPath, bucketName, tablePath)
	err := s3tables.MutateCatalogEntry(ctx, client, tableDir, nil, func(entry *filer_pb.Entry) error {
		if err := requireUnclaimedRecord(entry, ""); err != nil {
			return err
		}
		existingXattr, ok := entry.Extended[s3tables.ExtendedKeyMetadata]
		if !ok || len(existingXattr) == 0 {
			return fmt.Errorf("no metadata xattr on table entry")
		}

		var internalMeta map[string]json.RawMessage
		if err := json.Unmarshal(existingXattr, &internalMeta); err != nil {
			return fmt.Errorf("unmarshal metadata xattr: %w", err)
		}
		// Each attempt merges into a fresh copy, so a section copied from an
		// entry that lost the race is not written over a newer one.
		plan := *index
		merged := &plan
		if existingState, err := parseTableMetadataEnvelope(existingXattr, bucketName, tablePath); err == nil {
			if existingState.VersionToken != versionToken {
				return s3tables.ErrConcurrentUpdate
			}
			merged = mergePlanningIndexSections(merged, existingState.PlanningIndex)
		}

		indexJSON, err := json.Marshal(merged)
		if err != nil {
			return fmt.Errorf("marshal planning index: %w", err)
		}
		internalMeta["planningIndex"] = indexJSON

		updatedXattr, err := json.Marshal(internalMeta)
		if err != nil {
			return fmt.Errorf("marshal updated metadata xattr: %w", err)
		}
		entry.Extended[s3tables.ExtendedKeyMetadata] = updatedXattr
		return nil
	})
	// The index is advisory: one that lost a race is rebuilt by the next plan.
	if errors.Is(err, s3tables.ErrConcurrentUpdate) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("update table entry: %w", err)
	}
	return nil
}

// dropCachedCompactionPlan takes the cached compaction answer out of a table's catalog entry, so the next detection plans
// again although the table has not changed.
func dropCachedCompactionPlan(entry *filer_pb.Entry) error {
	raw := entry.Extended[s3tables.ExtendedKeyMetadata]
	var internalMeta, index map[string]json.RawMessage
	if err := json.Unmarshal(raw, &internalMeta); err != nil {
		return fmt.Errorf("unmarshal metadata xattr: %w", err)
	}
	if json.Unmarshal(internalMeta["planningIndex"], &index) != nil || index["compaction"] == nil {
		return nil
	}
	delete(index, "compaction")
	indexJSON, err := json.Marshal(index)
	if err != nil {
		return fmt.Errorf("marshal planning index: %w", err)
	}
	internalMeta["planningIndex"] = indexJSON
	if raw, err = json.Marshal(internalMeta); err != nil {
		return fmt.Errorf("marshal updated metadata xattr: %w", err)
	}
	entry.Extended[s3tables.ExtendedKeyMetadata] = raw
	return nil
}
