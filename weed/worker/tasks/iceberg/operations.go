package iceberg

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"path"
	"sort"
	"strings"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_objectlock"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// errStalePlan is returned by a commit mutation when the table head has
// advanced since planning. The caller should not retry the same plan.
var errStalePlan = errors.New("stale plan: table head changed since planning")

// bindRegistration ties config to the registration state was read from; a
// state of another registration is a stale plan.
func (c *Config) bindRegistration(state *tableState) error {
	if c.registration == nil {
		c.registration = &state.CreatedAt
	} else if !state.CreatedAt.Equal(*c.registration) {
		return fmt.Errorf("%w: table registered again", errStalePlan)
	}
	return nil
}

// errMetadataVersionConflict is returned when the xattr update detects a
// concurrent metadata version change (compare-and-swap failure).
var errMetadataVersionConflict = errors.New("metadata version conflict")

// errCommitOutcomeUnknown is an update of the table entry that failed without
// an answer, which the filer may still have applied.
var errCommitOutcomeUnknown = errors.New("commit outcome unknown")

// ---------------------------------------------------------------------------
// Operation: Expire Snapshots
// ---------------------------------------------------------------------------

// expireSnapshots removes old snapshots from the table metadata and cleans up
// their manifest list files.
func (h *Handler) expireSnapshots(
	ctx context.Context,
	filerClient filer_pb.SeaweedFilerClient,
	bucketName, tablePath string,
	config Config,
) (string, map[string]int64, error) {
	start := time.Now()
	// Load current metadata
	state, err := loadCurrentMetadata(ctx, filerClient, bucketName, tablePath)
	if err != nil {
		return "", nil, fmt.Errorf("load metadata: %w", err)
	}
	if err := config.bindRegistration(state); err != nil {
		return "", nil, err
	}
	meta, dataPath := state.Metadata, state.DataPath

	snapshots := meta.Snapshots()
	if len(snapshots) == 0 {
		return "no snapshots", nil, nil
	}

	currentSnap := meta.CurrentSnapshot()
	var currentSnapID int64
	if currentSnap != nil {
		currentSnapID = currentSnap.SnapshotID
	}

	toExpire := snapshotsToExpire(meta, config, time.Now().UnixMilli())
	if len(toExpire) == 0 {
		return "no snapshots expired", nil, nil
	}

	// Split snapshots into expired and kept sets
	expireSet := make(map[int64]struct{}, len(toExpire))
	for _, id := range toExpire {
		expireSet[id] = struct{}{}
	}
	var expiredSnaps, keptSnaps []table.Snapshot
	for _, snap := range snapshots {
		if _, ok := expireSet[snap.SnapshotID]; ok {
			expiredSnaps = append(expiredSnaps, snap)
		} else {
			keptSnaps = append(keptSnaps, snap)
		}
	}

	// Collect all files referenced by each set before modifying metadata.
	// This lets us determine which files become unreferenced.
	expiredFiles, err := collectSnapshotFiles(ctx, filerClient, bucketName, dataPath, expiredSnaps)
	if err != nil {
		return "", nil, fmt.Errorf("collect expired snapshot files: %w", err)
	}
	keptFiles, err := collectSnapshotFiles(ctx, filerClient, bucketName, dataPath, keptSnaps)
	if err != nil {
		return "", nil, fmt.Errorf("collect kept snapshot files: %w", err)
	}

	// Resolve kept file paths for consistent comparison
	keptFilerPaths := make(map[string]struct{}, len(keptFiles))
	for f := range keptFiles {
		addFilerPathSpellings(keptFilerPaths, bucketName, dataPath, f)
	}
	plannedLists := make(map[int64]string, len(snapshots))
	for _, snap := range snapshots {
		plannedLists[snap.SnapshotID] = snap.ManifestList
	}

	// Use MetadataBuilder to remove snapshots and create new metadata
	err = h.commitWithRetry(ctx, filerClient, bucketName, tablePath, state.MetadataFileName, config, func(currentMeta table.Metadata, builder *table.MetadataBuilder) error {
		// Guard: verify table head hasn't changed since we planned
		cs := currentMeta.CurrentSnapshot()
		if (cs == nil) != (currentSnapID == 0) || (cs != nil && cs.SnapshotID != currentSnapID) {
			return errStalePlan
		}
		// A tag or branch created since planning can pin a snapshot this plan
		// expires without moving the head, and RemoveSnapshots would drop that
		// ref along with it. Re-plan instead.
		nowProtected := protectedSnapshots(currentMeta, time.Now().UnixMilli())
		for _, id := range toExpire {
			if _, pinned := nowProtected[id]; pinned {
				return errStalePlan
			}
		}
		// The kept files were collected from the planned snapshots; one
		// added since can reference files this plan deletes.
		for _, snap := range currentMeta.Snapshots() {
			if list, ok := plannedLists[snap.SnapshotID]; !ok || list != snap.ManifestList {
				return errStalePlan
			}
		}
		return builder.RemoveSnapshots(toExpire, false)
	})
	if err != nil {
		return "", nil, fmt.Errorf("commit snapshot expiration: %w", err)
	}

	// Delete files exclusively referenced by expired snapshots (best-effort).
	// A table dropped since the commit can leave its files to a registration
	// that took the same root, and that one may still reference them.
	if current, err := loadCurrentMetadata(ctx, filerClient, bucketName, tablePath); err != nil || !current.CreatedAt.Equal(state.CreatedAt) {
		glog.Warningf("iceberg maintenance: keeping the files of expired snapshots of %s/%s, its registration changed after the commit: %v", bucketName, tablePath, err)
		expiredFiles = nil
	}
	tableBase := path.Join(s3tables.TablesPath, bucketName, dataPath) + "/"
	deletedCount := 0
	for filePath := range expiredFiles {
		entry, resolved, err := lookupResolvedEntry(ctx, filerClient, bucketName, dataPath, filePath)
		if err != nil {
			if !isFilerNotFound(err) {
				glog.Warningf("iceberg maintenance: cannot resolve expired file %s: %v", filePath, err)
			}
			continue
		}
		if !strings.HasPrefix(resolved, tableBase) {
			glog.Warningf("iceberg maintenance: refusing to delete %s outside table path", resolved)
			continue
		}
		if _, stillReferenced := keptFilerPaths[resolved]; stillReferenced {
			continue
		}
		// The orphan cleanup takes it once the lock has ended.
		if s3_objectlock.EntryHasActiveLock(entry, time.Now()) {
			continue
		}
		if delErr := deleteFilerFile(ctx, filerClient, path.Dir(resolved), path.Base(resolved)); delErr != nil {
			glog.Warningf("iceberg maintenance: failed to delete unreferenced file %s: %v", filePath, delErr)
		} else {
			deletedCount++
		}
	}

	metrics := map[string]int64{
		MetricSnapshotsExpired: int64(len(toExpire)),
		MetricFilesDeleted:     int64(deletedCount),
		MetricDurationMs:       time.Since(start).Milliseconds(),
	}
	return fmt.Sprintf("expired %d snapshot(s), deleted %d unreferenced file(s)", len(toExpire), deletedCount), metrics, nil
}

// snapshotsToExpire returns the snapshot IDs that fall outside the configured
// retention. Detection and execution both call it so a table is only proposed
// for expiry when the run would actually remove something.
func snapshotsToExpire(meta table.Metadata, config Config, nowMs int64) []int64 {
	var currentSnapID int64
	if currentSnap := meta.CurrentSnapshot(); currentSnap != nil {
		currentSnapID = currentSnap.SnapshotID
	}
	retentionMs := config.SnapshotRetentionMs
	protected := protectedSnapshots(meta, nowMs)

	// Sort snapshots by timestamp descending (most recent first) so that
	// the keep-count logic always preserves the newest snapshots.
	sorted := make([]table.Snapshot, len(meta.Snapshots()))
	copy(sorted, meta.Snapshots())
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].TimestampMs > sorted[j].TimestampMs
	})

	// Walk from newest to oldest. The current snapshot is always kept.
	// Among the remaining, keep up to MaxSnapshotsToKeep-1 (since current
	// counts toward the quota). Expire the rest only if they exceed the
	// retention window; snapshots within the window are kept regardless.
	var toExpire []int64
	var kept int64
	for _, snap := range sorted {
		if snap.SnapshotID == currentSnapID {
			kept++
			continue
		}
		if _, isProtected := protected[snap.SnapshotID]; isProtected {
			kept++
			continue
		}
		if kept < config.MaxSnapshotsToKeep {
			kept++
			continue
		}
		if nowMs-snap.TimestampMs > retentionMs {
			toExpire = append(toExpire, snap.SnapshotID)
		} else {
			kept++
		}
	}
	return toExpire
}

// protectedSnapshots returns the snapshots that named refs hold in place.
// A branch head or a tag pins its snapshot no matter how old it is, and a
// branch may carry its own retention overrides for the ancestors behind it.
// iceberg-go's RemoveSnapshots drops any ref whose snapshot is gone without
// complaint, so expiring one of these would silently delete the tag and then
// the files it pointed at.
func protectedSnapshots(meta table.Metadata, nowMs int64) map[int64]struct{} {
	protected := make(map[int64]struct{})
	byID := make(map[int64]table.Snapshot)
	for _, snap := range meta.Snapshots() {
		byID[snap.SnapshotID] = snap
	}

	for _, ref := range meta.Refs() {
		protected[ref.SnapshotID] = struct{}{}
		if ref.Type != table.BranchRef {
			continue
		}
		// Without overrides the branch keeps only its head here; the ancestors
		// behind it stay under the worker's own retention config.
		if ref.MinSnapshotsToKeep == nil && ref.MaxSnapshotAgeMs == nil {
			continue
		}
		minToKeep := 1
		if ref.MinSnapshotsToKeep != nil {
			minToKeep = *ref.MinSnapshotsToKeep
		}
		seen := make(map[int64]struct{})
		kept := 0
		for id := ref.SnapshotID; ; {
			if _, looped := seen[id]; looped {
				break
			}
			seen[id] = struct{}{}
			snap, ok := byID[id]
			if !ok {
				break
			}
			withinAge := ref.MaxSnapshotAgeMs != nil && nowMs-snap.TimestampMs <= *ref.MaxSnapshotAgeMs
			if kept >= minToKeep && !withinAge {
				break
			}
			protected[snap.SnapshotID] = struct{}{}
			kept++
			if snap.ParentSnapshotID == nil {
				break
			}
			id = *snap.ParentSnapshotID
		}
	}
	return protected
}

// collectSnapshotFiles returns all file paths (manifest lists, manifest files,
// data files) referenced by the given snapshots. It returns an error if any
// manifest list or manifest cannot be read/parsed, to prevent delete decisions
// based on incomplete reference data.
func collectSnapshotFiles(
	ctx context.Context,
	filerClient filer_pb.SeaweedFilerClient,
	bucketName, dataPath string,
	snapshots []table.Snapshot,
) (map[string]struct{}, error) {
	files := make(map[string]struct{})
	var reader s3tables.ManifestReader
	// Snapshots share most of their manifests, and may share a list.
	readLists, read := make(map[string]struct{}), make(map[string]struct{})
	for _, snap := range snapshots {
		if snap.ManifestList == "" {
			continue
		}
		files[snap.ManifestList] = struct{}{}
		if _, ok := readLists[snap.ManifestList]; ok {
			continue
		}
		readLists[snap.ManifestList] = struct{}{}

		manifestListData, err := loadFileByIcebergPath(ctx, filerClient, bucketName, dataPath, snap.ManifestList)
		if err != nil {
			return nil, fmt.Errorf("read manifest list %s: %w", snap.ManifestList, err)
		}
		manifests, err := reader.ReadManifestList(manifestListData)
		if err != nil {
			return nil, fmt.Errorf("parse manifest list %s: %w", snap.ManifestList, err)
		}

		for _, mf := range manifests {
			files[mf.FilePath()] = struct{}{}
			if _, ok := read[mf.FilePath()]; ok {
				continue
			}
			read[mf.FilePath()] = struct{}{}

			manifestData, err := loadFileByIcebergPath(ctx, filerClient, bucketName, dataPath, mf.FilePath())
			if err != nil {
				return nil, fmt.Errorf("read manifest %s: %w", mf.FilePath(), err)
			}
			entries, err := reader.ReadManifest(mf, manifestData, false, nil, nil)
			if err != nil {
				return nil, fmt.Errorf("parse manifest %s: %w", mf.FilePath(), err)
			}
			for _, entry := range entries {
				files[entry.DataFile().FilePath()] = struct{}{}
			}
		}
	}
	return files, nil
}

// ---------------------------------------------------------------------------
// Operation: Remove Orphans
// ---------------------------------------------------------------------------

// removeOrphans finds and deletes unreferenced files from the table's
// metadata/ and data/ directories.
func (h *Handler) removeOrphans(
	ctx context.Context,
	filerClient filer_pb.SeaweedFilerClient,
	bucketName, tablePath string,
	config Config,
) (string, map[string]int64, error) {
	start := time.Now()
	// Load current metadata
	state, err := loadCurrentMetadata(ctx, filerClient, bucketName, tablePath)
	if err != nil {
		return "", nil, fmt.Errorf("load metadata: %w", err)
	}
	if err := config.bindRegistration(state); err != nil {
		return "", nil, err
	}
	roots, err := s3tables.CatalogRecordRoots(ctx, filerClient, bucketName)
	if err != nil {
		return "", nil, fmt.Errorf("list catalog records: %w", err)
	}
	bucketPath := path.Join(s3tables.TablesPath, bucketName)
	if filesShared(roots, path.Join(bucketPath, tablePath), path.Join(bucketPath, state.DataPath)) {
		return "skipped: location shared with another table or view", nil, nil
	}

	orphanCandidates, err := collectOrphanCandidates(ctx, filerClient, bucketName, state.DataPath, state.Metadata, state.MetadataFileName, config.OrphanOlderThanHours)
	if err != nil {
		return "", nil, fmt.Errorf("collect orphan candidates: %w", err)
	}

	orphanCount := 0
	for _, candidate := range orphanCandidates {
		if delErr := deleteFilerFile(ctx, filerClient, candidate.Dir, candidate.Entry.Name); delErr != nil {
			glog.Warningf("iceberg maintenance: failed to delete orphan %s/%s: %v", candidate.Dir, candidate.Entry.Name, delErr)
		} else {
			orphanCount++
		}
	}

	metrics := map[string]int64{
		MetricOrphansRemoved: int64(orphanCount),
		MetricDurationMs:     time.Since(start).Milliseconds(),
	}
	return fmt.Sprintf("removed %d orphan file(s)", orphanCount), metrics, nil
}

func collectOrphanCandidates(
	ctx context.Context,
	filerClient filer_pb.SeaweedFilerClient,
	bucketName, dataPath string,
	meta table.Metadata,
	metadataFileName string,
	orphanOlderThanHours int64,
) ([]filerFileEntry, error) {
	referencedFiles, err := collectSnapshotFiles(ctx, filerClient, bucketName, dataPath, meta.Snapshots())
	if err != nil {
		return nil, fmt.Errorf("collect referenced files: %w", err)
	}

	referencedFiles[path.Join("metadata", metadataFileName)] = struct{}{}
	// Table-root readers (DuckDB iceberg_scan, Hadoop tables) open this to find
	// the current metadata; nothing in the metadata references it.
	referencedFiles[path.Join("metadata", "version-hint.text")] = struct{}{}
	for mle := range meta.PreviousFiles() {
		referencedFiles[mle.MetadataFile] = struct{}{}
	}
	for sf := range meta.Statistics() {
		referencedFiles[sf.StatisticsPath] = struct{}{}
	}
	for psf := range meta.PartitionStatistics() {
		referencedFiles[psf.StatisticsPath] = struct{}{}
	}

	referencedFilerPaths := make(map[string]struct{}, len(referencedFiles))
	for ref := range referencedFiles {
		// Writers percent-escape partition directory names (e.g. "a=1" stored
		// as "a%3D1" in the manifest path), but the S3 layer decodes the key
		// before it lands on the filer. Match every spelling the resolver can
		// return, or a live file is counted as an orphan and deleted.
		addFilerPathSpellings(referencedFilerPaths, bucketName, dataPath, ref)
	}

	tableBasePath := path.Join(s3tables.TablesPath, bucketName, dataPath)
	safetyThreshold := time.Now().Add(-time.Duration(orphanOlderThanHours) * time.Hour)
	var candidates []filerFileEntry

	for _, subdir := range []string{"metadata", "data"} {
		dirPath := path.Join(tableBasePath, subdir)
		fileEntries, err := walkFilerEntries(ctx, filerClient, dirPath)
		if err != nil {
			glog.V(2).Infof("iceberg maintenance: cannot walk %s: %v", dirPath, err)
			continue
		}

		for _, fe := range fileEntries {
			entry := fe.Entry
			if _, isReferenced := referencedFilerPaths[path.Join(fe.Dir, entry.Name)]; isReferenced {
				continue
			}
			if entry.Attributes == nil {
				continue
			}
			if time.Unix(entry.Attributes.Mtime, 0).After(safetyThreshold) {
				continue
			}
			if s3_objectlock.EntryHasActiveLock(entry, time.Now()) {
				continue
			}
			candidates = append(candidates, fe)
		}
	}

	return candidates, nil
}

// ---------------------------------------------------------------------------
// Operation: Rewrite Manifests
// ---------------------------------------------------------------------------

// rewriteManifests merges small manifests into fewer, larger ones.
func (h *Handler) rewriteManifests(
	ctx context.Context,
	filerClient filer_pb.SeaweedFilerClient,
	bucketName, tablePath string,
	config Config,
) (string, map[string]int64, error) {
	start := time.Now()
	// Load current metadata
	state, err := loadCurrentMetadata(ctx, filerClient, bucketName, tablePath)
	if err != nil {
		return "", nil, fmt.Errorf("load metadata: %w", err)
	}
	if err := config.bindRegistration(state); err != nil {
		return "", nil, err
	}
	meta, dataPath := state.Metadata, state.DataPath
	if mainIsBehind(meta) {
		return skippedMainBehind, nil, nil
	}
	predicate, err := parsePartitionPredicate(config.Where, meta)
	if err != nil {
		return "", nil, err
	}

	currentSnap := meta.CurrentSnapshot()
	if currentSnap == nil || currentSnap.ManifestList == "" {
		return "no current snapshot", nil, nil
	}

	// Read manifest list
	manifestListData, err := loadFileByIcebergPath(ctx, filerClient, bucketName, dataPath, currentSnap.ManifestList)
	if err != nil {
		return "", nil, fmt.Errorf("read manifest list: %w", err)
	}

	var reader s3tables.ManifestReader
	manifests, err := reader.ReadManifestList(manifestListData)
	if err != nil {
		return "", nil, fmt.Errorf("parse manifest list: %w", err)
	}

	// Separate data manifests from delete manifests. Only data manifests
	// are candidates for rewriting; delete manifests are carried forward.
	var dataManifests []iceberg.ManifestFile
	for _, mf := range manifests {
		if mf.ManifestContent() == iceberg.ManifestContentData {
			dataManifests = append(dataManifests, mf)
		}
	}

	// Collect all entries from data manifests, grouped by partition spec ID
	// so we write one merged manifest per spec (required for spec-evolved tables).
	type specEntries struct {
		specID  int32
		spec    iceberg.PartitionSpec
		entries []iceberg.ManifestEntry
	}
	specMap := make(map[int32]*specEntries)

	// Build a lookup from spec ID to PartitionSpec
	specByID := specByID(meta)
	schema := manifestSchema(meta)
	var carriedDataManifests []iceberg.ManifestFile
	var manifestsRewritten int64

	for _, mf := range dataManifests {
		if spec, ok := specByID[int(mf.PartitionSpecID())]; ok && checkSpecSources(spec, schema) != nil {
			carriedDataManifests = append(carriedDataManifests, mf)
			continue
		}
		manifestData, err := loadFileByIcebergPath(ctx, filerClient, bucketName, dataPath, mf.FilePath())
		if err != nil {
			return "", nil, fmt.Errorf("read manifest %s: %w", mf.FilePath(), err)
		}
		entries, err := reader.ReadManifest(mf, manifestData, true, specByID, schema)
		if err != nil {
			return "", nil, fmt.Errorf("parse manifest %s: %w", mf.FilePath(), err)
		}
		sid := mf.PartitionSpecID()
		spec, found := specByID[int(sid)]
		if !found {
			return "", nil, fmt.Errorf("partition spec %d not found in table metadata", sid)
		}

		if predicate != nil {
			inScope, err := predicate.matchesAll(spec, entries)
			if err != nil {
				return "", nil, err
			}
			if !inScope {
				carriedDataManifests = append(carriedDataManifests, mf)
				continue
			}
		}

		if len(entries) == 0 {
			if err := checkNoLiveFiles(mf, manifestData, specByID, schema); err != nil {
				return "", nil, err
			}
			// Every file it lists has left the table: it goes, and no manifest is
			// written for a spec without files, which the writer refuses.
			manifestsRewritten++
			continue
		}

		se, ok := specMap[sid]
		if !ok {
			se = &specEntries{specID: sid, spec: spec}
			specMap[sid] = se
		}
		for _, entry := range entries {
			// The file was in the table before, only its manifest changes.
			snap := entry.SnapshotID()
			se.entries = append(se.entries, iceberg.NewManifestEntry(iceberg.EntryStatusEXISTING, &snap,
				manifestEntrySeqNum(entry), manifestEntryFileSeqNum(entry), entry.DataFile()))
		}
		manifestsRewritten++
	}

	if manifestsRewritten < config.MinManifestsToRewrite {
		return fmt.Sprintf("only %d data manifests, below threshold of %d", manifestsRewritten, config.MinManifestsToRewrite), nil, nil
	}

	if len(specMap) == 0 {
		return "no data entries to rewrite", nil, nil
	}
	if manifestsRewritten <= int64(len(specMap)) {
		return fmt.Sprintf("nothing to merge: %d data manifests of as many partition specs", manifestsRewritten), nil, nil
	}

	version := meta.FormatVersion()
	snapshotID := currentSnap.SnapshotID
	newSnapshotID := time.Now().UnixMilli()
	newSeqNum := nextSequenceNumber(meta)
	artifactSuffix := compactRandomSuffix()
	metaDir := path.Join(s3tables.TablesPath, bucketName, dataPath, "metadata")

	// Track written artifacts so we can clean them up if the commit fails.
	type artifact struct {
		dir, fileName string
	}
	var writtenArtifacts []artifact
	keepArtifacts := false

	defer func() {
		if keepArtifacts || len(writtenArtifacts) == 0 {
			return
		}
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		for _, a := range writtenArtifacts {
			if err := deleteFilerFile(cleanupCtx, filerClient, a.dir, a.fileName); err != nil {
				glog.Warningf("iceberg rewrite-manifests: failed to clean up artifact %s/%s: %v", a.dir, a.fileName, err)
			}
		}
	}()

	// Write one merged manifest per partition spec
	var newManifests []iceberg.ManifestFile
	newManifests = append(newManifests, carriedDataManifests...)
	totalEntries := 0
	for _, se := range specMap {
		totalEntries += len(se.entries)
		manifestFileName := fmt.Sprintf("merged-%d-%s-spec%d.avro", newSnapshotID, artifactSuffix, se.specID)
		manifestPath := absoluteIcebergPath(bucketName, dataPath, "metadata", manifestFileName)

		var manifestBuf bytes.Buffer
		mergedManifest, err := iceberg.WriteManifest(
			manifestPath,
			&manifestBuf,
			version,
			se.spec,
			schema,
			newSnapshotID,
			se.entries,
		)
		if err != nil {
			return "", nil, fmt.Errorf("write merged manifest for spec %d: %w", se.specID, err)
		}

		if err := saveFilerFile(ctx, filerClient, metaDir, manifestFileName, manifestBuf.Bytes()); err != nil {
			return "", nil, fmt.Errorf("save merged manifest for spec %d: %w", se.specID, err)
		}
		writtenArtifacts = append(writtenArtifacts, artifact{dir: metaDir, fileName: manifestFileName})
		newManifests = append(newManifests, mergedManifest)
	}

	// Include any delete manifests that were not rewritten
	for _, mf := range manifests {
		if mf.ManifestContent() != iceberg.ManifestContentData {
			newManifests = append(newManifests, mf)
		}
	}

	// v3 row lineage (row_lineage.go): the merged manifests are assigned first_row_id from the table's next-row-id; the
	// data files keep the first_row_id they carry, so no row is renumbered
	firstRowID := rowLineageFirstRowID(meta)
	var manifestListBuf bytes.Buffer
	addedRows, err := writeManifestList(version, &manifestListBuf, newSnapshotID, &snapshotID, &newSeqNum, firstRowID, newManifests)
	if err != nil {
		return "", nil, fmt.Errorf("write manifest list: %w", err)
	}

	// Save new manifest list
	manifestListFileName := fmt.Sprintf("snap-%d-%s.avro", newSnapshotID, artifactSuffix)
	if err := saveFilerFile(ctx, filerClient, metaDir, manifestListFileName, manifestListBuf.Bytes()); err != nil {
		return "", nil, fmt.Errorf("save manifest list: %w", err)
	}
	writtenArtifacts = append(writtenArtifacts, artifact{dir: metaDir, fileName: manifestListFileName})

	// Create new snapshot with the rewritten manifest list
	manifestListLocation := absoluteIcebergPath(bucketName, dataPath, "metadata", manifestListFileName)

	err = h.commitWithRetry(ctx, filerClient, bucketName, tablePath, state.MetadataFileName, config, func(currentMeta table.Metadata, builder *table.MetadataBuilder) error {
		// Guard: verify table head hasn't advanced since we planned.
		// The merged manifest and manifest list were built against snapshotID;
		// if the head moved, they reference stale state.
		cs, err := checkCommitPlan(currentMeta, snapshotID, version, firstRowID)
		if err != nil {
			return err
		}

		newSnapshot := &table.Snapshot{
			SnapshotID:       newSnapshotID,
			ParentSnapshotID: &snapshotID,
			SequenceNumber:   newSeqNum,
			TimestampMs:      commitTimestamp(currentMeta),
			ManifestList:     manifestListLocation,
			// Merging manifests changes no file, so the totals carry over.
			Summary: snapshotSummary{}.build(table.OpReplace, cs, map[string]string{"maintenance": "rewrite_manifests"}),
			SchemaID: func() *int {
				id := schema.ID
				return &id
			}(),
		}
		setRowLineage(newSnapshot, version, firstRowID, addedRows)
		if err := builder.AddSnapshot(newSnapshot); err != nil {
			return err
		}
		return builder.SetSnapshotRef(
			table.MainBranch,
			newSnapshotID,
			table.BranchRef,
		)
	})
	if err != nil {
		// a commit that may have landed references what was written, so orphan removal decides
		keepArtifacts = errors.Is(err, errCommitOutcomeUnknown)
		return "", nil, fmt.Errorf("commit manifest rewrite: %w", err)
	}

	keepArtifacts = true
	metrics := map[string]int64{
		MetricManifestsRewritten: manifestsRewritten,
		MetricEntriesTotal:       int64(totalEntries),
		MetricDurationMs:         time.Since(start).Milliseconds(),
	}
	return fmt.Sprintf("rewrote %d manifests into %d (%d entries)", manifestsRewritten, len(specMap), totalEntries), metrics, nil
}

// ---------------------------------------------------------------------------
// Commit Protocol with Retry
// ---------------------------------------------------------------------------

// checkNoLiveFiles refuses to take a manifest that reads as one without live
// files for that when it may have been cut short: the manifest list counts live
// files in it, or does not say (the counts are optional in v1) and the manifest
// has no entry at all, not even of a file that left.
func checkNoLiveFiles(mf iceberg.ManifestFile, data []byte, specs map[int]iceberg.PartitionSpec, schema *iceberg.Schema) error {
	added, existing := mf.AddedDataFiles(), mf.ExistingDataFiles()
	if added > 0 || existing > 0 {
		return fmt.Errorf("manifest %s holds no live file, the manifest list counts %d added and %d existing", mf.FilePath(), added, existing)
	}
	if added == 0 && existing == 0 {
		return nil
	}
	entries, err := s3tables.ReadManifest(mf, data, false, specs, schema)
	if err != nil {
		return fmt.Errorf("parse manifest %s: %w", mf.FilePath(), err)
	}
	if len(entries) == 0 {
		return fmt.Errorf("manifest %s has no entry, and the manifest list does not say how many files it lists", mf.FilePath())
	}
	return nil
}

// nextSequenceNumber is the sequence number the table's next snapshot takes. A v1
// table has none, and Java clients refuse one whose snapshots carry any.
func nextSequenceNumber(meta table.Metadata) int64 {
	if meta.FormatVersion() < 2 {
		return 0
	}
	return meta.LastSequenceNumber() + 1
}

const skippedMainBehind = "skipped: main is behind the table's last commit"

// mainIsBehind reports that the table's last commit is not on main: it went to a
// branch, is staged, or was rolled back. A rewrite waits for main's next commit
// then, for clients can publish some of those only while main stays where it is.
func mainIsBehind(meta table.Metadata) bool {
	main := meta.CurrentSnapshot()
	return main != nil && meta.FormatVersion() > 1 && main.SequenceNumber < meta.LastSequenceNumber()
}

// commitWithRetry implements optimistic concurrency for metadata updates.
// It reads the current metadata, applies the mutation, writes a new metadata
// file, and updates the table entry. On version conflict, it retries.
func (h *Handler) commitWithRetry(
	ctx context.Context,
	filerClient filer_pb.SeaweedFilerClient,
	bucketName, tablePath, currentMetadataFileName string,
	config Config,
	mutate func(currentMeta table.Metadata, builder *table.MetadataBuilder) error,
) error {
	return h.commitWithOptions(ctx, filerClient, bucketName, tablePath, currentMetadataFileName, config, commitOptions{}, mutate)
}

// commitOptions adjust commitWithRetry for one caller.
type commitOptions struct {
	// save is how the metadata file is written
	save saveOptions
	// beforeUpdate runs once the metadata file is saved, right before the
	// table update; its error stops the commit
	beforeUpdate func() error
	// fence is an attribute of the table entry that refuses the update
	fence string
	// pastClaim is a claim on the table entry that does not refuse the update
	pastClaim string
	// held is the table lock the caller holds for the whole commit
	held s3tables.TableLock
	// catalog changes the catalog entry in the same write as the metadata
	// pointer; its error stops the commit
	catalog func(entry *filer_pb.Entry) error
}

// errTableLockLost is a table update the filer refused because the caller's
// table lock is no longer held; nothing was written.
var errTableLockLost = errors.New("table lock lost")

func (h *Handler) commitWithOptions(
	ctx context.Context,
	filerClient filer_pb.SeaweedFilerClient,
	bucketName, tablePath, currentMetadataFileName string,
	config Config,
	opts commitOptions,
	mutate func(currentMeta table.Metadata, builder *table.MetadataBuilder) error,
) error {
	maxRetries := config.MaxCommitRetries
	if maxRetries <= 0 || maxRetries > 20 {
		maxRetries = defaultMaxCommitRetries
	}

	for attempt := int64(0); attempt < maxRetries; attempt++ {
		if attempt > 0 {
			backoff := time.Duration(50*(1<<(attempt-1))) * time.Millisecond // exponential: 50ms, 100ms, 200ms, ...
			const maxBackoff = 5 * time.Second
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
			jitter := time.Duration(rand.Int64N(int64(backoff) / 5)) // 0–20% of backoff
			timer := time.NewTimer(backoff + jitter)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			}
		}

		// Load current metadata
		state, err := loadCurrentMetadata(ctx, filerClient, bucketName, tablePath)
		if err != nil {
			return fmt.Errorf("load metadata (attempt %d): %w", attempt, err)
		}
		if config.registration != nil {
			if err := config.bindRegistration(state); err != nil {
				return err
			}
		}
		meta, metaFileName, dataPath := state.Metadata, state.MetadataFileName, state.DataPath

		// Build new metadata — pass the current metadata file location so the
		// metadata log correctly records where the previous version lives.
		currentMetaFilePath := absoluteIcebergPath(bucketName, dataPath, "metadata", metaFileName)
		if rel, err := normalizeIcebergPath(state.MetadataLocation, bucketName, dataPath); state.MetadataLocation != "" && err == nil {
			currentMetaFilePath = absoluteIcebergPath(bucketName, rel)
		}
		builder, err := table.MetadataBuilderFromBase(meta, currentMetaFilePath)
		if err != nil {
			return fmt.Errorf("create metadata builder (attempt %d): %w", attempt, err)
		}

		// Apply the mutation
		if err := mutate(meta, builder); err != nil {
			return fmt.Errorf("apply mutation (attempt %d): %w", attempt, err)
		}

		if !builder.HasChanges() {
			return nil // nothing to commit
		}

		// Metadata a client supplied at create can declare another location. The
		// catalog wants it to be the directory of the metadata file.
		if state.MetadataLocation == "" {
			if err := builder.SetLoc(absoluteIcebergPath(bucketName, dataPath)); err != nil {
				return fmt.Errorf("set table location (attempt %d): %w", attempt, err)
			}
		}

		newMeta, err := builder.Build()
		if err != nil {
			return fmt.Errorf("build metadata (attempt %d): %w", attempt, err)
		}

		// Serialize
		metadataBytes, err := json.Marshal(newMeta)
		if err != nil {
			return fmt.Errorf("marshal metadata (attempt %d): %w", attempt, err)
		}

		// Determine new metadata file name. Include a timestamp suffix so
		// concurrent writers stage to distinct files instead of clobbering.
		currentVersion := state.MetadataVersion
		newVersion := currentVersion + 1
		newMetadataFileName := fmt.Sprintf("v%d-%d.metadata.json", newVersion, time.Now().UnixNano())

		// Save new metadata file
		metaDir := path.Join(s3tables.TablesPath, bucketName, dataPath, "metadata")
		if err := saveFilerFileWith(ctx, filerClient, metaDir, newMetadataFileName, metadataBytes, opts.save); err != nil {
			return fmt.Errorf("save metadata file (attempt %d): %w", attempt, err)
		}
		if opts.beforeUpdate != nil {
			if err := opts.beforeUpdate(); err != nil {
				cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
				_ = deleteFilerFile(cleanupCtx, filerClient, metaDir, newMetadataFileName)
				cleanupCancel()
				return fmt.Errorf("before table update (attempt %d): %w", attempt, err)
			}
		}

		// Update the table entry's xattr with new metadata (CAS on version)
		tableDir := path.Join(s3tables.TablesPath, bucketName, tablePath)
		newMetadataLocation := absoluteIcebergPath(bucketName, dataPath, "metadata", newMetadataFileName)
		err = updateTableMetadataXattrWith(ctx, filerClient, tableDir, currentVersion, state.VersionToken, metadataBytes, newMetadataLocation, opts)
		if err != nil {
			// Use a detached context for cleanup so staged files are removed
			// even if the original context was canceled.
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
			if !errors.Is(err, errMetadataVersionConflict) {
				// Non-conflict error (permissions, transport, etc.): fail immediately.
				// An update that may have landed points at the file, so it stays.
				if !errors.Is(err, errCommitOutcomeUnknown) {
					_ = deleteFilerFile(cleanupCtx, filerClient, metaDir, newMetadataFileName)
				}
				cleanupCancel()
				return fmt.Errorf("update table xattr (attempt %d): %w", attempt, err)
			}
			// Version conflict: clean up the new metadata file and retry
			_ = deleteFilerFile(cleanupCtx, filerClient, metaDir, newMetadataFileName)
			cleanupCancel()
			if attempt < maxRetries-1 {
				glog.V(1).Infof("iceberg maintenance: version conflict on %s/%s, retrying (attempt %d)", bucketName, tablePath, attempt)
				continue
			}
			return fmt.Errorf("update table xattr (attempt %d): %w", attempt, err)
		}

		return nil
	}

	return fmt.Errorf("exceeded max commit retries (%d)", maxRetries)
}
