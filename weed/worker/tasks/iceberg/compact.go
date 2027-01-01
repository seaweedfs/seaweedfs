package iceberg

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"os"
	"path"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/parquet-go/parquet-go"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// compactionBin groups small data files from the same partition and spec for merging.
type compactionBin struct {
	PartitionKey string
	Partition    map[int]any
	SpecID       int32
	Entries      []iceberg.ManifestEntry
	TotalSize    int64
	// DropOnly: every row of every file is deleted; the files
	// leave the table without being read and nothing is written for them.
	DropOnly bool
	// Tier: a set of overlapping files of any size (spatial_tiers.go), written as several files of the target size.
	Tier bool
}

// sortOldestFirst puts the bins with the oldest data first: by the data sequence
// number of their oldest file, and in a v1 table, which has none, by the time of
// the snapshot that added it. A snapshot the table no longer lists is older than
// those it does.
func sortOldestFirst(bins []compactionBin, meta table.Metadata) {
	added := make(map[int64]int64)
	for _, snap := range meta.Snapshots() {
		added[snap.SnapshotID] = snap.TimestampMs
	}
	age := func(b compactionBin) [2]int64 {
		oldest := [2]int64{math.MaxInt64, math.MaxInt64}
		for _, entry := range b.Entries {
			if file := [2]int64{entry.DataSequenceNumber(), added[entry.SnapshotID()]}; slices.Compare(file[:], oldest[:]) < 0 {
				oldest = file
			}
		}
		return oldest
	}
	slices.SortStableFunc(bins, func(a, b compactionBin) int {
		x, y := age(a), age(b)
		return slices.Compare(x[:], y[:])
	})
}

// full reports whether a bin is as good as full: one more file like its own would not fit targetSize, and no file of it
// is more than 3/5 of it, so merging it copies no large file for the sake of a few small ones. A full bin is more than
// 2/3 of targetSize: the file it makes, unless much smaller than what it read, is not merged again by this rule.
func (b compactionBin) full(targetSize int64) bool {
	n, largest := int64(len(b.Entries)), int64(0)
	for _, entry := range b.Entries {
		largest = max(largest, entry.DataFile().FileSizeBytes())
	}
	return n >= 2 && b.TotalSize > targetSize-b.TotalSize/n && b.TotalSize/5*3 >= largest
}

// compactDataFiles merges a table's small files and then, in a spatial
// table, one set of the files that overlap in space whatever their size. Each is
// a commit of its own: the second reads and writes much more, and losing it to
// another writer must not lose the first. It waits while the first has bins
// left for the next job: it would take their files, past the job's limit.
func (h *Handler) compactDataFiles(
	ctx context.Context,
	filerClient filer_pb.SeaweedFilerClient,
	bucketName, tablePath string,
	config Config,
	onProgress func(binIdx, totalBins int),
) (string, map[string]int64, error) {
	result, metrics, err := h.compactPass(ctx, filerClient, bucketName, tablePath, config, false, onProgress)
	if err != nil || !config.SpatialClustering || strings.HasSuffix(result, leftForNextRun) {
		return result, metrics, err
	}
	tierResult, tierMetrics, err := h.compactPass(ctx, filerClient, bucketName, tablePath, config, true, onProgress)
	if err != nil {
		if len(metrics) > 0 && errors.Is(err, errStalePlan) {
			// the first pass is committed, and the tiers wait for a later job
			return result + "; spatial tiers: given up, the table changed", metrics, nil
		}
		if len(metrics) > 0 {
			err = fmt.Errorf("%w (after: %s)", err, result)
		}
		return "", metrics, fmt.Errorf("spatial tiers: %w", err)
	}
	if len(tierMetrics) == 0 {
		if strings.HasPrefix(tierResult, noBinsCompacted) || strings.HasPrefix(tierResult, tiersWaiting) {
			result += "; spatial tiers: " + tierResult
		}
		return result, metrics, nil
	}
	if len(metrics) == 0 {
		return "spatial tiers: " + tierResult, tierMetrics, nil
	}
	for name, value := range tierMetrics {
		metrics[name] += value
	}
	return result + "; spatial tiers: " + tierResult, metrics, nil
}

const (
	// noBinsCompacted starts the result of a pass whose merges all failed.
	noBinsCompacted = "no bins successfully compacted"
	// leftForNextRun ends the result of a pass that stopped at CompactMaxInputBytes.
	leftForNextRun = "left for the next run"
	// tiersWaiting starts the result of a tier pass that found nothing to do but has partitions on hold.
	tiersWaiting = "waiting"
)

// compactPass reads manifests to find the data files to merge (small ones by
// partition, or with tier the set of a spatial tier merge), reads and merges
// them using parquet-go, and commits new manifest entries.
func (h *Handler) compactPass(
	ctx context.Context,
	filerClient filer_pb.SeaweedFilerClient,
	bucketName, tablePath string,
	config Config,
	tier bool,
	onProgress func(binIdx, totalBins int),
) (string, map[string]int64, error) {
	start := time.Now()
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

	rewritePlan, err := resolveCompactionRewritePlan(config, meta)
	if err != nil {
		return "", nil, fmt.Errorf("resolve rewrite strategy: %w", err)
	}
	if tier && rewritePlan.tiers() == nil {
		return "no spatial tiers on this table", nil, nil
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

	// Separate data manifests from delete manifests.
	var dataManifests, deleteManifests []iceberg.ManifestFile
	for _, mf := range manifests {
		if mf.ManifestContent() == iceberg.ManifestContentData {
			dataManifests = append(dataManifests, mf)
		} else {
			deleteManifests = append(deleteManifests, mf)
		}
	}

	// If delete manifests exist and apply_deletes is disabled (or not yet
	// implemented for this code path), skip compaction to avoid producing
	// incorrect results by dropping deletes.
	if len(deleteManifests) > 0 && !config.ApplyDeletes {
		return "compaction skipped: delete manifests present and apply_deletes is disabled", nil, nil
	}

	specsByID := specByID(meta)
	schema := meta.CurrentSchema()
	manifestsSchema := manifestSchema(meta)
	if err := checkManifestSpecs(manifests, specsByID, manifestsSchema); err != nil {
		return fmt.Sprintf("compaction skipped: %v", err), nil, nil
	}

	// Collect data file entries from data manifests
	var allEntries []iceberg.ManifestEntry
	for _, mf := range dataManifests {
		manifestData, err := loadFileByIcebergPath(ctx, filerClient, bucketName, dataPath, mf.FilePath())
		if err != nil {
			return "", nil, fmt.Errorf("read manifest %s: %w", mf.FilePath(), err)
		}
		entries, err := reader.ReadManifest(mf, manifestData, true, specsByID, manifestsSchema)
		if err != nil {
			return "", nil, fmt.Errorf("parse manifest %s: %w", mf.FilePath(), err)
		}
		allEntries = append(allEntries, entries...)
	}
	rewritePlan.layGrid(allEntries)

	// Detection does not read the delete manifests, so it learns from the
	// planning index that this snapshot has nothing to compact.
	skipOutsideDeletes := func(cause error) (string, map[string]int64, error) {
		if err := persistPlanningIndex(ctx, filerClient, bucketName, tablePath, state.VersionToken, &planningIndex{
			Version:           planningIndexVersion,
			SnapshotID:        currentSnap.SnapshotID,
			ManifestList:      currentSnap.ManifestList,
			UpdatedAtMs:       time.Now().UnixMilli(),
			DataManifestCount: countDataManifests(writableManifests(manifests, meta)),
			Compaction:        &planningIndexCompaction{ConfigHash: compactionPlanningConfigHash(config)},
		}); err != nil {
			glog.V(2).Infof("iceberg compact: unable to persist planning index for %s/%s: %v", bucketName, tablePath, err)
		}
		return fmt.Sprintf("compaction skipped: %v", cause), nil, nil
	}

	// Collect delete entries if we need to apply deletes
	var positionDeletes map[string][]int64
	var eqDeleteGroups []equalityDeleteGroup
	var allDeleteEntries []iceberg.ManifestEntry
	var dvs *deletionVectorSet
	if config.ApplyDeletes && len(deleteManifests) > 0 {
		for _, mf := range deleteManifests {
			manifestData, err := loadFileByIcebergPath(ctx, filerClient, bucketName, dataPath, mf.FilePath())
			if err != nil {
				return "", nil, fmt.Errorf("read delete manifest %s: %w", mf.FilePath(), err)
			}
			entries, err := reader.ReadManifest(mf, manifestData, true, specsByID, manifestsSchema)
			if err != nil {
				return "", nil, fmt.Errorf("parse delete manifest %s: %w", mf.FilePath(), err)
			}
			allDeleteEntries = append(allDeleteEntries, entries...)
		}

		var err error
		dvs, err = indexDeletionVectors(allDeleteEntries, bucketName, dataPath)
		if err != nil {
			return "", nil, err
		}

		// Separate position and equality deletes, filtering by partition
		// predicate so out-of-scope deletes don't affect the merge.
		var posDeleteEntries, eqDeleteEntries []iceberg.ManifestEntry
		for _, entry := range allDeleteEntries {
			if isPuffin(entry.DataFile()) {
				continue
			}
			inScope, err := deleteInPredicateScope(entry, predicate, specsByID, schema, manifestsSchema)
			if err != nil {
				return "", nil, err
			}
			if !inScope {
				continue
			}
			switch entry.DataFile().ContentType() {
			case iceberg.EntryContentPosDeletes:
				posDeleteEntries = append(posDeleteEntries, entry)
			case iceberg.EntryContentEqDeletes:
				eqDeleteEntries = append(eqDeleteEntries, entry)
			}
		}

		if len(posDeleteEntries) > 0 {
			positionDeletes, err = collectPositionDeletes(ctx, filerClient, bucketName, dataPath, posDeleteEntries)
			if errors.Is(err, errOutsideTable) {
				return skipOutsideDeletes(err)
			}
			if err != nil {
				return "", nil, fmt.Errorf("collect position deletes: %w", err)
			}
		}

		if len(eqDeleteEntries) > 0 {
			eqDeleteGroups, err = collectEqualityDeletes(ctx, filerClient, bucketName, dataPath, eqDeleteEntries, manifestsSchema, specsByID)
			if errors.Is(err, errOutsideTable) {
				return skipOutsideDeletes(err)
			}
			if err != nil {
				return "", nil, fmt.Errorf("collect equality deletes: %w", err)
			}
		}
	}

	candidateEntries := allEntries
	if predicate != nil {
		filtered := make([]iceberg.ManifestEntry, 0, len(candidateEntries))
		for _, entry := range candidateEntries {
			spec, ok := specsByID[int(entry.DataFile().SpecID())]
			if !ok {
				continue
			}
			match, err := predicate.Matches(spec, entry.DataFile().Partition())
			if err != nil {
				return "", nil, err
			}
			if match {
				filtered = append(filtered, entry)
			}
		}
		candidateEntries = filtered
	}

	// Read the deletion vectors of the candidates; a file whose
	// vector cannot be read stays out of every bin. The merge skips the rows
	// a vector names, besides the Parquet position deletes.
	targetSize := compactionTargetSizeForPlan(config, rewritePlan)
	if !tier && dvs != nil && len(dvs.entries) > 0 {
		covered := map[string]int64{}
		for _, entry := range candidateEntries {
			df := entry.DataFile()
			key, err := normalizeIcebergPath(df.FilePath(), bucketName, dataPath)
			if err != nil {
				return "", nil, fmt.Errorf("resolve data file %s: %w", df.FilePath(), err)
			}
			// a file at the target size enters no bin unless it may be dropped whole
			if df.FileSizeBytes() >= targetSize && (config.DeleteRatioThresholdPercent <= 0 || dvs.deletedShare(key, df.Count()) < 1) {
				continue
			}
			if dvs.covers(key) {
				covered[key] = df.Count()
			}
		}
		dvs.read(ctx, filerClient, bucketName, dataPath, covered)
	}
	heavyEntries, candidateEntries, err := splitDeleteHeavy(candidateEntries, dvs, config.DeleteRatioThresholdPercent, targetSize, bucketName, dataPath)
	if err != nil {
		return "", nil, err
	}

	minInputFiles, err := compactionMinInputFiles(config.MinInputFiles)
	if err != nil {
		return "", nil, err
	}

	// Build compaction bins: group small data files by partition, each bin's
	// files in the order of their bounds so the merged file keeps the
	// ordering its inputs had. Files with many deleted rows get bins of
	// their own, whatever min_input_files says.
	var bins []compactionBin
	ranges := newKeyRangeSource(filerClient, bucketName, tablePath, dataPath, allEntries, config.registration)
	ranges.refused = func(bin compactionBin) error {
		return checkNullPartitions(eqDeleteGroups, bin, specsByID, schema, manifestsSchema)
	}
	reached := 0     // the bin the run is at: those after it have not been tried
	settled := false // the pass came to an end of its own: a commit, or nothing to commit
	stopping := func() bool { return errors.Is(ctx.Err(), context.Canceled) && time.Since(start) < tierSlowMerge }
	if tier {
		defer func() {
			// a run that ended in an error would be planned again as it was at the next detection
			for i, bin := range bins {
				if settled || i > reached {
					break
				}
				if ctx.Err() != nil && i < reached {
					continue // merged: it is the next one that took too long, and without it this one is committed
				}
				if stopping() {
					ranges.stopped(bin)
				} else {
					ranges.hold(bin, tierHoldAfterConflict)
				}
			}
			ranges.save(ctx)
		}()
		if bins, err = planTierBinsWithDeletes(ctx, candidateEntries, rewritePlan, specsByID, config, dvs, ranges); err != nil {
			return "", nil, err
		}
	} else {
		bins = buildPlannedCompactionBins(candidateEntries, targetSize, minInputFiles, meta, rewritePlan)
		heavyBins, err := buildDeleteHeavyBins(heavyEntries, dvs, targetSize, deleteHeavyInputCapForPlan(config, rewritePlan), meta, rewritePlan, bucketName, dataPath)
		if err != nil {
			return "", nil, err
		}
		bins = append(bins, heavyBins...)
	}
	initialBinCount := len(bins)
	bins = filterCompactionBinsByPlan(bins, config, rewritePlan)
	beforeHold := len(bins)
	bins, _ = holdOpenTimePartitions(bins, specsByID, rewritePlan, config, time.Now())
	if len(bins) == 0 {
		settled = true
		if beforeHold > 0 {
			return fmt.Sprintf("no files eligible for compaction: %d bin(s) in open time partitions, left in write order until they close", beforeHold), nil, nil
		}
		if held := len(ranges.remembered.Held); held > 0 {
			// a detection that ran beside the merge that failed may have cached "eligible" after it
			ranges.replan = true
			return fmt.Sprintf("%s: %d partition(s), after a merge that failed", tiersWaiting, held), nil, nil
		}
		return compactionNoEligibleMessage(config, rewritePlan, initialBinCount), nil, nil
	}

	if !tier && config.CompactMaxInputBytes > 0 {
		// Oldest data first: in any fixed order, a bin behind one that new files
		// keep filling would wait for ever.
		sortOldestFirst(bins, meta)
	}

	// Build a lookup from spec ID to PartitionSpec for per-bin manifest writing.
	specLookup := specsByID

	version := meta.FormatVersion()
	snapshotID := currentSnap.SnapshotID
	// v3 row lineage: the merged files carry every row's _row_id and
	// _last_updated_sequence_number (row_lineage.go).
	lineage := hasRowLineage(version)

	// Compute the snapshot ID for the commit up front so all manifest entries
	// reference the same snapshot that will actually be committed.
	newSnapID := time.Now().UnixMilli()
	// Random suffix for artifact filenames to avoid collisions between
	// concurrent compaction runs on different tables sharing a timestamp.
	artifactSuffix := compactRandomSuffix()

	// Process each bin: read source Parquet files, merge, write output
	var newManifestEntries []iceberg.ManifestEntry
	var deletedManifestEntries []iceberg.ManifestEntry
	var summary snapshotSummary
	totalMerged := 0
	var mergedBytes int64 // read by the bins that were merged; one that fails does not use up the job
	binsLeft := 0         // for the next job: this one has merged CompactMaxInputBytes
	var binFailure error  // the last bin that could not be merged
	// written bins of a spatial plan: in spatial order, and bin-packed because the order could not be laid over them
	spatialBins, spatialFallbackBins := 0, 0

	entrySeqNum := func(entry iceberg.ManifestEntry) *int64 {
		seqNum := entry.DataSequenceNumber()
		if seqNum < 0 {
			return nil
		}
		return &seqNum
	}

	entryFileSeqNum := func(entry iceberg.ManifestEntry) *int64 {
		if fileSeqNum := entry.FileSequenceNumber(); fileSeqNum != nil {
			value := *fileSeqNum
			return &value
		}
		return entrySeqNum(entry)
	}

	// removeBinEntries marks a bin's files removed by this snapshot.
	removeBinEntries := func(bin compactionBin) {
		for _, entry := range bin.Entries {
			summary.removeFile(entry.DataFile())
			deletedManifestEntries = append(deletedManifestEntries, iceberg.NewManifestEntry(
				iceberg.EntryStatusDELETED,
				&newSnapID,
				entrySeqNum(entry), entryFileSeqNum(entry),
				entry.DataFile(),
			))
		}
		totalMerged += len(bin.Entries)
	}

	metaDir := path.Join(s3tables.TablesPath, bucketName, dataPath, "metadata")
	dataDir := path.Join(s3tables.TablesPath, bucketName, dataPath, "data")

	// Track written artifacts so we can clean them up if the commit fails.
	type artifact struct {
		dir, fileName string
	}
	var writtenArtifacts []artifact
	keepArtifacts := false

	// dropArtifacts deletes the artifacts written after the first keep.
	dropArtifacts := func(keep int) {
		if len(writtenArtifacts) <= keep {
			return
		}
		// Use a detached context so cleanup completes even if ctx was canceled.
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		for _, a := range writtenArtifacts[keep:] {
			if err := deleteFilerFile(cleanupCtx, filerClient, a.dir, a.fileName); err != nil {
				glog.Warningf("iceberg compact: failed to clean up artifact %s/%s: %v", a.dir, a.fileName, err)
			}
		}
		writtenArtifacts = writtenArtifacts[:keep]
	}
	defer func() {
		if !keepArtifacts {
			dropArtifacts(0)
		}
	}()

	cutShort := false // the last merge failed in a run that was over
	for binIdx, bin := range bins {
		if !cutShort {
			reached = binIdx
		}
		select {
		case <-ctx.Done():
			return "", nil, ctx.Err()
		default:
		}

		if bin.DropOnly {
			// every row is deleted: the files go, nothing is read or written
			removeBinEntries(bin)
			if onProgress != nil {
				onProgress(binIdx, len(bins))
			}
			continue
		}

		if !tier && config.CompactMaxInputBytes > 0 && mergedBytes > 0 && mergedBytes+bin.TotalSize > config.CompactMaxInputBytes {
			binsLeft++
			if onProgress != nil {
				onProgress(binIdx, len(bins))
			}
			continue
		}

		var recordCount int64
		fellBack := false
		// the files this bin wrote; a bin that fails part way takes them back
		var binEntries []iceberg.ManifestEntry
		binArtifacts := len(writtenArtifacts)
		var fatal error // of the store, not of this bin: ends the run
		// writePiece saves one file the merge produced and makes its manifest entry.
		writePiece := func(piece mergedPiece) error {
			mergedFileName := fmt.Sprintf("compact-%d-%d-%s-%d.parquet", snapshotID, newSnapID, artifactSuffix, binIdx)
			if n := len(binEntries); n > 0 {
				mergedFileName = fmt.Sprintf("compact-%d-%d-%s-%d-%d.parquet", snapshotID, newSnapID, artifactSuffix, binIdx, n)
			}
			if rewritePlan.tiers() != nil && rewritePlan.spatial.grid != nil && !fellBack {
				merged, err := parquet.OpenFile(bytes.NewReader(piece.data), int64(len(piece.data)))
				if err != nil {
					return fmt.Errorf("open merged file: %w", err)
				}
				mergedFileName = formatSpatialFileName(rewritePlan.spatial.grid, keyRange{lo: piece.lo, hi: piece.hi, schema: schemaFingerprint(merged.Schema()),
					merge: fmt.Sprintf("%d-%s-%d", newSnapID, artifactSuffix, binIdx)}, len(binEntries))
			}
			mergedData := piece.data
			// A default-CRS geometry column declares no CRS (geometry_crs.go). A
			// footer that cannot be rewritten leaves the file as written: valid,
			// only labelled differently.
			if fixed, _, crsErr := withDefaultGeometryCRSUnset(mergedData, schema); crsErr != nil {
				glog.Warningf("iceberg compact: geometry CRS left as written in bin %d: %v", binIdx, crsErr)
			} else {
				mergedData = fixed
			}

			// Use the partition spec matching this bin's spec ID
			binSpec, ok := specLookup[int(bin.SpecID)]
			if !ok {
				return fmt.Errorf("partition spec %d not found", bin.SpecID)
			}

			// Create new DataFile entry for the merged file
			dfBuilder, err := iceberg.NewDataFileBuilder(
				binSpec,
				iceberg.EntryContentData,
				absoluteIcebergPath(bucketName, dataPath, "data", mergedFileName),
				iceberg.ParquetFile,
				bin.Partition,
				nil, nil,
				piece.rows,
				int64(len(mergedData)),
			)
			if err != nil {
				return fmt.Errorf("build data file entry: %w", err)
			}

			// Record the column statistics readers prune files by; without
			// them every scan has to read every compacted file.
			if stats, statsErr := collectColumnStats(mergedData, schema); statsErr != nil {
				glog.Warningf("iceberg compact: no column statistics for %s: %v", mergedFileName, statsErr)
			} else {
				stats.applyTo(dfBuilder)
			}

			// A merged file keeps its rows' row IDs, so its entry names the first
			// materialized one instead of inheriting a fresh range at commit.
			if lineage {
				firstID, err := mergedFileFirstRowID(mergedData)
				if err != nil {
					return fmt.Errorf("read merged file lineage: %w", err)
				}
				if firstID != nil {
					dfBuilder.FirstRowID(*firstID)
				}
			}

			// Write merged file to filer
			if err := ensureFilerDir(ctx, filerClient, dataDir); err != nil {
				fatal = fmt.Errorf("ensure data dir: %w", err)
				return fatal
			}
			if err := saveFilerFile(ctx, filerClient, dataDir, mergedFileName, mergedData); err != nil {
				fatal = fmt.Errorf("save merged file: %w", err)
				return fatal
			}
			writtenArtifacts = append(writtenArtifacts, artifact{dir: dataDir, fileName: mergedFileName})
			binEntries = append(binEntries, iceberg.NewManifestEntry(
				iceberg.EntryStatusADDED,
				&newSnapID,
				nil, nil,
				dfBuilder.Build(),
			))
			return nil
		}
		// failBin leaves the bin's files as they are. The next detection would find the same tier merge again: its partition
		// waits, unless this worker is only being stopped (keyRangeSource.stopped).
		failBin := func(err error, wait time.Duration) {
			glog.Warningf("iceberg compact: %s/%s bin %d (%d files) not compacted: %v", bucketName, tablePath, binIdx, len(bin.Entries), err)
			binFailure = err
			cutShort = ctx.Err() != nil
			if bin.Tier && stopping() {
				ranges.stopped(bin)
			} else if bin.Tier {
				ranges.hold(bin, wait)
			}
		}
		pieceSize := int64(0)
		if bin.Tier {
			pieceSize = targetSize
		}
		rowGroupRows := rowsPerRowGroupFor(bin, config, rewritePlan)
		identity := identitySources(specsByID[int(bin.SpecID)])
		var mergeUnsorted func(rowGroupRows int64) (int64, error)
		// Only the equality deletes of the bin's partition (or unpartitioned
		// ones) apply to it. When that cannot be told, the bin is left as it
		// is rather than merged without deletes that may apply.
		binEqDeleteGroups, scopeErr := eqDeleteGroupsForBin(eqDeleteGroups, bin, specsByID, manifestsSchema)
		if scopeErr == nil {
			scopeErr = checkNullPartitions(eqDeleteGroups, bin, specsByID, schema, manifestsSchema)
		}
		if scopeErr != nil {
			failBin(scopeErr, tierHoldAfterFailure)
			goto binDone
		}
		if bin.Tier {
			if short := tierSpaceShort(rewritePlan, bin); short != "" {
				failBin(errors.New(short), tierHoldAfterConflict)
				goto binDone
			}
		}
		mergeUnsorted = func(rowGroupRows int64) (int64, error) {
			data, rows, err := mergeParquetFiles(ctx, filerClient, bucketName, dataPath, bin.Entries, positionDeletes, dvs, binEqDeleteGroups, schema, rowGroupRows, lineage, identity...)
			if err != nil || rows == 0 {
				return 0, err
			}
			return rows, writePiece(mergedPiece{data: data, rows: rows})
		}
		if rewritePlan.sorts() {
			recordCount, err = mergeParquetFilesSorted(ctx, filerClient, bucketName, dataPath, bin, positionDeletes, dvs, binEqDeleteGroups, schema, rewritePlan, rowGroupRows, lineage, pieceSize, writePiece, identity...)
			// a bin the spatial order cannot be laid over (a projected column
			// whose files carry no bounds, a geometry column the merge cannot
			// find) is bin-packed, in bin-pack row groups; a tier merge has
			// nothing to give without the order
			if errors.Is(err, errSpatialOrderUnavailable) && !bin.Tier {
				glog.V(1).Infof("iceberg compact: bin %d bin-packed: %v", binIdx, err)
				fellBack = true
				recordCount, err = mergeUnsorted(rowsPerRowGroup(bin, config))
			}
		} else {
			recordCount, err = mergeUnsorted(rowGroupRows)
		}
		if err != nil {
			dropArtifacts(binArtifacts)
			if fatal != nil {
				return "", nil, fatal
			}
			failBin(err, tierHoldAfterFailure)
			goto binDone
		}
		// when the deletes left no row, no file was written
		for _, entry := range binEntries {
			summary.addFile(entry.DataFile())
		}
		newManifestEntries = append(newManifestEntries, binEntries...)
		// Mark original entries as deleted
		removeBinEntries(bin)
		mergedBytes += bin.TotalSize
		if recordCount > 0 {
			if fellBack {
				spatialFallbackBins++
			} else {
				spatialBins++
			}
		}

	binDone:
		if onProgress != nil {
			onProgress(binIdx, len(bins))
		}
	}

	if totalMerged == 0 {
		settled = true
		if binFailure != nil {
			return fmt.Sprintf("%s: %v", noBinsCompacted, binFailure), nil, nil
		}
		return noBinsCompacted, nil, nil
	}

	// Build entries for the new manifests:
	// - ADDED entries for merged files
	// - DELETED entries for original files
	// - EXISTING entries for files that weren't compacted
	compactedPaths := make(map[string]struct{})
	for _, entry := range deletedManifestEntries {
		compactedPaths[entry.DataFile().FilePath()] = struct{}{}
	}

	// Group all manifest entries by spec ID for per-spec manifest writing.
	type specEntries struct {
		specID  int32
		entries []iceberg.ManifestEntry
	}
	// commitOnto writes the manifests and the snapshot of this compaction on top
	// of base, and commits them if base is still the head.
	commitOnto := func(base *compactionBase, attempt int64) error {
		snapshotID, firstRowID := base.snapshot.SnapshotID, rowLineageFirstRowID(base.meta)
		summary, artifactSuffix := summary, artifactSuffix // this attempt's own
		if attempt > 0 {
			artifactSuffix = fmt.Sprintf("%s-r%d", artifactSuffix, attempt)
		}
		specEntriesMap := make(map[int32]*specEntries)

		addToSpec := func(specID int32, entry iceberg.ManifestEntry) {
			se, ok := specEntriesMap[specID]
			if !ok {
				se = &specEntries{specID: specID}
				specEntriesMap[specID] = se
			}
			se.entries = append(se.entries, entry)
		}

		// New and deleted entries carry the spec ID from their bin
		for _, entry := range newManifestEntries {
			addToSpec(entry.DataFile().SpecID(), entry)
		}
		for _, entry := range deletedManifestEntries {
			addToSpec(entry.DataFile().SpecID(), entry)
		}

		// Existing entries that weren't compacted
		for _, entry := range base.entries {
			if _, compacted := compactedPaths[entry.DataFile().FilePath()]; !compacted {
				existingEntry := iceberg.NewManifestEntry(
					iceberg.EntryStatusEXISTING,
					func() *int64 { id := entry.SnapshotID(); return &id }(),
					entrySeqNum(entry), entryFileSeqNum(entry),
					entry.DataFile(),
				)
				addToSpec(entry.DataFile().SpecID(), existingEntry)
			}
		}

		// Write one manifest per spec ID, iterating in sorted order for
		// deterministic manifest list construction.
		sortedSpecIDs := make([]int32, 0, len(specEntriesMap))
		for sid := range specEntriesMap {
			sortedSpecIDs = append(sortedSpecIDs, sid)
		}
		sort.Slice(sortedSpecIDs, func(i, j int) bool { return sortedSpecIDs[i] < sortedSpecIDs[j] })

		var allManifests []iceberg.ManifestFile
		for _, sid := range sortedSpecIDs {
			se := specEntriesMap[sid]
			ps, ok := base.specs[int(se.specID)]
			if !ok {
				return fmt.Errorf("partition spec %d not found in table metadata", se.specID)
			}

			var manifestBuf bytes.Buffer
			manifestFileName := fmt.Sprintf("compact-%d-%s-spec%d.avro", newSnapID, artifactSuffix, se.specID)
			newManifest, err := iceberg.WriteManifest(
				absoluteIcebergPath(bucketName, dataPath, "metadata", manifestFileName),
				&manifestBuf,
				version,
				ps,
				base.manifestsSchema,
				newSnapID,
				se.entries,
			)
			if err != nil {
				return fmt.Errorf("write compact manifest for spec %d: %w", se.specID, err)
			}

			if err := saveFilerFile(ctx, filerClient, metaDir, manifestFileName, manifestBuf.Bytes()); err != nil {
				return fmt.Errorf("save compact manifest for spec %d: %w", se.specID, err)
			}
			writtenArtifacts = append(writtenArtifacts, artifact{dir: metaDir, fileName: manifestFileName})
			allManifests = append(allManifests, newManifest)
		}

		// Carry forward delete manifests only if deletes were NOT applied.
		// When deletes were applied, they've been consumed during the merge.
		// Position deletes reference specific data files — if all those files
		// were compacted, the deletes are fully consumed. Equality deletes
		// apply broadly, so they're only consumed if all data files were compacted.
		carryDeletes := !config.ApplyDeletes || (len(positionDeletes) == 0 && (dvs == nil || len(dvs.positions) == 0) && len(eqDeleteGroups) == 0)
		if !carryDeletes {
			// Deletes still apply to any file that wasn't compacted.
			for _, entry := range base.entries {
				if _, compacted := compactedPaths[entry.DataFile().FilePath()]; !compacted {
					carryDeletes = true
					break
				}
			}
		}
		if carryDeletes {
			// A deletion vector whose data file this compaction removed leaves
			// with it; the rest of the delete files carry on.
			consumed, err := consumedDeletionVectors(dvs, deletedManifestEntries, bucketName, dataPath)
			if err != nil {
				return err
			}
			if len(consumed) == 0 {
				allManifests = append(allManifests, base.deleteManifests...)
			} else {
				rewritten, names, err := rewriteDeleteManifestsWithout(ctx, filerClient, bucketName, dataPath, metaDir,
					base.deleteManifests, consumed, version, base.specs, base.manifestsSchema, newSnapID, artifactSuffix, &summary)
				for _, name := range names {
					writtenArtifacts = append(writtenArtifacts, artifact{dir: metaDir, fileName: name})
				}
				if err != nil {
					return err
				}
				allManifests = append(allManifests, rewritten...)
			}
		} else {
			// All files were compacted, so the deletes leave the table with them.
			for _, entry := range allDeleteEntries {
				summary.removeFile(entry.DataFile())
			}
		}

		// Write new manifest list
		var manifestListBuf bytes.Buffer
		seqNum := nextSequenceNumber(base.meta)
		addedRows, err := writeManifestList(version, &manifestListBuf, newSnapID, &snapshotID, &seqNum, firstRowID, allManifests)
		if err != nil {
			return fmt.Errorf("write compact manifest list: %w", err)
		}

		manifestListFileName := fmt.Sprintf("snap-%d-%s.avro", newSnapID, artifactSuffix)
		if err := saveFilerFile(ctx, filerClient, metaDir, manifestListFileName, manifestListBuf.Bytes()); err != nil {
			return fmt.Errorf("save compact manifest list: %w", err)
		}
		writtenArtifacts = append(writtenArtifacts, artifact{dir: metaDir, fileName: manifestListFileName})

		// Commit: add new snapshot and update main branch ref
		manifestListLocation := absoluteIcebergPath(bucketName, dataPath, "metadata", manifestListFileName)
		err = h.commitWithRetry(ctx, filerClient, bucketName, tablePath, base.metadataFileName, config, func(currentMeta table.Metadata, builder *table.MetadataBuilder) error {
			// Guard: verify table head hasn't advanced since we planned.
			cs, err := checkCommitPlan(currentMeta, snapshotID, version, firstRowID)
			if err != nil {
				return err
			}

			newSnapshot := &table.Snapshot{
				SnapshotID:       newSnapID,
				ParentSnapshotID: &snapshotID,
				SequenceNumber:   seqNum,
				TimestampMs:      commitTimestamp(currentMeta),
				ManifestList:     manifestListLocation,
				Summary: summary.build(table.OpReplace, cs, map[string]string{
					"maintenance":      "compact_data_files",
					"merged-files":     fmt.Sprintf("%d", totalMerged),
					"new-files":        fmt.Sprintf("%d", len(newManifestEntries)),
					"compaction-bins":  fmt.Sprintf("%d", len(bins)-binsLeft),
					"rewrite-strategy": rewritePlan.strategy,
				}),
				SchemaID: func() *int {
					id := schema.ID
					return &id
				}(),
			}
			if rewritePlan != nil && rewritePlan.strategy == "sort" {
				newSnapshot.Summary.Properties["sort-fields"] = rewritePlan.summaryLabel()
			}
			if rewritePlan != nil && rewritePlan.spatial != nil {
				// the summary says what was written: a run whose every bin fell back is a bin-pack
				if spatialBins > 0 {
					newSnapshot.Summary.Properties["spatial-column"] = rewritePlan.spatial.column
				} else {
					newSnapshot.Summary.Properties["rewrite-strategy"] = "binpack"
				}
				if spatialFallbackBins > 0 {
					newSnapshot.Summary.Properties["spatial-fallback-bins"] = fmt.Sprintf("%d", spatialFallbackBins)
				}
			}
			setRowLineage(newSnapshot, version, firstRowID, addedRows)
			if err := builder.AddSnapshot(newSnapshot); err != nil {
				return err
			}
			return builder.SetSnapshotRef(table.MainBranch, newSnapID, table.BranchRef)
		})
		if err != nil {
			return fmt.Errorf("commit compaction: %w", err)
		}
		return nil
	}

	base := &compactionBase{
		meta: meta, metadataFileName: state.MetadataFileName, snapshot: currentSnap,
		specs: specsByID, manifestsSchema: manifestsSchema, entries: allEntries, deleteManifests: deleteManifests,
	}
	mergedArtifacts := len(writtenArtifacts)
	for attempt := int64(0); ; attempt++ {
		err := commitOnto(base, attempt)
		if err == nil {
			break
		}
		// Appends that landed while the files were merged do not invalidate the
		// merge: commit it on top of them (rebaseCompaction says when).
		if errors.Is(err, errStalePlan) && attempt < config.MaxCommitRetries {
			rebased, rebaseErr := rebaseCompaction(ctx, filerClient, bucketName, tablePath, dataPath, config, base, compactedPaths)
			if rebaseErr == nil {
				dropArtifacts(mergedArtifacts)
				base = rebased
				continue
			}
			err = fmt.Errorf("rebase compaction: %w", rebaseErr)
		}
		// a commit that may have landed references what was written, so orphan removal decides
		keepArtifacts = errors.Is(err, errCommitOutcomeUnknown)
		return "", nil, err
	}

	keepArtifacts, settled = true, true
	if tier {
		for _, bin := range bins {
			ranges.finished(bin)
		}
	}
	metrics := map[string]int64{
		MetricFilesMerged:  int64(totalMerged),
		MetricFilesWritten: int64(len(newManifestEntries)),
		MetricBins:         int64(len(bins) - binsLeft),
		MetricDurationMs:   time.Since(start).Milliseconds(),
	}
	result := fmt.Sprintf("compacted %d files into %d (across %d bins)", totalMerged, len(newManifestEntries), len(bins)-binsLeft)
	if rewritePlan.sorts() && (rewritePlan.spatial == nil || spatialBins > 0) {
		result = fmt.Sprintf("%s using %s", result, rewritePlan.summaryLabel())
	}
	if binsLeft > 0 {
		result = fmt.Sprintf("%s, %d bin(s) %s", result, binsLeft, leftForNextRun)
	}
	return result, metrics, nil
}

// buildCompactionBins groups small data files by partition for bin-packing.
// A file is "small" if it's below targetSize. A bin must have at least
// minFiles entries to be worth compacting.
//
// With an order, every bin lists its files by their bounds on the ordering
// column and an oversized partition is split into runs of consecutive files,
// so each merged file covers one contiguous range of that column. Without one
// the files keep manifest order and an oversized partition is packed
// largest-first.
func buildCompactionBins(entries []iceberg.ManifestEntry, targetSize int64, minFiles int, meta table.Metadata) []compactionBin {
	return buildPlannedCompactionBins(entries, targetSize, minFiles, meta, nil)
}

// buildPlannedCompactionBins is buildCompactionBins for a rewrite plan: a
// spatial plan lists each group's files by the Hilbert key of their geometry
// bound (spatial_order.go) instead of the table's order.
func buildPlannedCompactionBins(entries []iceberg.ManifestEntry, targetSize int64, minFiles int, meta table.Metadata, plan *compactionRewritePlan) []compactionBin {
	if minFiles < 2 {
		minFiles = 2
	}

	fullBins := plan != nil && plan.fullBins
	worth := func(bin compactionBin) bool {
		return len(bin.Entries) >= minFiles || fullBins && bin.full(targetSize)
	}
	smallSize := smallFileLimit(targetSize, plan)

	// Group entries by spec ID + partition key so that files from different
	// partition specs are never mixed in the same compaction bin.
	groups := make(map[string]*compactionBin)
	// the files of each group no merge takes, which no merged file may span
	outside := make(map[string][]iceberg.ManifestEntry)
	for _, entry := range entries {
		df := entry.DataFile()
		partKey := partitionKey(df.Partition())
		groupKey := fmt.Sprintf("spec%d\x00%s", df.SpecID(), partKey)
		// DuckDB writes "parquet" lowercase.
		if !strings.EqualFold(string(df.FileFormat()), string(iceberg.ParquetFile)) || df.FileSizeBytes() >= smallSize {
			outside[groupKey] = append(outside[groupKey], entry)
			continue
		}

		bin, ok := groups[groupKey]
		if !ok {
			bin = &compactionBin{
				PartitionKey: partKey,
				Partition:    df.Partition(),
				SpecID:       df.SpecID(),
			}
			groups[groupKey] = bin
		}
		bin.Entries = append(bin.Entries, entry)
		bin.TotalSize += df.FileSizeBytes()
	}

	// Filter to bins with enough files, splitting oversized bins. The merge
	// order resolves per group over the files that survived the eligibility
	// filter, so a file that can never participate (oversized, another
	// format) cannot veto ordering for the ones that can.
	var result []compactionBin
	for groupKey, bin := range groups {
		if len(bin.Entries) < minFiles && !fullBins {
			continue
		}
		order := compactionOrderFor(meta, bin.Entries, plan)
		order.sortEntries(bin.Entries)
		// In a spatial plan a merged file may span a larger one: the tier merges take them apart.
		var cuts map[int]bool
		if plan.tiers() == nil {
			cuts = order.cutsAround(bin.Entries, outside[groupKey])
		}
		if bin.TotalSize <= targetSize && len(cuts) == 0 {
			if worth(*bin) {
				result = append(result, *bin)
			}
		} else if order != nil {
			runs, leftover := splitOrderedBin(*bin, targetSize, worth, cuts)
			result = append(result, runs...)
			if order.bestEffort && len(leftover) > 0 {
				runtBin := compactionBin{PartitionKey: bin.PartitionKey, Partition: bin.Partition, SpecID: bin.SpecID, Entries: leftover}
				packed := packOversizedBin(runtBin, targetSize, worth)
				// With full bins on, the stragglers merge once they fill a bin of their own.
				if len(packed) == 0 && !fullBins {
					// Stragglers cannot merge even with each other; repacking
					// the whole bin lets them pair across the ordered runs.
					// Only replace the runs when the repack yields bins —
					// otherwise the runs stay valid compaction work.
					if full := packOversizedBin(*bin, targetSize, worth); len(full) > 0 {
						result = result[:len(result)-len(runs)]
						packed = full
					}
				}
				result = append(result, packed...)
			}
		} else {
			result = append(result, packOversizedBin(*bin, targetSize, worth)...)
		}
	}

	// Sort by spec ID then partition key for deterministic order
	sort.Slice(result, func(i, j int) bool {
		if result[i].SpecID != result[j].SpecID {
			return result[i].SpecID < result[j].SpecID
		}
		return result[i].PartitionKey < result[j].PartitionKey
	})

	return result
}

// splitOversizedBin splits a bin whose total size exceeds targetSize into
// sub-bins that stay under targetSize. Bins that cannot reach minFiles
// without violating targetSize are left uncompacted rather than merged into
// oversized bins.
func splitOversizedBin(bin compactionBin, targetSize int64, minFiles int) []compactionBin {
	return packOversizedBin(bin, targetSize, func(b compactionBin) bool { return len(b.Entries) >= minFiles })
}

// packOversizedBin is splitOversizedBin with the caller's word on which bins
// are worth a merge.
func packOversizedBin(bin compactionBin, targetSize int64, worth func(compactionBin) bool) []compactionBin {
	// Sort largest-first for better packing.
	sorted := make([]iceberg.ManifestEntry, len(bin.Entries))
	copy(sorted, bin.Entries)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].DataFile().FileSizeBytes() > sorted[j].DataFile().FileSizeBytes()
	})

	var bins []compactionBin
	current := compactionBin{
		PartitionKey: bin.PartitionKey,
		Partition:    bin.Partition,
		SpecID:       bin.SpecID,
	}
	for _, entry := range sorted {
		if current.TotalSize > 0 && current.TotalSize+entry.DataFile().FileSizeBytes() > targetSize {
			bins = append(bins, current)
			current = compactionBin{
				PartitionKey: bin.PartitionKey,
				Partition:    bin.Partition,
				SpecID:       bin.SpecID,
			}
		}
		current.Entries = append(current.Entries, entry)
		current.TotalSize += entry.DataFile().FileSizeBytes()
	}
	if len(current.Entries) > 0 {
		bins = append(bins, current)
	}

	var valid []compactionBin
	var pending []compactionBin
	for _, candidate := range bins {
		if worth(candidate) {
			valid = append(valid, candidate)
			continue
		}
		pending = append(pending, candidate)
	}

	// Try to fold entries from underfilled bins into valid bins when they fit.
	for _, runt := range pending {
		for _, entry := range runt.Entries {
			bestIdx := -1
			bestRemaining := int64(-1)
			entrySize := entry.DataFile().FileSizeBytes()
			for i := range valid {
				remaining := targetSize - valid[i].TotalSize - entrySize
				if remaining < 0 {
					continue
				}
				if bestIdx == -1 || remaining < bestRemaining {
					bestIdx = i
					bestRemaining = remaining
				}
			}
			if bestIdx >= 0 {
				valid[bestIdx].Entries = append(valid[bestIdx].Entries, entry)
				valid[bestIdx].TotalSize += entrySize
			}
		}
	}

	if len(valid) == 0 {
		return nil
	}
	return valid
}

// partitionKey creates a string key from a partition map for grouping.
// Values are JSON-encoded to avoid ambiguity when values contain commas or '='.
func partitionKey(partition map[int]any) string {
	if len(partition) == 0 {
		return "__unpartitioned__"
	}

	// Sort field IDs for deterministic key
	ids := make([]int, 0, len(partition))
	for id := range partition {
		ids = append(ids, id)
	}
	sort.Ints(ids)

	var parts []string
	for _, id := range ids {
		value := partition[id]
		if d, ok := value.(iceberg.Decimal); ok {
			// its unscaled value has no exported fields, so every decimal encodes alike
			value = d.String()
		}
		v, err := json.Marshal(value)
		if err != nil {
			v = []byte(fmt.Sprintf("%x", fmt.Sprintf("%v", partition[id])))
		}
		parts = append(parts, fmt.Sprintf("%d=%s", id, v))
	}
	return strings.Join(parts, "\x00")
}

// isPuffin reports whether a delete file is a Puffin deletion vector. The
// format is compared without case: some writers (DuckDB among them) record
// it as "puffin", as they record "parquet", while iceberg-go's constant is
// "PUFFIN".
func isPuffin(df iceberg.DataFile) bool {
	return strings.EqualFold(string(df.FileFormat()), string(iceberg.PuffinFile))
}

// collectPositionDeletes reads position delete Parquet files and returns a map
// from normalized data file path to sorted row positions that should be deleted.
// Paths are normalized so that absolute S3 URLs and relative paths match.
func collectPositionDeletes(
	ctx context.Context,
	filerClient filer_pb.SeaweedFilerClient,
	bucketName, dataPath string,
	deleteEntries []iceberg.ManifestEntry,
) (map[string][]int64, error) {
	result := make(map[string][]int64)
	for _, entry := range deleteEntries {
		df := entry.DataFile()
		if df.ContentType() != iceberg.EntryContentPosDeletes || isPuffin(df) {
			continue // Puffin is a deletion vector, not a row-level delete file
		}
		fileDeletes, err := readPositionDeleteFile(ctx, filerClient, bucketName, dataPath, entry.DataFile().FilePath())
		if err != nil {
			return nil, fmt.Errorf("read position delete file %s: %w", entry.DataFile().FilePath(), err)
		}
		for filePath, positions := range fileDeletes {
			normalized, err := normalizeIcebergPath(filePath, bucketName, dataPath)
			if err != nil {
				return nil, fmt.Errorf("resolve deleted file %s: %w", filePath, err)
			}
			result[normalized] = append(result[normalized], positions...)
		}
	}
	// Sort positions for each file (binary search during filtering)
	for filePath := range result {
		sort.Slice(result[filePath], func(i, j int) bool {
			return result[filePath][i] < result[filePath][j]
		})
	}
	return result, nil
}

// readPositionDeleteFile reads a position delete Parquet file and returns a map
// from data file path to row positions. The file must have columns "file_path"
// (string) and "pos" (int32 or int64).
func readPositionDeleteFile(
	ctx context.Context,
	filerClient filer_pb.SeaweedFilerClient,
	bucketName, dataPath, filePath string,
) (_ map[string][]int64, err error) {
	defer recoverRead(&err, filePath)
	data, err := loadFileByIcebergPath(ctx, filerClient, bucketName, dataPath, filePath)
	if err != nil {
		return nil, err
	}
	reader, err := newParquetReader(data, filePath)
	if err != nil {
		return nil, err
	}
	defer reader.Close()

	pqSchema := reader.Schema()
	filePathIdx := -1
	posIdx := -1
	for i, col := range pqSchema.Columns() {
		name := strings.Join(col, ".")
		switch name {
		case "file_path":
			filePathIdx = i
		case "pos":
			posIdx = i
		}
	}
	if filePathIdx < 0 || posIdx < 0 {
		return nil, fmt.Errorf("position delete file %s missing required columns (file_path=%d, pos=%d)", filePath, filePathIdx, posIdx)
	}

	result := make(map[string][]int64)
	rows := make([]parquet.Row, 256)
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}
		n, readErr := reader.ReadRows(rows)
		for i := 0; i < n; i++ {
			row := rows[i]
			fp := row[filePathIdx].String()
			pos := row[posIdx].Int64()
			result[fp] = append(result[fp], pos)
		}
		if readErr != nil {
			if readErr == io.EOF {
				break
			}
			return nil, fmt.Errorf("read rows from %s: %w", filePath, readErr)
		}
	}
	return result, nil
}

// equalityDeleteGroup holds the delete keys of the equality delete files that
// share one set of equality field IDs and one scope. An equality delete file
// applies only to data files with a lower data sequence number, and only in
// its own partition unless its spec is unpartitioned (Iceberg spec, "Scan
// Planning"): each key keeps the highest data sequence number of the delete
// files carrying it, and the group the partition it applies to.
type equalityDeleteGroup struct {
	FieldIDs []int
	Keys     map[string]int64 // key -> highest data sequence number of a delete file carrying it
	Scope    deleteScope      // where the group applies
	identity []int            // identitySources of the bin's spec, set by eqDeleteGroupsForBin
}

// deleteInPredicateScope reports whether a delete file may apply to a bin a
// where filter keeps: an unpartitioned one always (it has no field a clause
// could match, and applies to every partition), one whose scope cannot be
// decided always (collectEqualityDeletes then refuses it rather than drop it),
// a partitioned one when its partition matches, or when a clause names a field
// whose value may be lost (checkNullPartitions then leaves its bins alone).
func deleteInPredicateScope(entry iceberg.ManifestEntry, predicate *partitionPredicate, specs map[int]iceberg.PartitionSpec, current, schema *iceberg.Schema) (bool, error) {
	if predicate == nil {
		return true, nil
	}
	scope, err := deleteFileScope(entry.DataFile(), specs, schema)
	if err != nil {
		return true, nil
	}
	if scope.global {
		return true, nil
	}
	spec := specs[int(entry.DataFile().SpecID())]
	lost := lostPartitionFields(spec, scope.partKey, current)
	if slices.ContainsFunc(predicate.Clauses, func(c whereClause) bool { return slices.Contains(lost, c.Field) }) {
		return true, nil
	}
	return predicate.Matches(spec, entry.DataFile().Partition())
}

// collectEqualityDeletes reads equality delete Parquet files and returns groups
// of delete keys, one per distinct set of equality field IDs and scope. This
// correctly handles the case where different delete files use different
// equality columns. A delete file without a data sequence number cannot be
// ordered against the rows it may delete, and is an error.
func collectEqualityDeletes(
	ctx context.Context,
	filerClient filer_pb.SeaweedFilerClient,
	bucketName, dataPath string,
	deleteEntries []iceberg.ManifestEntry,
	schema *iceberg.Schema,
	specs map[int]iceberg.PartitionSpec,
) ([]equalityDeleteGroup, error) {
	groups := make(map[string]*equalityDeleteGroup)
	var order []string

	for _, entry := range deleteEntries {
		if entry.DataFile().ContentType() != iceberg.EntryContentEqDeletes {
			continue
		}
		eqFieldIDs := entry.DataFile().EqualityFieldIDs()
		if len(eqFieldIDs) == 0 {
			continue
		}

		seq := entry.DataSequenceNumber()
		if seq < 0 {
			return nil, fmt.Errorf("equality delete file %s has no data sequence number", entry.DataFile().FilePath())
		}
		scope, err := deleteFileScope(entry.DataFile(), specs, schema)
		if err != nil {
			return nil, err
		}

		groupKey := fmt.Sprintf("%v\x00%s", eqFieldIDs, scope.key())
		gs, ok := groups[groupKey]
		if !ok {
			gs = &equalityDeleteGroup{FieldIDs: eqFieldIDs, Keys: make(map[string]int64), Scope: scope}
			groups[groupKey] = gs
			order = append(order, groupKey)
		}

		keys, err := readEqualityDeleteFile(ctx, filerClient, bucketName, dataPath, entry.DataFile().FilePath(), eqFieldIDs, schema)
		if err != nil {
			return nil, fmt.Errorf("read equality delete file %s: %w", entry.DataFile().FilePath(), err)
		}
		for k := range keys {
			if cur, seen := gs.Keys[k]; !seen || seq > cur {
				gs.Keys[k] = seq
			}
		}
	}

	result := make([]equalityDeleteGroup, 0, len(groups))
	for _, k := range order {
		result = append(result, *groups[k])
	}
	return result, nil
}

// readEqualityDeleteFile reads an equality delete Parquet file and returns a set
// of composite keys built from the specified field IDs. The Iceberg schema is used
// to map field IDs to column names, which are then looked up in the Parquet schema.
func readEqualityDeleteFile(
	ctx context.Context,
	filerClient filer_pb.SeaweedFilerClient,
	bucketName, dataPath, filePath string,
	fieldIDs []int,
	icebergSchema *iceberg.Schema,
) (_ map[string]struct{}, err error) {
	defer recoverRead(&err, filePath)
	data, err := loadFileByIcebergPath(ctx, filerClient, bucketName, dataPath, filePath)
	if err != nil {
		return nil, err
	}
	reader, err := newParquetReader(data, filePath)
	if err != nil {
		return nil, err
	}
	defer reader.Close()

	colIndices, err := resolveEqualityColIndices(reader.Schema(), fieldIDs, icebergSchema, false)
	if err != nil {
		return nil, fmt.Errorf("resolve columns in %s: %w", filePath, err)
	}

	types := equalityKeyTypes(fieldIDs, icebergSchema)

	result := make(map[string]struct{})
	rows := make([]parquet.Row, 256)
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}
		n, readErr := reader.ReadRows(rows)
		for i := 0; i < n; i++ {
			key := buildEqualityKey(rows[i], colIndices, types)
			result[key] = struct{}{}
		}
		if readErr != nil {
			if readErr == io.EOF {
				break
			}
			return nil, fmt.Errorf("read rows from %s: %w", filePath, readErr)
		}
	}
	return result, nil
}

// buildEqualityKey builds a composite string key from specific column values
// in a row, one per entry of types, the columns' Iceberg types. Each value is
// serialized with its length, to prevent collisions from values containing
// separator characters. A negative column index is a field the file lacks: the
// value there is null.
func buildEqualityKey(row parquet.Row, colIndices []int, types []iceberg.Type) string {
	var b strings.Builder
	for i, idx := range colIndices {
		s := equalityKeyString(equalityKeyValue(row, idx), types[i])
		b.WriteString(strconv.Itoa(len(s)))
		b.WriteByte(':')
		b.WriteString(s)
	}
	return b.String()
}

// equalityKeyString renders a value so that two values of one column are equal
// as strings exactly when Iceberg holds them equal, whatever Parquet type each
// file stores the column in: a file written before the column's type was
// widened keeps the narrower one, and writers store one decimal differently.
func equalityKeyString(v parquet.Value, typ iceberg.Type) string {
	kind := v.Kind()
	switch typ.(type) {
	case iceberg.Int32Type, iceberg.Int64Type:
		if kind == parquet.Int32 || kind == parquet.Int64 {
			return "i" + v.String()
		}
	case iceberg.Float32Type, iceberg.Float64Type:
		// a float is compared as the double it widens to
		switch kind {
		case parquet.Float:
			return "f" + strconv.FormatFloat(float64(v.Float()), 'g', -1, 64)
		case parquet.Double:
			return "f" + v.String()
		}
	case iceberg.TimestampType, iceberg.TimestampNsType:
		// a v3 table may turn a date, counted in days, into a timestamp
		if kind == parquet.Int32 {
			perDay := 24 * time.Hour.Microseconds()
			if _, ok := typ.(iceberg.TimestampNsType); ok {
				perDay = 24 * time.Hour.Nanoseconds()
			}
			// one beyond the timestamp's range equals none, and stays a date
			if days := int64(v.Int32()); days*perDay/perDay == days {
				return strconv.Itoa(int(parquet.Int64)) + ":" + strconv.FormatInt(days*perDay, 10)
			}
		}
	case iceberg.DecimalType:
		// the scale is the column's, so the unscaled values decide
		switch kind {
		case parquet.Int32, parquet.Int64:
			return "d" + v.String()
		case parquet.ByteArray, parquet.FixedLenByteArray:
			return "d" + unscaledDecimal(v.ByteArray()).String()
		}
	}
	// any other column is stored in one way, and a null has its own kind
	return strconv.Itoa(int(kind)) + ":" + v.String()
}

// unscaledDecimal reads a decimal's big-endian two's complement bytes.
func unscaledDecimal(raw []byte) *big.Int {
	n := new(big.Int).SetBytes(raw)
	if len(raw) > 0 && raw[0]&0x80 != 0 {
		n.Sub(n, new(big.Int).Lsh(big.NewInt(1), uint(8*len(raw))))
	}
	return n
}

// equalityKeyTypes returns the Iceberg types of an equality delete's columns,
// which resolveEqualityColIndices has found in the schema.
func equalityKeyTypes(fieldIDs []int, icebergSchema *iceberg.Schema) []iceberg.Type {
	types := make([]iceberg.Type, len(fieldIDs))
	for i, id := range fieldIDs {
		if field, ok := icebergSchema.FindFieldByID(id); ok {
			types[i] = field.Type
		}
	}
	return types
}

// equalityKeyValue returns the row's value of the leaf column idx, or null for a
// negative index.
func equalityKeyValue(row parquet.Row, idx int) parquet.Value {
	if idx < 0 {
		return parquet.NullValue()
	}
	if idx < len(row) {
		// a value made by hand, not read from a file, has no column (-1)
		if c := row[idx].Column(); c == idx || c < 0 {
			return row[idx]
		}
	}
	// After a list or a map a row holds more values than columns.
	for _, v := range row {
		if v.Column() == idx {
			return v
		}
	}
	return parquet.NullValue()
}

// resolveEqualityColIndices maps Iceberg field IDs to Parquet column indices.
// A file carrying field ids resolves by id, so a column renamed since the
// file was written still matches; one without ids falls back to the Iceberg
// name. allowMissing reads a column the file lacks as null (-1 marks it in
// the key): for data files only — an equality-delete file always carries
// its equality columns, so a missing one stays an error there.
func resolveEqualityColIndices(pqSchema *parquet.Schema, fieldIDs []int, icebergSchema *iceberg.Schema, allowMissing bool) ([]int, error) {
	if len(fieldIDs) == 0 {
		return nil, nil
	}

	colNameToIdx := make(map[string]int)
	for i, col := range pqSchema.Columns() {
		colNameToIdx[strings.Join(col, ".")] = i
	}
	idToIdx := make(map[int]int)
	for _, f := range pqSchema.Fields() {
		if f.Leaf() && f.ID() > 0 {
			if idx, ok := colNameToIdx[f.Name()]; ok {
				idToIdx[f.ID()] = idx
			}
		}
	}

	indices := make([]int, len(fieldIDs))
	for i, fid := range fieldIDs {
		field, ok := icebergSchema.FindFieldByID(fid)
		if !ok {
			return nil, fmt.Errorf("field ID %d not found in iceberg schema", fid)
		}
		idx, ok := idToIdx[fid]
		if !ok && len(idToIdx) == 0 {
			idx, ok = colNameToIdx[field.Name]
		}
		if !ok {
			// An optional column added to the table after this file was
			// written reads as null there (-1 marks it in the key).
			if allowMissing && !field.Required {
				indices[i] = -1
				continue
			}
			return nil, fmt.Errorf("column %q (field ID %d) not found in parquet schema", field.Name, fid)
		}
		indices[i] = idx
	}
	return indices, nil
}

const (
	// Iceberg's write.parquet.row-group-size-bytes default and PyIceberg's
	// write.parquet.row-group-limit default.
	defaultRowGroupSizeBytes = 128 * 1024 * 1024
	defaultRowGroupRowLimit  = 1048576
	minRowGroupRows          = 1024
)

// rowsPerRowGroup is the most rows one row group of a compacted file holds:
// the row limit, lowered so a row group stays near the byte size, estimated
// from the bin's inputs' bytes per row. parquet-go's writers have no limit of
// their own, so without one every compacted file is a single row group. The
// floor only protects the estimate — a configured row limit always wins.
func rowsPerRowGroup(bin compactionBin, config Config) int64 {
	rows, sizeBytes := config.RowGroupRowLimit, config.RowGroupSizeBytes
	explicit := rows > 0
	if !explicit {
		rows = defaultRowGroupRowLimit
	}
	if sizeBytes <= 0 {
		sizeBytes = defaultRowGroupSizeBytes
	}
	var totalRows int64
	for _, entry := range bin.Entries {
		totalRows += entry.DataFile().Count()
	}
	if totalRows > 0 && bin.TotalSize > 0 {
		bytesPerRow := max(bin.TotalSize/totalRows, 1)
		estimated := max(sizeBytes/bytesPerRow, 1)
		if !explicit {
			estimated = max(estimated, minRowGroupRows)
		}
		rows = min(rows, estimated)
	}
	if !explicit {
		rows = max(rows, minRowGroupRows)
	}
	return rows
}

// rowsPerRowGroupFor is rowsPerRowGroup for the plan: a spatial rewrite
// targets the smaller spatial row group size (capped by row_group_size_mb or
// the table's write.parquet.row-group-size-bytes), with a floor of minSpatialRowGroupRows
// rows instead of minRowGroupRows, since a row group is what a spatial filter
// skips and a row of a large polygon can be tens of kilobytes (5,210
// administrative areas in 3 row groups read 377 MB per point lookup, in 82
// row groups of 64 rows 62 MB). A configured row limit still wins, as it does
// for rowsPerRowGroup.
func rowsPerRowGroupFor(bin compactionBin, config Config, plan *compactionRewritePlan) int64 {
	if plan == nil || plan.strategy != rewriteStrategySpatial {
		return rowsPerRowGroup(bin, config)
	}
	rows := config.RowGroupRowLimit
	explicit := rows > 0
	if !explicit {
		rows = defaultRowGroupRowLimit
	}
	sizeBytes := config.SpatialRowGroupSizeBytes
	if sizeBytes <= 0 {
		sizeBytes = defaultSpatialRowGroupSizeMB * bytesPerMB
	}
	if config.RowGroupSizeBytes > 0 && config.RowGroupSizeBytes < sizeBytes {
		sizeBytes = config.RowGroupSizeBytes
	}
	var totalRows int64
	for _, entry := range bin.Entries {
		totalRows += entry.DataFile().Count()
	}
	if totalRows > 0 && bin.TotalSize > 0 {
		bytesPerRow := max(bin.TotalSize/totalRows, 1)
		estimated := max(sizeBytes/bytesPerRow, minSpatialRowGroupRows)
		rows = min(rows, estimated)
	}
	if !explicit {
		rows = max(rows, minSpatialRowGroupRows)
	}
	return rows
}

// mergeParquetFiles reads multiple small Parquet files and merges them into
// a single Parquet file, optionally filtering out rows matching position or
// equality deletes. Files are processed one at a time to keep memory usage
// proportional to a single input file plus the output buffer.
func mergeParquetFiles(
	ctx context.Context,
	filerClient filer_pb.SeaweedFilerClient,
	bucketName, dataPath string,
	entries []iceberg.ManifestEntry,
	positionDeletes map[string][]int64,
	dvs *deletionVectorSet,
	eqDeleteGroups []equalityDeleteGroup,
	icebergSchema *iceberg.Schema,
	rowGroupRows int64,
	lineage bool,
	identity ...int, // identitySources of the files' spec
) ([]byte, int64, error) {
	// On a v1/v2 table the writer's schema is chosen before any row is
	// written: the union of the bin's file schemas by field id, so a bin of
	// progressively wider files merges in one pass instead of restarting
	// (and rewriting every earlier file) on each wider one. The v3 merge
	// keeps the first file's columns plus the lineage columns.
	//
	// Files neither rule takes, because the table's columns were renamed,
	// moved, dropped or (v3) added, are matched by field id (evolvedLayoutFor).
	var target *parquet.Schema
	var evolved *lineageLayout
	var err error
	if !lineage {
		target, err = binWriterSchema(ctx, filerClient, bucketName, dataPath, entries, identity)
	}
	if errors.Is(err, errDifferentSchemas) {
		evolved, err = evolvedLayoutFor(ctx, filerClient, bucketName, dataPath, entries, icebergSchema, lineage, identity)
	}
	if err != nil {
		return nil, 0, err
	}
	for attempt := 0; ; attempt++ {
		out, rows, err := mergeParquetFilesInto(ctx, filerClient, bucketName, dataPath, entries, positionDeletes, dvs,
			eqDeleteGroups, icebergSchema, rowGroupRows, lineage, target, evolved)
		var wider *widerSchemaError
		if errors.As(err, &wider) && attempt < len(entries) {
			target = wider.schema
			continue
		}
		// a v3 merge learns that its files differ on the way, which spares the
		// others a read of every file's schema
		if errors.Is(err, errDifferentSchemas) && evolved == nil {
			if evolved, err = evolvedLayoutFor(ctx, filerClient, bucketName, dataPath, entries, icebergSchema, lineage, identity); err != nil {
				return nil, 0, err
			}
			if evolved != nil {
				continue
			}
			return nil, 0, errDifferentSchemas
		}
		return out, rows, err
	}
}

// binWriterSchema is the writer schema for a v1/v2 bin-pack merge: the union
// of the files' schemas by field id. Only each file's footer is read to learn
// its schema; the merge then downloads each file once. Files whose schemas
// cannot union (no field ids, nested or repeated columns, a field id or name
// carrying different types) merge only under the old rule — every file's
// schema equal to the first — and the bin is refused as before otherwise.
func binWriterSchema(
	ctx context.Context,
	filerClient filer_pb.SeaweedFilerClient,
	bucketName, dataPath string,
	entries []iceberg.ManifestEntry,
	identity []int,
) (*parquet.Schema, error) {
	var union schemaUnion
	var first *parquet.Schema
	unionable, allEqual := true, true
	for _, entry := range entries {
		source := entry.DataFile().FilePath()
		schema, err := parquetSchemaByIcebergPath(ctx, filerClient, bucketName, dataPath, source)
		if err != nil {
			return nil, fmt.Errorf("schema of %s: %w", source, err)
		}
		if schema == nil {
			return nil, fmt.Errorf("no parquet schema found in %s", source)
		}
		if first == nil {
			first = schema
		} else if !schemasEqual(first, schema) {
			allEqual = false
		}
		if unionable {
			unionable = union.fold(schema, source) == nil
		}
		if !unionable && !allEqual {
			return nil, fmt.Errorf("schema mismatch in %s: %w", source, errDifferentSchemas)
		}
	}
	if unionable {
		for _, e := range union.fields {
			if !e.presentInAll && slices.Contains(identity, e.field.ID()) {
				return nil, fmt.Errorf("schema mismatch: %w: a file lacks the column %q, whose value is in its partition", errDifferentSchemas, e.field.Name())
			}
		}
	}
	if !unionable || first == nil {
		return nil, nil // every file spells the first file's schema
	}
	return union.schema(first.Name(), first), nil
}

// mergeParquetFilesInto merges with target as the writer's schema on a v1/v2
// table (nil: the first file's).
func mergeParquetFilesInto(
	ctx context.Context,
	filerClient filer_pb.SeaweedFilerClient,
	bucketName, dataPath string,
	entries []iceberg.ManifestEntry,
	positionDeletes map[string][]int64,
	dvs *deletionVectorSet,
	eqDeleteGroups []equalityDeleteGroup,
	icebergSchema *iceberg.Schema,
	rowGroupRows int64,
	lineage bool,
	target *parquet.Schema,
	evolved *lineageLayout,
) ([]byte, int64, error) {
	if len(entries) == 0 {
		return nil, 0, fmt.Errorf("no entries to merge")
	}

	// Load the first file to obtain the schema for the writer.
	firstData, err := loadFileByIcebergPath(ctx, filerClient, bucketName, dataPath, entries[0].DataFile().FilePath())
	if err != nil {
		return nil, 0, fmt.Errorf("read parquet file %s: %w", entries[0].DataFile().FilePath(), err)
	}
	firstReader, err := newParquetReader(firstData, entries[0].DataFile().FilePath())
	if err != nil {
		return nil, 0, err
	}
	parquetSchema := firstReader.Schema()
	if parquetSchema == nil {
		firstReader.Close()
		return nil, 0, fmt.Errorf("no parquet schema found in %s", entries[0].DataFile().FilePath())
	}

	resolvedEqGroups, err := resolveEqualityDeleteGroupsForSchema(parquetSchema, eqDeleteGroups, icebergSchema)
	if err != nil {
		firstReader.Close()
		return nil, 0, fmt.Errorf("resolve equality columns: %w", err)
	}

	// On a v3 table the output is the first file's columns plus the lineage
	// columns (row_lineage.go).
	outputSchema := parquetSchema
	var layout *lineageLayout
	if evolved != nil {
		layout, outputSchema = evolved, evolved.schema
	} else if lineage {
		if layout, err = newLineageLayout(parquetSchema); err != nil {
			firstReader.Close()
			return nil, 0, fmt.Errorf("schema of %s: %w", entries[0].DataFile().FilePath(), err)
		}
		outputSchema = layout.schema
	} else if target != nil {
		outputSchema = target
	}

	// joins is how one file enters the merge on a v1/v2 table: converted into
	// the writer's schema when that covers it, with its equality-delete
	// columns resolved on its own schema.
	joins := func(reader *parquet.Reader, entry iceberg.ManifestEntry) (parquet.Conversion, []resolvedEqDeleteGroup, error) {
		if layout != nil {
			return nil, resolvedEqGroups, nil // the layout matches files itself (prepareLineageInput)
		}
		source := entry.DataFile().FilePath()
		conv, err := evolvedFileConversion(outputSchema, reader.Schema(), source)
		if err != nil {
			return nil, nil, err
		}
		if schemasEqual(parquetSchema, reader.Schema()) {
			return conv, resolvedEqGroups, nil
		}
		groups, err := resolveEqualityDeleteGroupsForSchema(reader.Schema(), eqDeleteGroups, icebergSchema)
		if err != nil {
			return nil, nil, fmt.Errorf("resolve equality columns in %s: %w", source, err)
		}
		return conv, groups, nil
	}

	var outputBuf bytes.Buffer
	writer := parquet.NewWriter(&outputBuf, outputSchema, parquet.MaxRowsPerRowGroup(rowGroupRows))

	drainReader := func(reader *parquet.Reader, entry iceberg.ManifestEntry) (_ int64, err error) {
		source := entry.DataFile().FilePath()
		defer recoverRead(&err, source)
		conv, groups, err := joins(reader, entry)
		if err != nil {
			reader.Close()
			return 0, err
		}
		return copyFileRows(ctx, reader, entry, layout, bucketName, dataPath, positionDeletes, dvs, groups, eqDeleteGroups, icebergSchema, func(filtered []parquet.Row) error {
			if conv != nil {
				if _, err := conv.Convert(filtered); err != nil {
					return fmt.Errorf("convert rows from %s: %w", source, err)
				}
			}
			if _, err := writer.WriteRows(filtered); err != nil {
				return fmt.Errorf("write rows from %s: %w", source, err)
			}
			return nil
		})
	}

	// Drain the first file.
	totalRows, err := drainReader(firstReader, entries[0])
	if err != nil {
		writer.Close()
		return nil, 0, err
	}
	firstData = nil // allow GC

	// Process remaining files one at a time.
	for _, entry := range entries[1:] {
		select {
		case <-ctx.Done():
			writer.Close()
			return nil, 0, ctx.Err()
		default:
		}

		data, err := loadFileByIcebergPath(ctx, filerClient, bucketName, dataPath, entry.DataFile().FilePath())
		if err != nil {
			writer.Close()
			return nil, 0, fmt.Errorf("read parquet file %s: %w", entry.DataFile().FilePath(), err)
		}

		reader, err := newParquetReader(data, entry.DataFile().FilePath())
		if err != nil {
			writer.Close()
			return nil, 0, err
		}
		rowsWritten, err := drainReader(reader, entry)
		if err != nil {
			writer.Close()
			return nil, 0, err
		}
		totalRows += rowsWritten
		// data goes out of scope here, eligible for GC before next iteration.
	}

	if err := writer.Close(); err != nil {
		return nil, 0, fmt.Errorf("close writer: %w", err)
	}

	return outputBuf.Bytes(), totalRows, nil
}

type resolvedEqDeleteGroup struct {
	colIndices []int
	types      []iceberg.Type
	keys       map[string]int64 // key -> highest data sequence number of a delete carrying it
}

// equalityDeletesFor returns the data sequence number of entry's data file: a
// row is deleted only by a key whose delete files' sequence number is higher.
// The groups are already the bin's (eqDeleteGroupsForBin). A data file without
// one, when deletes may apply to it, is an error rather than a guess.
func equalityDeletesFor(groups []resolvedEqDeleteGroup, entry iceberg.ManifestEntry) ([]resolvedEqDeleteGroup, int64, error) {
	dataSeq := entry.DataSequenceNumber()
	if len(groups) > 0 && dataSeq < 0 {
		return nil, 0, fmt.Errorf("data file %s has no data sequence number to order its equality deletes against", entry.DataFile().FilePath())
	}
	return groups, dataSeq, nil
}

func resolveEqualityDeleteGroupsForSchema(
	parquetSchema *parquet.Schema,
	eqDeleteGroups []equalityDeleteGroup,
	icebergSchema *iceberg.Schema,
) ([]resolvedEqDeleteGroup, error) {
	if len(eqDeleteGroups) == 0 || icebergSchema == nil {
		return nil, nil
	}

	resolved := make([]resolvedEqDeleteGroup, 0, len(eqDeleteGroups))
	for _, g := range eqDeleteGroups {
		indices, err := resolveEqualityColIndices(parquetSchema, g.FieldIDs, icebergSchema, true)
		if err != nil {
			return nil, err
		}
		for i, idx := range indices {
			if idx >= 0 {
				continue
			}
			// the key's value is not null there, but what the reader puts in
			field, _ := icebergSchema.FindFieldByID(g.FieldIDs[i])
			if field.InitialDefault != nil || slices.Contains(g.identity, field.ID) {
				return nil, fmt.Errorf("the file lacks the column %q, whose value is its initial default or in its partition", field.Name)
			}
		}
		resolved = append(resolved, resolvedEqDeleteGroup{colIndices: indices, types: equalityKeyTypes(g.FieldIDs, icebergSchema), keys: g.Keys})
	}
	return resolved, nil
}

func visitFilteredParquetRows(
	ctx context.Context,
	reader *parquet.Reader,
	source, bucketName, dataPath string,
	positionDeletes map[string][]int64,
	dvs *deletionVectorSet,
	resolvedEqGroups []resolvedEqDeleteGroup,
	dataSeq int64, // the file's data sequence number: only later deletes apply to it
	onRows func(rows []parquet.Row, positions []int64) error,
) (int64, error) {
	defer reader.Close()

	rows := make([]parquet.Row, 256)
	filteredRows := make([]parquet.Row, 0, len(rows))
	// each kept row's position in the file before any delete: what a v3
	// _row_id is inherited from
	filteredPositions := make([]int64, 0, len(rows))
	normalizedSource, err := normalizeIcebergPath(source, bucketName, dataPath)
	if err != nil {
		return 0, err
	}
	posDeletes := positionDeletes[normalizedSource]
	posDeleteIdx := 0
	var vector *roaring64.Bitmap
	if dvs != nil {
		vector = dvs.positions[normalizedSource]
	}
	var absolutePos int64
	var totalRows int64

	for {
		select {
		case <-ctx.Done():
			return totalRows, ctx.Err()
		default:
		}

		n, readErr := reader.ReadRows(rows)
		if n > 0 {
			filteredRows = filteredRows[:0]
			filteredPositions = filteredPositions[:0]
			for i := 0; i < n; i++ {
				rowPos := absolutePos + int64(i)
				for posDeleteIdx < len(posDeletes) && posDeletes[posDeleteIdx] < rowPos {
					posDeleteIdx++
				}
				if posDeleteIdx < len(posDeletes) && posDeletes[posDeleteIdx] == rowPos {
					posDeleteIdx++
					continue
				}
				if vector != nil && vector.Contains(uint64(rowPos)) {
					continue
				}

				deleted := false
				for _, g := range resolvedEqGroups {
					key := buildEqualityKey(rows[i], g.colIndices, g.types)
					if deleteSeq, ok := g.keys[key]; ok && deleteSeq > dataSeq {
						deleted = true
						break
					}
				}
				if deleted {
					continue
				}

				filteredRows = append(filteredRows, rows[i])
				filteredPositions = append(filteredPositions, rowPos)
			}
			absolutePos += int64(n)
			if len(filteredRows) > 0 {
				if err := onRows(filteredRows, filteredPositions); err != nil {
					return totalRows, err
				}
				totalRows += int64(len(filteredRows))
			}
		}

		if readErr != nil {
			if readErr == io.EOF {
				return totalRows, nil
			}
			return totalRows, fmt.Errorf("read rows from %s: %w", source, readErr)
		}
	}
}

// mergedPiece is one file a merge produced. lo and hi are the spatial keys of
// its first and last keyed row (spatial merges only).
type mergedPiece struct {
	data   []byte
	rows   int64
	lo, hi int64
}

// mergeParquetFilesSorted is mergeParquetFiles for a plan that sorts. It hands
// the output to emit: one file, or with pieceSize a spatial merge's rows cut
// into files of about that size, one after the other, so that only one is in
// memory at a time. It returns the rows written; emit is not called for a merge
// that leaves none, nor for one that fails before all its files are read. Files
// that spell the table's columns differently are matched by field id
// (evolvedLayoutFor). That is found out when the merge of them as they are
// fails: on a file that differs, or because the first one lacks the column
// that sorts, or has it under another name.
func mergeParquetFilesSorted(
	ctx context.Context,
	filerClient filer_pb.SeaweedFilerClient,
	bucketName, dataPath string,
	bin compactionBin,
	positionDeletes map[string][]int64,
	dvs *deletionVectorSet,
	eqDeleteGroups []equalityDeleteGroup,
	icebergSchema *iceberg.Schema,
	rewritePlan *compactionRewritePlan,
	rowGroupRows int64,
	lineage bool,
	pieceSize int64,
	emit func(mergedPiece) error,
	identity ...int, // identitySources of the files' spec
) (int64, error) {
	rows, err := mergeParquetFilesSortedInto(ctx, filerClient, bucketName, dataPath, bin, positionDeletes, dvs,
		eqDeleteGroups, icebergSchema, rewritePlan, rowGroupRows, lineage, pieceSize, emit, nil)
	differ := errors.Is(err, errDifferentSchemas)
	if !differ && !errors.Is(err, errSpatialOrderUnavailable) && !errors.Is(err, errNoSortingColumn) {
		return rows, err
	}
	evolved, evolvedErr := evolvedLayoutFor(ctx, filerClient, bucketName, dataPath, bin.Entries, icebergSchema, lineage, identity)
	if evolvedErr != nil && differ {
		return 0, evolvedErr
	}
	if evolvedErr != nil || evolved == nil {
		return 0, err
	}
	return mergeParquetFilesSortedInto(ctx, filerClient, bucketName, dataPath, bin, positionDeletes, dvs,
		eqDeleteGroups, icebergSchema, rewritePlan, rowGroupRows, lineage, pieceSize, emit, evolved)
}

// errNoSortingColumn is a sort column the merged file would not have.
var errNoSortingColumn = errors.New("resolve parquet sorting columns")

func mergeParquetFilesSortedInto(
	ctx context.Context,
	filerClient filer_pb.SeaweedFilerClient,
	bucketName, dataPath string,
	bin compactionBin,
	positionDeletes map[string][]int64,
	dvs *deletionVectorSet,
	eqDeleteGroups []equalityDeleteGroup,
	icebergSchema *iceberg.Schema,
	rewritePlan *compactionRewritePlan,
	rowGroupRows int64,
	lineage bool,
	pieceSize int64,
	emit func(mergedPiece) error,
	evolved *lineageLayout,
) (int64, error) {
	entries := bin.Entries
	if len(entries) == 0 {
		return 0, fmt.Errorf("no entries to merge")
	}
	if !rewritePlan.sorts() {
		return 0, fmt.Errorf("sorted merge requires sort rewrite plan")
	}
	spatial := rewritePlan.strategy == rewriteStrategySpatial && rewritePlan.spatial != nil
	var extent geoBox4
	if spatial {
		var ok bool
		if extent, ok = rewritePlan.spatial.extent(); !ok {
			// a projected column whose files carry no geometry bounds: nothing to lay the grid over
			return 0, fmt.Errorf("%w: no geometry bounds on the bin's files", errSpatialOrderUnavailable)
		}
	}

	spillDir := rewritePlan.spillDir
	if spillDir == "" {
		// NewFileBufferPool takes filepath.Abs of what it is given, and
		// filepath.Abs("") is the working directory, not the temp directory.
		spillDir = os.TempDir()
	}
	// The files of a merge into one file each fit in memory. Those of a larger
	// one may not: they are read through a temporary file, one at a time.
	inputs := &mergeInputs{dir: spillDir}
	defer inputs.close()
	if pieceSize > 0 {
		inputs.maxInMemory = maxInMemoryMergeInput
	}

	firstReader, err := inputs.open(ctx, filerClient, bucketName, dataPath, entries[0].DataFile().FilePath())
	if err != nil {
		return 0, err
	}
	parquetSchema := firstReader.Schema()
	if parquetSchema == nil {
		firstReader.Close()
		return 0, fmt.Errorf("no parquet schema found in %s", entries[0].DataFile().FilePath())
	}

	outputSchema := parquetSchema
	layout := evolved
	if layout != nil {
		outputSchema = layout.schema
	} else if lineage {
		if layout, err = newLineageLayout(parquetSchema); err != nil {
			firstReader.Close()
			return 0, fmt.Errorf("schema of %s: %w", entries[0].DataFile().FilePath(), err)
		}
		outputSchema = layout.schema
	}

	// The spatial order sorts by a key computed from each row's geometry,
	// carried as an extra last column through the sort and dropped on the way
	// to the output (spatial_order.go, spatial_spool.go).
	sortSchema := outputSchema
	var keyer *spatialKeyer
	keyColumn := 0
	var sortingColumns []parquet.SortingColumn
	if spatial {
		col := geometryLeafIndex(outputSchema, rewritePlan.spatial.fieldID, rewritePlan.spatial.column)
		if col < 0 {
			// e.g. files without field ids whose geometry column was renamed since: the caller bin-packs the bin
			firstReader.Close()
			return 0, fmt.Errorf("%w: no geometry column %q in %s", errSpatialOrderUnavailable, rewritePlan.spatial.column, entries[0].DataFile().FilePath())
		}
		keyer = &spatialKeyer{column: col, extent: extent}
		keyColumn = len(outputSchema.Columns())
		var keyName string
		sortSchema, keyName = keyedSchema(outputSchema)
		sortingColumns = []parquet.SortingColumn{parquet.Ascending(keyName)}
	} else {
		sortingColumns, err = rewritePlan.parquetSortingColumns(outputSchema)
		if err != nil {
			firstReader.Close()
			return 0, fmt.Errorf("%w: %w", errNoSortingColumn, err)
		}
	}

	resolvedEqGroups, err := resolveEqualityDeleteGroupsForSchema(parquetSchema, eqDeleteGroups, icebergSchema)
	if err != nil {
		firstReader.Close()
		return 0, fmt.Errorf("resolve equality columns: %w", err)
	}

	// Sorted rewrites stream rows through parquet-go's sorting writer rather
	// than holding the whole bin: rows accumulate until sortBufferRows, then a
	// sorted run is encoded into a temporary row group, and Close merges the
	// runs into the output. The runs live in files from a buffer pool instead
	// of on the heap, so a bin larger than memory sorts rather than failing.
	sortBufferRows := rewritePlan.bufferRows
	if sortBufferRows < minSortBufferRows {
		sortBufferRows = defaultSortBufferRows
	}
	if pieceSize > 0 && bin.TotalSize > pieceSize {
		// Every other merge holds at most a target size of input in memory,
		// however wide the rows: keep it so when the input is larger.
		var rows int64
		for _, entry := range entries {
			rows += entry.DataFile().Count()
		}
		share := float64(pieceSize) / float64(bin.TotalSize)
		sortBufferRows = min(sortBufferRows, max(int64(float64(rows)*share), minSortBufferRows))
	}

	var outputBuf bytes.Buffer
	// The spatial key must not reach the output: a spatial merge sorts into a
	// temporary file and a plain writer writes the output from it without the
	// key (spatial_spool.go).
	var sortedOut io.Writer = &outputBuf
	var spool *sortSpool
	if keyer != nil {
		if spool, err = newSortSpool(spillDir); err != nil {
			firstReader.Close()
			return 0, err
		}
		defer spool.remove()
		sortedOut = spool.file
	}
	writer := parquet.NewSortingWriter[any](sortedOut, sortBufferRows, sortSchema,
		parquet.MaxRowsPerRowGroup(rowGroupRows),
		parquet.SortingWriterConfig(
			parquet.SortingColumns(sortingColumns...),
			parquet.SortingBuffers(parquet.NewFileBufferPool(spillDir, "seaweedfs-iceberg-sort-*")),
		),
	)
	// Closing returns the run files to the pool, which deletes them. A failure
	// before that has to release them too, or the job leaves temp files behind.
	closed := false
	defer func() {
		if !closed {
			writer.Reset(io.Discard)
		}
	}()

	var keyed []parquet.Row
	var keyedValues []parquet.Value // backing store of keyed, reused per batch: the writer copies the values it is handed
	writeRows := func(reader *parquet.Reader, entry iceberg.ManifestEntry) (_ int64, err error) {
		defer recoverRead(&err, entry.DataFile().FilePath())
		return copyFileRows(ctx, reader, entry, layout, bucketName, dataPath, positionDeletes, dvs, resolvedEqGroups, eqDeleteGroups, icebergSchema, func(filtered []parquet.Row) error {
			if keyer != nil {
				// the key goes after each row's values in a buffer of our own, never into the reader's or the mapper's
				need := 0
				for _, row := range filtered {
					need += len(row) + 1
				}
				if cap(keyedValues) < need {
					keyedValues = make([]parquet.Value, 0, need)
				}
				keyedValues, keyed = keyedValues[:0], keyed[:0]
				for _, row := range filtered {
					start := len(keyedValues)
					keyedValues = append(keyedValues, row...)
					keyedValues = append(keyedValues, parquet.Int64Value(keyer.key(row)).Level(0, 0, keyColumn))
					keyed = append(keyed, parquet.Row(keyedValues[start:len(keyedValues):len(keyedValues)]))
				}
				filtered = keyed
			}
			// The writer's row buffer copies the values it is handed, so these
			// rows need no cloning out of the reader's own buffer first.
			_, writeErr := writer.WriteRows(filtered)
			return writeErr
		})
	}

	totalRows, err := writeRows(firstReader, entries[0])
	if err != nil {
		return 0, err
	}

	for _, entry := range entries[1:] {
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		default:
		}

		reader, err := inputs.open(ctx, filerClient, bucketName, dataPath, entry.DataFile().FilePath())
		if err != nil {
			return 0, err
		}
		if layout == nil && !schemasEqual(parquetSchema, reader.Schema()) {
			reader.Close()
			return 0, fmt.Errorf("schema mismatch in %s: %w", entry.DataFile().FilePath(), errDifferentSchemas)
		}

		rowsWritten, err := writeRows(reader, entry)
		if err != nil {
			return 0, err
		}
		totalRows += rowsWritten
	}

	if err := writer.Close(); err != nil {
		return 0, fmt.Errorf("close sorting writer: %w", err)
	}
	closed = true

	if totalRows == 0 {
		return 0, nil
	}
	if spool != nil {
		return totalRows, spool.copyTo(ctx, outputSchema, rowGroupRows, pieceSize, emit)
	}
	return totalRows, emit(mergedPiece{data: outputBuf.Bytes(), rows: totalRows})
}

// compactRandomSuffix returns a short random hex string for use in artifact
// filenames to prevent collisions between concurrent runs.
func compactRandomSuffix() string {
	b := make([]byte, 4)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%x", time.Now().UnixNano()&0xFFFFFFFF)
	}
	return hex.EncodeToString(b)
}

// schemasEqual compares two parquet schemas structurally, and their Iceberg
// field ids wherever both carry them.
func schemasEqual(a, b *parquet.Schema) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return parquet.EqualNodes(a, b) && fieldIDsAgree(a, b)
}

// fieldIDsAgree reports whether two structurally equal nodes carry the same
// Iceberg field id at every position where both carry one. parquet-go's
// EqualNodes ignores field ids, so a column dropped and re-added under the
// same name and type (a new field id) looked like the old one, and a merge
// filed the old values under the new field, or the live values under the
// dropped one.
func fieldIDsAgree(a, b parquet.Node) bool {
	if a.ID() > 0 && b.ID() > 0 && a.ID() != b.ID() {
		return false
	}
	if a.Leaf() || b.Leaf() {
		return a.Leaf() == b.Leaf()
	}
	fa, fb := a.Fields(), b.Fields()
	if len(fa) != len(fb) {
		return false
	}
	for i := range fa {
		if fa[i].Name() != fb[i].Name() || !fieldIDsAgree(fa[i], fb[i]) {
			return false
		}
	}
	return true
}

// ensureFilerDir ensures a directory exists in the filer.
func ensureFilerDir(ctx context.Context, client filer_pb.SeaweedFilerClient, dirPath string) error {
	parentDir := path.Dir(dirPath)
	dirName := path.Base(dirPath)

	_, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{
		Directory: parentDir,
		Name:      dirName,
	})
	if err == nil {
		return nil // already exists
	}
	if !errors.Is(err, filer_pb.ErrNotFound) && status.Code(err) != codes.NotFound {
		return fmt.Errorf("lookup dir %s: %w", dirPath, err)
	}

	resp, createErr := client.CreateEntry(ctx, &filer_pb.CreateEntryRequest{
		Directory: parentDir,
		Entry: &filer_pb.Entry{
			Name:        dirName,
			IsDirectory: true,
			Attributes: &filer_pb.FuseAttributes{
				Mtime:    time.Now().Unix(),
				Crtime:   time.Now().Unix(),
				FileMode: uint32(0755),
			},
		},
	})
	if createErr != nil {
		return createErr
	}
	if resp.Error != "" && !strings.Contains(resp.Error, "exist") {
		return fmt.Errorf("create dir %s: %s", dirPath, resp.Error)
	}
	return nil
}
