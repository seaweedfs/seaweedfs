package iceberg

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"sort"
	"strings"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/table/dv"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	filer_pb "github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// Deletion vectors in compaction.
//
// A format-version-3 DELETE or UPDATE leaves the data file in place and writes
// a Puffin deletion vector (DV) naming the deleted row positions of that one
// file. Without a DV reader every file a DV covered would be left out of
// compaction for good: a table reloaded with DELETE + INSERT would keep its
// old file and the vector that hides all of it, and every reader would pay for
// both. The vector is read and applied like a Parquet position delete, and
// a file whose deleted share passes delete_ratio_threshold_percent is
// rewritten on its own (or, when every row is deleted, dropped without being
// read), whatever min_input_files says.

// deletionVectorSet is what compaction knows about the vectors of a snapshot,
// keyed by the normalized path of the data file each one covers.
type deletionVectorSet struct {
	// each vector's positions, kept as the bitmap it was decoded into; filled
	// only when read
	positions map[string]*roaring64.Bitmap
	// the vector entries, for the commit that removes a consumed vector
	entries map[string]iceberg.ManifestEntry
	// deleted-row count from the manifest (a DV's record_count is its
	// cardinality, spec v3), for planning without opening the Puffin file
	cardinality map[string]int64
	// files whose vector could not be used: they stay out of compaction
	unusable map[string]bool
}

// indexDeletionVectors collects the DV entries of a snapshot without reading
// them. A data file named by two vectors is invalid (one DV per file, spec v3)
// and is kept out of compaction rather than merged with either.
func indexDeletionVectors(deleteEntries []iceberg.ManifestEntry, bucketName, dataPath string) (*deletionVectorSet, error) {
	set := &deletionVectorSet{
		positions:   map[string]*roaring64.Bitmap{},
		entries:     map[string]iceberg.ManifestEntry{},
		cardinality: map[string]int64{},
		unusable:    map[string]bool{},
	}
	for _, entry := range deleteEntries {
		df := entry.DataFile()
		if df.ContentType() != iceberg.EntryContentPosDeletes || !isPuffin(df) {
			continue
		}
		ref := df.ReferencedDataFile()
		if ref == nil || *ref == "" {
			return nil, fmt.Errorf("deletion vector %s has no referenced data file", df.FilePath())
		}
		key, err := normalizeIcebergPath(*ref, bucketName, dataPath)
		if err != nil {
			return nil, fmt.Errorf("resolve deletion vector source %s: %w", *ref, err)
		}
		if _, dup := set.entries[key]; dup {
			set.unusable[key] = true
			continue
		}
		set.entries[key] = entry
		set.cardinality[key] = df.Count()
		if df.ContentOffset() == nil || df.ContentSizeInBytes() == nil {
			set.unusable[key] = true
		}
	}
	return set, nil
}

func (s *deletionVectorSet) covers(key string) bool {
	if s == nil {
		return false
	}
	_, ok := s.entries[key]
	return ok
}

// read decodes the vectors of the given data files (keyed like the set, each
// with its record count), each checked against its manifest cardinality
// (dv.DeserializeDV checks length, magic and CRC too). A vector naming more rows
// than its file has is not loaded at all. A vector that cannot be read marks its file unusable; it never
// fails the run, and it never lets the file merge without its deletes.
func (s *deletionVectorSet) read(ctx context.Context, filerClient filer_pb.SeaweedFilerClient,
	bucketName, dataPath string, covered map[string]int64) {
	if s == nil {
		return
	}
	puffins := map[string][]byte{}
	for key, records := range covered {
		entry, ok := s.entries[key]
		if !ok || s.unusable[key] {
			continue
		}
		if _, done := s.positions[key]; done {
			continue
		}
		if s.cardinality[key] > records {
			glog.Warningf("iceberg compact: deletion vector for %s names %d rows of a %d-row file, file left as it is", key, s.cardinality[key], records)
			s.unusable[key] = true
			continue
		}
		positions, err := readDeletionVector(ctx, filerClient, bucketName, dataPath, entry.DataFile(), puffins)
		if err != nil {
			glog.Warningf("iceberg compact: deletion vector for %s not applied, file left as it is: %v", key, err)
			s.unusable[key] = true
			continue
		}
		s.positions[key] = positions
	}
}

func readDeletionVector(ctx context.Context, filerClient filer_pb.SeaweedFilerClient,
	bucketName, dataPath string, df iceberg.DataFile, cache map[string][]byte) (*roaring64.Bitmap, error) {
	data, ok := cache[df.FilePath()]
	if !ok {
		var err error
		data, err = loadFileByIcebergPath(ctx, filerClient, bucketName, dataPath, df.FilePath())
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", df.FilePath(), err)
		}
		cache[df.FilePath()] = data
	}
	offset, size := *df.ContentOffset(), *df.ContentSizeInBytes()
	if offset < 0 || size <= 0 || offset > int64(len(data)) || size > int64(len(data))-offset {
		return nil, fmt.Errorf("blob [%d, +%d) outside %s (%d bytes)", offset, size, df.FilePath(), len(data))
	}
	blob := data[offset : offset+size]
	if _, err := dv.DeserializeDV(blob, df.Count()); err != nil {
		return nil, fmt.Errorf("decode %s: %w", df.FilePath(), err)
	}
	// the same portable bitmap, between the length and magic and the CRC
	bitmap := blob[8 : len(blob)-4]
	if err := validatePortableBitmap(bitmap); err != nil {
		return nil, fmt.Errorf("decode %s: %w", df.FilePath(), err)
	}
	positions := roaring64.New()
	if _, err := positions.ReadFrom(bytes.NewReader(bitmap)); err != nil {
		return nil, fmt.Errorf("decode %s: %w", df.FilePath(), err)
	}
	return positions, nil
}

// validatePortableBitmap does the checks of roaring64's Validate in one pass
// over the serialized bitmap; Validate compares every pair of runs in a
// container.
func validatePortableBitmap(data []byte) error {
	errTruncated := errors.New("truncated bitmap")
	take := func(n int) ([]byte, error) {
		if n < 0 || n > len(data) {
			return nil, errTruncated
		}
		b := data[:n]
		data = data[n:]
		return b, nil
	}
	head, err := take(8)
	if err != nil {
		return err
	}
	var lastBucket uint32
	for i := uint64(0); i < binary.LittleEndian.Uint64(head); i++ {
		keyBytes, err := take(4)
		if err != nil {
			return err
		}
		key := binary.LittleEndian.Uint32(keyBytes)
		if i > 0 && key <= lastBucket {
			return fmt.Errorf("bucket %d after %d", key, lastBucket)
		}
		lastBucket = key
		cookieBytes, err := take(4)
		if err != nil {
			return err
		}
		var size int
		var runFlags []byte
		switch cookie := binary.LittleEndian.Uint32(cookieBytes); {
		case cookie&0xFFFF == 12347:
			size = int(cookie>>16) + 1
			if runFlags, err = take((size + 7) / 8); err != nil {
				return err
			}
		case cookie == 12346:
			sizeBytes, err := take(4)
			if err != nil {
				return err
			}
			n := binary.LittleEndian.Uint32(sizeBytes)
			if n > 1<<16 {
				return fmt.Errorf("%d containers in a bucket", n)
			}
			size = int(n)
		default:
			return errors.New("unknown bitmap cookie")
		}
		if size == 0 {
			return fmt.Errorf("empty bucket %d", lastBucket)
		}
		header, err := take(4 * size)
		if err != nil {
			return err
		}
		if runFlags == nil || size >= 4 {
			if _, err := take(4 * size); err != nil {
				return err
			}
		}
		for c := 0; c < size; c++ {
			if c > 0 && binary.LittleEndian.Uint16(header[4*c:]) <= binary.LittleEndian.Uint16(header[4*c-4:]) {
				return errors.New("containers out of order")
			}
			card := int(binary.LittleEndian.Uint16(header[4*c+2:])) + 1
			switch {
			case runFlags != nil && runFlags[c/8]&(1<<(c%8)) != 0:
				countBytes, err := take(2)
				if err != nil {
					return err
				}
				count := int(binary.LittleEndian.Uint16(countBytes))
				if count == 0 {
					return errors.New("empty run container")
				}
				runs, err := take(4 * count)
				if err != nil {
					return err
				}
				next := 0
				for r := 0; r < len(runs); r += 4 {
					start := int(binary.LittleEndian.Uint16(runs[r:]))
					end := start + int(binary.LittleEndian.Uint16(runs[r+2:]))
					if start < next || end > 0xFFFF {
						return errors.New("runs out of order, overlapping or touching")
					}
					next = end + 2
				}
			case card > 4096:
				words, err := take(8192)
				if err != nil {
					return err
				}
				ones := 0
				for w := 0; w < len(words); w += 8 {
					ones += bits.OnesCount64(binary.LittleEndian.Uint64(words[w:]))
				}
				if ones != card {
					return fmt.Errorf("bitmap container holds %d values, header says %d", ones, card)
				}
			default:
				values, err := take(2 * card)
				if err != nil {
					return err
				}
				for v := 2; v < len(values); v += 2 {
					if binary.LittleEndian.Uint16(values[v:]) <= binary.LittleEndian.Uint16(values[v-2:]) {
						return errors.New("array container out of order")
					}
				}
			}
		}
	}
	if len(data) != 0 {
		return fmt.Errorf("%d bytes after the bitmap", len(data))
	}
	return nil
}

// deletedShare is the share (0..1) of a data file's rows its vector deletes,
// from manifest counts. A file with no vector, or with a count the manifest
// does not give, is 0.
func (s *deletionVectorSet) deletedShare(key string, records int64) float64 {
	if s == nil || records <= 0 || s.unusable[key] {
		return 0
	}
	n, ok := s.cardinality[key]
	if !ok || n <= 0 {
		return 0
	}
	if n >= records {
		return 1
	}
	return float64(n) / float64(records)
}

// coversWholeFile: the vector deletes every position of a records-row file.
// Once decoded (execution) the positions must be exactly 0..records-1, so a
// vector naming a position past the end never drops a file with a live row;
// such a file is rewritten instead, its deletes applied row by row. Planning,
// which decodes nothing, goes by the manifest count.
func (s *deletionVectorSet) coversWholeFile(key string, records int64) bool {
	positions, decoded := s.positions[key]
	if !decoded {
		return true
	}
	return records > 0 && positions.GetCardinality() == uint64(records) && positions.Maximum() == uint64(records-1)
}

// splitDeleteHeavy separates the files compaction rewrites because of their
// deletes from the rest, and drops the files the merge cannot read because they
// are outside the table's directory, and those whose vector cannot be used or
// names more rows than the file has.
// thresholdPercent 0 turns the delete-driven selection off; covered files then
// only merge in ordinary bins, with their deletes applied.
func splitDeleteHeavy(entries []iceberg.ManifestEntry, dvs *deletionVectorSet, thresholdPercent, targetSize int64,
	bucketName, dataPath string) (heavy, rest []iceberg.ManifestEntry, err error) {
	for _, entry := range entries {
		key, err := normalizeIcebergPath(entry.DataFile().FilePath(), bucketName, dataPath)
		if err != nil {
			return nil, nil, fmt.Errorf("resolve data file %s: %w", entry.DataFile().FilePath(), err)
		}
		df := entry.DataFile()
		if outsideTable(bucketName, dataPath, df.FilePath()) {
			continue
		}
		if dvs != nil && (dvs.unusable[key] || dvs.cardinality[key] > df.Count()) {
			continue
		}
		share := dvs.deletedShare(key, df.Count())
		if thresholdPercent > 0 && share > 0 && min(dvs.cardinality[key], df.Count())*100 >= thresholdPercent*df.Count() &&
			// only Parquet merges; a file past the target size is read whole into memory by the merge, so it is
			// taken only when it is dropped unread (every row deleted)
			strings.EqualFold(string(df.FileFormat()), string(iceberg.ParquetFile)) &&
			(df.FileSizeBytes() < targetSize || (share >= 1 && dvs.coversWholeFile(key, df.Count()))) {
			heavy = append(heavy, entry)
			continue
		}
		rest = append(rest, entry)
	}
	return heavy, rest, nil
}

// buildDeleteHeavyBins groups delete-heavy files by partition spec and value.
// A file whose every row is deleted goes to a drop-only bin (removed, never
// read). The others (each under targetSize, splitDeleteHeavy) pack in the
// plan's file order, like buildPlannedCompactionBins, by their live bytes up
// to targetSize, and by their input bytes up to inputCap (0 = no cap).
func buildDeleteHeavyBins(entries []iceberg.ManifestEntry, dvs *deletionVectorSet, targetSize, inputCap int64,
	meta table.Metadata, plan *compactionRewritePlan, bucketName, dataPath string) ([]compactionBin, error) {
	type group struct {
		drop    compactionBin
		rewrite []iceberg.ManifestEntry
		live    map[string]int64
	}
	groups := map[string]*group{}
	var order []string
	for _, entry := range entries {
		df := entry.DataFile()
		key, err := normalizeIcebergPath(df.FilePath(), bucketName, dataPath)
		if err != nil {
			return nil, err
		}
		partKey := partitionKey(df.Partition())
		gk := fmt.Sprintf("spec%d\x00%s", df.SpecID(), partKey)
		g, ok := groups[gk]
		if !ok {
			g = &group{drop: compactionBin{PartitionKey: partKey, Partition: df.Partition(), SpecID: df.SpecID(), DropOnly: true},
				live: map[string]int64{}}
			groups[gk] = g
			order = append(order, gk)
		}
		share := dvs.deletedShare(key, df.Count())
		if share >= 1 && dvs.coversWholeFile(key, df.Count()) {
			g.drop.Entries = append(g.drop.Entries, entry)
			g.drop.TotalSize += df.FileSizeBytes()
			continue
		}
		g.rewrite = append(g.rewrite, entry)
		live := int64(float64(df.FileSizeBytes()) * (1 - share))
		if share >= 1 {
			// the count says every row, the positions do not: count the whole file
			live = df.FileSizeBytes()
		}
		g.live[df.FilePath()] = live
	}
	sort.Strings(order)

	var bins []compactionBin
	for _, gk := range order {
		g := groups[gk]
		if len(g.drop.Entries) > 0 {
			bins = append(bins, g.drop)
		}
		compactionOrderFor(meta, g.rewrite, plan).sortEntries(g.rewrite)
		var cur compactionBin
		var curLive int64
		flush := func() {
			if len(cur.Entries) > 0 {
				bins = append(bins, cur)
			}
			cur, curLive = compactionBin{}, 0
		}
		for _, entry := range g.rewrite {
			df := entry.DataFile()
			live := g.live[df.FilePath()]
			if len(cur.Entries) > 0 && (curLive+live > targetSize || (inputCap > 0 && cur.TotalSize+df.FileSizeBytes() > inputCap)) {
				flush()
			}
			if len(cur.Entries) == 0 {
				cur = compactionBin{PartitionKey: g.drop.PartitionKey, Partition: g.drop.Partition, SpecID: g.drop.SpecID}
			}
			cur.Entries = append(cur.Entries, entry)
			cur.TotalSize += df.FileSizeBytes()
			curLive += live
		}
		flush()
	}
	return bins, nil
}

// consumedDeletionVectors names, by the normalized path of the data file each
// covers, the vectors whose data file the compaction removed: they leave the
// table with it. Never keyed by the Puffin file: one Puffin file may hold the
// vectors of several data files (Spark writes them so), and the vectors of the
// files left in place must stay.
func consumedDeletionVectors(dvs *deletionVectorSet, removed []iceberg.ManifestEntry, bucketName, dataPath string) (map[string]bool, error) {
	consumed := map[string]bool{}
	if dvs == nil {
		return consumed, nil
	}
	for _, entry := range removed {
		key, err := normalizeIcebergPath(entry.DataFile().FilePath(), bucketName, dataPath)
		if err != nil {
			return nil, err
		}
		if _, ok := dvs.entries[key]; ok {
			consumed[key] = true
		}
	}
	return consumed, nil
}

// consumedVector: a delete entry is a vector whose data file is consumed.
func consumedVector(df iceberg.DataFile, consumed map[string]bool, bucketName, dataPath string) (bool, error) {
	if df.ContentType() != iceberg.EntryContentPosDeletes || !isPuffin(df) {
		return false, nil
	}
	ref := df.ReferencedDataFile()
	if ref == nil || *ref == "" {
		return false, nil
	}
	key, err := normalizeIcebergPath(*ref, bucketName, dataPath)
	if err != nil {
		return false, err
	}
	return consumed[key], nil
}

// rewriteDeleteManifestsWithout writes, for each delete manifest holding a
// consumed vector, a new manifest where that vector is DELETED and every other
// entry EXISTING; a manifest without one is kept as it is. It returns the
// snapshot's delete manifests and the names it wrote (for cleanup on failure).
func rewriteDeleteManifestsWithout(
	ctx context.Context,
	filerClient filer_pb.SeaweedFilerClient,
	bucketName, dataPath, metaDir string,
	deleteManifests []iceberg.ManifestFile,
	consumed map[string]bool,
	version int,
	specs map[int]iceberg.PartitionSpec,
	schema *iceberg.Schema,
	newSnapID int64,
	suffix string,
	summary *snapshotSummary,
) ([]iceberg.ManifestFile, []string, error) {
	var out []iceberg.ManifestFile
	var written []string
	for i, mf := range deleteManifests {
		data, err := loadFileByIcebergPath(ctx, filerClient, bucketName, dataPath, mf.FilePath())
		if err != nil {
			return nil, written, fmt.Errorf("read delete manifest %s: %w", mf.FilePath(), err)
		}
		entries, err := s3tables.ReadManifest(mf, data, true, specs, schema)
		if err != nil {
			return nil, written, fmt.Errorf("parse delete manifest %s: %w", mf.FilePath(), err)
		}
		hit := false
		gone := make([]bool, len(entries))
		for i, entry := range entries {
			if gone[i], err = consumedVector(entry.DataFile(), consumed, bucketName, dataPath); err != nil {
				return nil, written, err
			}
			hit = hit || gone[i]
		}
		if !hit {
			out = append(out, mf)
			continue
		}
		spec, ok := specs[int(mf.PartitionSpecID())]
		if !ok {
			return nil, written, fmt.Errorf("partition spec %d of %s not in table metadata", mf.PartitionSpecID(), mf.FilePath())
		}
		rewritten := make([]iceberg.ManifestEntry, 0, len(entries))
		for i, entry := range entries {
			df := entry.DataFile()
			if gone[i] {
				summary.removeFile(df)
				rewritten = append(rewritten, iceberg.NewManifestEntry(iceberg.EntryStatusDELETED, &newSnapID,
					manifestEntrySeqNum(entry), manifestEntryFileSeqNum(entry), df))
				continue
			}
			snap := entry.SnapshotID()
			rewritten = append(rewritten, iceberg.NewManifestEntry(iceberg.EntryStatusEXISTING, &snap,
				manifestEntrySeqNum(entry), manifestEntryFileSeqNum(entry), df))
		}
		name := fmt.Sprintf("compact-%d-%s-deletes%d.avro", newSnapID, suffix, i)
		newMf, body, err := writeManifestWithContent(absoluteIcebergPath(bucketName, dataPath, "metadata", name),
			version, spec, schema, newSnapID, rewritten, iceberg.ManifestContentDeletes)
		if err != nil {
			return nil, written, fmt.Errorf("write delete manifest: %w", err)
		}
		if err := saveFilerFile(ctx, filerClient, metaDir, name, body); err != nil {
			return nil, written, fmt.Errorf("save delete manifest: %w", err)
		}
		written = append(written, name)
		out = append(out, newMf)
	}
	return out, written, nil
}
