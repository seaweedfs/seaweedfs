package iceberg

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"maps"
	"math"
	"os"
	"path"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/parquet-go/parquet-go"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/stats"
)

// Spatial tiers: compaction of a spatial table past the target file size.
//
// The bins never touch a file at the target size, and each of their outputs covers what its inputs covered. With
// appends scattered over the whole area, every target size appended leaves one more file that every area query opens.
// So files that overlap are sorted together again, into files of the target size that no longer do, where it pays:
//
//   - at least spatialTierMinFiles files overlap at one point of the Hilbert curve. One much smaller than the target size
//     counts for its share only: else every small append would be the last file it takes to rewrite some old part of the
//     table, one after the other for as long as data arrives. Among small files alone each counts, for no old part is
//     rewritten for them, and the bins may never gather enough of them;
//   - the files a lookup is spared, over the share of the table that is rewritten, is at least spatialTierMinGain.
//
// The second rule makes the tiers by itself: young files are small and wide, so merging them pays at once; the large
// old part of a table is rewritten only when enough has piled up on top of it.
//
// A file is planned by its range of Hilbert keys, not by its box: neighbouring pieces of a sorted table have boxes that
// overlap and ranges that do not. The files a spatial merge writes carry their range in their name. For any other file
// it is estimated from the boxes of its row groups (keyRangeSource). The range only decides what is rewritten, never what
// a reader skips, so a wrong one costs a rewrite and nothing else; the merge gives the file an exact one.

const (
	spatialTierMinFiles = 6
	spatialTierMinGain  = 4.0
	// the most one run rewrites, or spatialTierMinFiles + 2 files of the target size if that is more
	spatialTierMaxInputBytes = 1 << 30
	// footers read for one plan; past it the rest waits for the next pass
	maxFooterReadsPerPlan = 200
	// and what they fetch: a file that is only in the remote store comes whole, any other by the chunks the footer is in
	maxFooterFileBytesPerPlan, footerReadBytes = 2 << 30, 8 << 20
	// files whose footer is remembered per table (each about 80 bytes of the table's catalog entry)
	maxRememberedFiles = 1000
	// A partition whose tier merge failed is left alone this long, so that one that can only fail does not read and sort
	// its files again at every detection; one that lost its commit, or found no room to work, a shorter time.
	tierHoldAfterFailure, tierHoldAfterConflict = 24 * time.Hour, 6 * time.Hour
	// The admin ends a job at its time limit the way it stops a worker, by cancelling it. A merge cancelled after this
	// long counts as one that is too slow, and waits; many times what the largest takes (88 s for 900 MB was measured).
	// One cancelled sooner is taken for a worker that stopped, the first times in a row.
	tierSlowMerge, maxTierStops = 15 * time.Minute, 2
	// a file whose footer could not be read is tried again after this
	footerRetryAfter = 6 * time.Hour
	// free disk a tier merge wants, times its input: the sorted runs, their merge and the input itself (3 were measured)
	tierDiskFactor = 4
	// a projected grid spans at most ±2^26 (67,108,864) units: more than the earth in metres or in feet
	maxGridExponent, minGridExponent = 26, -30

	// extendedKeyCompactionKeyRanges is where a table's catalog entry keeps tierMemory. Not in the planning index, which
	// every commit through the catalog drops.
	extendedKeyCompactionKeyRanges = s3tables.ExtendedKeyCompactionKeyRanges
)

// spatialTiers are the limits of the tier merges of a spatial plan.
type spatialTiers struct {
	minFiles      int
	minGain       float64
	maxInputBytes int64
	// wholeFile is the size from which a file (or what one merge wrote of the set) counts as one of minFiles
	wholeFile int64
	// smallFile is the size under which a file belongs to the bins (smallFileLimit)
	smallFile int64
}

func resolveSpatialTiers(config Config) *spatialTiers {
	// A run that cannot hold minFiles files of the target size would never find a set.
	target := max(config.TargetFileSizeBytes, 1)
	t := &spatialTiers{minFiles: spatialTierMinFiles, minGain: spatialTierMinGain,
		maxInputBytes: max(spatialTierMaxInputBytes, min(target, math.MaxInt64/(spatialTierMinFiles+2))*(spatialTierMinFiles+2))}
	if config.SortMaxInputBytes > 0 {
		t.maxInputBytes = min(t.maxInputBytes, config.SortMaxInputBytes)
		target = min(target, config.SortMaxInputBytes)
	}
	t.wholeFile, t.smallFile = max(target/2, 1), target/3*2
	return t
}

// spatialGrid is the box the Hilbert curve is laid over, the same for every run on the table, so that the keys of files
// written by different runs compare. label names it in file names.
type spatialGrid struct {
	label string
	box   geoBox4
}

// tierGrid is the globe for a lon/lat column. For a projected one it is the square of ±2^k around the origin with the
// smallest k that holds every file's bounds: it needs no memory, and it changes only when the table doubles its reach.
// Nil when no file has bounds.
func tierGrid(plan *spatialPlan, entries []iceberg.ManifestEntry) *spatialGrid {
	if plan.geographic {
		return &spatialGrid{"ll", geoBox4{-180, -90, 180, 90}}
	}
	reach, has := 0.0, false
	for _, e := range entries {
		if b, ok := entryGeoBox(e, plan.fieldID); ok {
			reach, has = max(reach, math.Abs(b.xmin), math.Abs(b.ymin), math.Abs(b.xmax), math.Abs(b.ymax)), true
		}
	}
	if !has {
		return nil
	}
	_, k := math.Frexp(reach) // reach < 2^k
	k = min(max(k, minGridExponent), maxGridExponent)
	side := math.Ldexp(1, k)
	return &spatialGrid{strings.Replace(fmt.Sprintf("p%d", k), "-", "m", 1), geoBox4{-side, -side, side, side}}
}

// layGrid fixes a spatial plan's grid for the table. Without one no tier merge can run, so the bins must not leave files
// to them.
func (p *compactionRewritePlan) layGrid(entries []iceberg.ManifestEntry) {
	if p.tiers() == nil {
		return
	}
	if p.spatial.grid = tierGrid(p.spatial, entries); p.spatial.grid == nil {
		p.spatial.tiers = nil
	}
}

func (p *compactionRewritePlan) tiers() *spatialTiers {
	if p == nil || p.strategy != rewriteStrategySpatial || p.spatial == nil {
		return nil
	}
	return p.spatial.tiers
}

// ------------------------------------------------------------------------------------------------ key ranges

// keyRange is the Hilbert keys a file's rows span, both ends included. lo is spatialKeyNone when no row has a key.
type keyRange struct {
	lo, hi int64
	// merge names the merge that wrote the file: its outputs are already sorted against each other
	merge string
	// schema is the file's schemaFingerprint: a merge takes files of one schema
	schema uint32
	// estimated from the file's bounds, and schema not known: to be refined before the file is rewritten for it
	rough bool
}

// spatial-v1-<grid>-<first key>-<last key>-<schema>-<merge>-<part>.parquet
var spatialFileName = regexp.MustCompile(`^spatial-v1-(ll|pm?\d+)-([0-9a-f]{16})-([0-9a-f]{16})-([0-9a-f]{8})-(\d+-[0-9a-f]+-\d+)-\d+\.parquet$`)

func formatSpatialFileName(grid *spatialGrid, r keyRange, part int) string {
	return fmt.Sprintf("spatial-v1-%s-%016x-%016x-%08x-%s-%d.parquet", grid.label, uint64(r.lo), uint64(r.hi), r.schema, r.merge, part)
}

// schemaFingerprint tells apart the schemas a merge refuses to mix (lineageLayout.mapperFor): the columns' names, field
// ids, types and nesting in their order, without the lineage columns, which it maps. It may tell apart two that the merge
// would take (a file without field ids and one with them), never the reverse.
func schemaFingerprint(schema *parquet.Schema) uint32 {
	h := fnv.New32a()
	var walk func(fields []parquet.Field)
	walk = func(fields []parquet.Field) {
		for _, f := range fields {
			fmt.Fprintf(h, "(%q %d %t %t ", f.Name(), f.ID(), f.Optional(), f.Repeated())
			// not the type's own text: a plain INT64 is written back as INT(64,true), which the merge takes for the same
			if logical := f.Type().LogicalType(); logical != nil {
				fmt.Fprint(h, logical.String())
			}
			if f.Leaf() {
				fmt.Fprintf(h, "%d/%d", f.Type().Kind(), f.Type().Length())
			} else {
				walk(f.Fields())
			}
			fmt.Fprint(h, ")")
		}
	}
	walk(slices.DeleteFunc(slices.Clone(schema.Fields()), func(f parquet.Field) bool {
		kind, err := lineageKind(f)
		return err == nil && kind != 0
	}))
	return h.Sum32()
}

// parseSpatialFileName is the key range in the name of a file a spatial merge wrote on this grid.
func parseSpatialFileName(filePath string, grid *spatialGrid) (keyRange, bool) {
	m := spatialFileName.FindStringSubmatch(path.Base(filePath))
	if m == nil || m[1] != grid.label {
		return keyRange{}, false
	}
	lo, err1 := strconv.ParseInt(m[2], 16, 64)
	hi, err2 := strconv.ParseInt(m[3], 16, 64)
	schema, err3 := strconv.ParseUint(m[4], 16, 32)
	if err1 != nil || err2 != nil || err3 != nil || lo > hi {
		return keyRange{}, false
	}
	return keyRange{lo: lo, hi: hi, merge: m[5], schema: uint32(schema)}, true
}

// boxKeyRange is the smallest and the largest key of the grid cells a box covers. At every scale the quadrants of a
// cell are consecutive stretches of the curve, so the first (last) one the box touches holds the smallest (largest) key.
func boxKeyRange(grid *spatialGrid, b geoBox4) (lo, hi int64) {
	x0, x1 := gridCell(b.xmin, grid.box.xmin, grid.box.xmax), gridCell(b.xmax, grid.box.xmin, grid.box.xmax)
	y0, y1 := gridCell(b.ymin, grid.box.ymin, grid.box.ymax), gridCell(b.ymax, grid.box.ymin, grid.box.ymax)
	end := func(last bool) int64 {
		var cx, cy uint64
		for s := uint64(1) << (hilbertOrder - 1); s > 0; s >>= 1 {
			var bx, by, best uint64
			found := false
			for q := uint64(0); q < 4; q++ {
				qx, qy := cx+(q&1)*s, cy+(q>>1)*s
				if qx > x1 || qx+s-1 < x0 || qy > y1 || qy+s-1 < y0 {
					continue
				}
				if at := hilbertIndex(hilbertOrder, qx, qy) / (s * s); !found || (at < best) != last {
					bx, by, best, found = qx, qy, at, true
				}
			}
			cx, cy = bx, by
		}
		return int64(hilbertIndex(hilbertOrder, cx, cy))
	}
	return end(false), end(true)
}

// keyRangeSource gives the key range and the schema of a table's files: from the name of the files a spatial merge wrote;
// for others the rough range of the bounds in the manifest until refine reads the footer. What a footer said, and the
// partitions whose merge failed, are remembered on the table's catalog entry.
type keyRangeSource struct {
	client                          filer_pb.SeaweedFilerClient
	bucketName, tablePath, dataPath string
	live                            []iceberg.ManifestEntry
	registration                    *time.Time

	remembered tierMemory
	loaded     bool
	// what this run adds to the entry and takes from it: another run may write it in between
	added     map[string][3]int64
	forgotten map[string]bool
	held      map[string]int64
	stops     map[string]int
	next      string
	refused   func(compactionBin) error // why the merge would refuse a partition, nil for those it takes
	replan    bool                      // detection's cached answer is wrong: take it out
	reads     int
	readBytes int64
	spent     bool      // the plan has read as many footers as it may
	created   time.Time // of the table record the memory was read from
	// recheck is when a plan of the same files may come out different; the zero time for never
	recheck time.Time
}

// tierMemory is what the catalog entry keeps between runs. Files are named by a hash of their path.
type tierMemory struct {
	Grid string `json:"grid"`
	// Files: first key, last key and schema; for one whose footer could not be read spatialKeyNone and when to try again
	Files map[string][3]int64 `json:"files,omitempty"`
	// Held: partitions left alone until a time (unix ms) after a failed merge
	Held map[string]int64 `json:"held,omitempty"`
	// Stops: how many merges of a partition in a row were cancelled early
	Stops map[string]int `json:"stops,omitempty"`
	// Next is the partition a plan starts at: the last one ran out of footers there and found nothing
	Next string `json:"next,omitempty"`
	// Created is of the table record this is about: a table made later under its name starts anew
	Created time.Time `json:"created"`
}

func recordCreatedAt(entry *filer_pb.Entry) time.Time {
	var record struct {
		CreatedAt time.Time `json:"createdAt"`
	}
	_ = json.Unmarshal(entry.GetExtended()[s3tables.ExtendedKeyMetadata], &record)
	return record.CreatedAt
}

// newKeyRangeSource: live is every data file of the table, planned or not, and registration the CreatedAt of the record
// they were read from (nil: of the one there is).
func newKeyRangeSource(client filer_pb.SeaweedFilerClient, bucketName, tablePath, dataPath string, live []iceberg.ManifestEntry, registration *time.Time) *keyRangeSource {
	return &keyRangeSource{registration: registration, client: client, bucketName: bucketName, tablePath: tablePath, dataPath: dataPath, live: live,
		added: map[string][3]int64{}, forgotten: map[string]bool{}, held: map[string]int64{}, stops: map[string]int{}}
}

func (s *keyRangeSource) recheckAt(t time.Time) {
	if !t.IsZero() && (s.recheck.IsZero() || t.Before(s.recheck)) {
		s.recheck = t
	}
}

func shortHash(v string) string {
	h := fnv.New64a()
	h.Write([]byte(v))
	return strconv.FormatUint(h.Sum64(), 36)
}

func (s *keyRangeSource) key(df iceberg.DataFile) string {
	key, err := normalizeIcebergPath(df.FilePath(), s.bucketName, s.dataPath)
	if err != nil {
		key = df.FilePath()
	}
	return shortHash(key)
}

func parseTierMemory(entry *filer_pb.Entry) (m tierMemory) {
	raw := entry.GetExtended()[extendedKeyCompactionKeyRanges]
	if len(raw) > 0 && (json.Unmarshal(raw, &m) != nil || !m.Created.Equal(recordCreatedAt(entry))) {
		return tierMemory{}
	}
	return m
}

// load reads the memory, without what is over: files that left the table, holds that ended.
func (s *keyRangeSource) load(ctx context.Context, grid *spatialGrid, now time.Time) {
	if s.loaded {
		return
	}
	s.loaded = true
	var kept tierMemory
	entry, err := filer_pb.LookupEntry(ctx, s.client, &filer_pb.LookupDirectoryEntryRequest{
		Directory: path.Join(s3tables.TablesPath, s.bucketName, path.Dir(s.tablePath)), Name: path.Base(s.tablePath)})
	if err == nil && entry != nil {
		s.created = recordCreatedAt(entry.Entry)
		if s.registration == nil || s.registration.Equal(s.created) {
			kept = parseTierMemory(entry.Entry)
		} else {
			s.created = *s.registration // another table took its place: save refuses
		}
	}
	s.remembered = tierMemory{Grid: grid.label, Files: map[string][3]int64{}, Held: map[string]int64{}, Stops: kept.Stops, Next: kept.Next}
	if kept.Grid == grid.label && len(kept.Files) > 0 {
		for _, e := range s.live {
			key := s.key(e.DataFile())
			if v, ok := kept.Files[key]; ok && (v[0] != spatialKeyNone || now.UnixMilli() < v[1]) {
				s.remembered.Files[key] = v
			}
		}
		for key := range kept.Files {
			if _, ok := s.remembered.Files[key]; !ok {
				s.forgotten[key] = true
			}
		}
	}
	for group, until := range kept.Held {
		if now.UnixMilli() < until {
			s.remembered.Held[group] = until
		}
	}
}

// hold leaves a bin's partition alone for a while, or for as long as it already is.
func (s *keyRangeSource) hold(bin compactionBin, d time.Duration) {
	group := shortHash(tierGroupKey(bin.SpecID, bin.PartitionKey))
	s.held[group] = max(s.held[group], time.Now().Add(d).UnixMilli())
}

// stopped notes a merge that was cancelled early. A worker being stopped does that, and the partition need not wait for it;
// again and again it is a time limit too short for the merge.
func (s *keyRangeSource) stopped(bin compactionBin) {
	group := shortHash(tierGroupKey(bin.SpecID, bin.PartitionKey))
	if s.stops[group] = s.remembered.Stops[group] + 1; s.stops[group] >= maxTierStops {
		s.stops[group] = 0
		s.hold(bin, tierHoldAfterConflict)
	}
}

// finished forgets the merges of a bin's partition that were cancelled.
func (s *keyRangeSource) finished(bin compactionBin) {
	if group := shortHash(tierGroupKey(bin.SpecID, bin.PartitionKey)); s.remembered.Stops[group] > 0 {
		s.stops[group] = 0
	}
}

// of is the key range of a data file; false when nothing says where its rows are.
func (s *keyRangeSource) of(plan *spatialPlan, entry iceberg.ManifestEntry) (keyRange, bool) {
	filePath := entry.DataFile().FilePath()
	if r, ok := parseSpatialFileName(filePath, plan.grid); ok {
		return r, r.lo != spatialKeyNone
	}
	if r, ok := s.remembered.Files[s.key(entry.DataFile())]; ok {
		if r[0] == spatialKeyNone {
			s.recheckAt(time.UnixMilli(r[1]))
			return keyRange{}, false
		}
		return keyRange{lo: r[0], hi: r[1], schema: uint32(r[2]), merge: filePath}, true
	}
	b, ok := entryGeoBox(entry, plan.fieldID)
	if !ok {
		return keyRange{}, false
	}
	lo, hi := boxKeyRange(plan.grid, b)
	return keyRange{lo: lo, hi: hi, merge: filePath, rough: true}, true
}

// refine reads the footer of a file whose range is rough and remembers what it says, while there is room to. False when
// the file is to be left out of this plan: the read failed, or the plan has read enough (spent).
func (s *keyRangeSource) refine(ctx context.Context, plan *spatialPlan, entry iceberg.ManifestEntry, rough keyRange) (keyRange, bool) {
	full := len(s.remembered.Files) >= maxRememberedFiles
	size := min(entry.DataFile().FileSizeBytes(), footerReadBytes)
	if stored, _, err := lookupResolvedEntry(ctx, s.client, s.bucketName, s.dataPath, entry.DataFile().FilePath()); err == nil && isRemoteOnly(stored) {
		size = entry.DataFile().FileSizeBytes()
	}
	if s.spent || s.reads >= maxFooterReadsPerPlan || s.reads > 0 && s.readBytes+size > maxFooterFileBytesPerPlan {
		s.spent = true
		if full {
			glog.V(1).Infof("iceberg compact: %s/%s: %d footers are remembered, the most there may be: files past this plan's reads wait", s.bucketName, s.tablePath, maxRememberedFiles)
		}
		if full || len(s.added) == 0 { // the next pass would read the same files again
			s.recheckAt(time.Now().Add(footerRetryAfter))
		} else {
			s.recheckAt(time.Now()) // the next pass reads on from here
		}
		return keyRange{}, false
	}
	s.reads++
	s.readBytes += size
	refined := rough
	refined.rough = false
	err := withParquetFooter(ctx, s.client, s.bucketName, s.dataPath, entry.DataFile().FilePath(), func(f *parquet.File) error {
		refined.schema = schemaFingerprint(f.Schema())
		if lo, hi, ok := footerKeyRange(f, plan); ok {
			refined.lo, refined.hi = lo, hi
		}
		return nil
	})
	if err != nil {
		glog.V(1).Infof("iceberg compact: key range of %s: %v", entry.DataFile().FilePath(), err)
		retry := time.Now().Add(footerRetryAfter)
		s.recheckAt(retry)
		s.readBytes -= size // files that cannot be read must not keep the others from being
		if ctx.Err() == nil {
			s.replan = true // the cached answer may rest on this footer
			if !full {
				s.remember(entry, [3]int64{spatialKeyNone, retry.UnixMilli()})
			}
		}
		return keyRange{}, false
	}
	if full {
		return refined, true
	}
	s.remember(entry, [3]int64{refined.lo, refined.hi, int64(refined.schema)})
	return refined, true
}

func (s *keyRangeSource) remember(entry iceberg.ManifestEntry, facts [3]int64) {
	key := s.key(entry.DataFile())
	s.remembered.Files[key], s.added[key] = facts, facts
}

// footerKeyRange is the key range of the file's row groups' boxes, less the tenth of the rows at either end: in a sorted
// file the few row groups that lie across a main line of the curve have boxes that span most of it. False when the
// footer has no usable box.
func footerKeyRange(f *parquet.File, plan *spatialPlan) (lo, hi int64, ok bool) {
	column := geometryLeafIndex(f.Schema(), plan.fieldID, plan.column)
	if column < 0 {
		return 0, 0, false
	}
	type end struct{ key, rows int64 }
	var los, his []end
	var total int64
	for _, rg := range f.Metadata().RowGroups {
		if column >= len(rg.Columns) || rg.NumRows <= 0 {
			continue
		}
		var bounds geometryBounds
		// null_count is not needed: a group of nulls has no geospatial statistics either
		bounds.add(rg.Columns[column].MetaData.GeospatialStatistics, rg.NumRows, 0)
		if bounds.invalid || !bounds.seen {
			continue
		}
		l, h := boxKeyRange(plan.grid, geoBox4{bounds.xmin, bounds.ymin, bounds.xmax, bounds.ymax})
		los, his, total = append(los, end{l, rg.NumRows}), append(his, end{h, rg.NumRows}), total+rg.NumRows
	}
	if total == 0 {
		return 0, 0, false
	}
	byKey := func(a, b end) int { return cmp.Compare(a.key, b.key) }
	slices.SortFunc(los, byKey)
	slices.SortFunc(his, byKey)
	quantile := func(ends []end, share float64) int64 {
		var seen int64
		for _, e := range ends {
			if seen += e.rows; float64(seen) > share*float64(total) {
				return e.key
			}
		}
		return ends[len(ends)-1].key
	}
	return quantile(los, 0.1), quantile(his, 0.9), true
}

// save adds what this run learnt to the table's entry, also when the run was cut short. A hold takes the cached answer of
// detection with it (planning_index.go): the merge that failed made no snapshot, so that would stay "eligible".
func (s *keyRangeSource) save(ctx context.Context) {
	if len(s.added) == 0 && len(s.held) == 0 && len(s.stops) == 0 && s.next == "" && !s.replan {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	err := s3tables.MutateCatalogEntry(ctx, s.client, path.Join(s3tables.TablesPath, s.bucketName, s.tablePath), nil, func(entry *filer_pb.Entry) error {
		if err := requireUnclaimedRecord(entry, ""); err != nil {
			return err
		}
		if len(entry.Extended[s3tables.ExtendedKeyMetadata]) == 0 || !recordCreatedAt(entry).Equal(s.created) {
			return fmt.Errorf("%w: another table took its place", errStalePlan)
		}
		current := parseTierMemory(entry)
		merged := tierMemory{Grid: s.remembered.Grid, Files: map[string][3]int64{}, Held: map[string]int64{}, Stops: map[string]int{}, Next: cmp.Or(s.next, current.Next), Created: s.created}
		if current.Grid == merged.Grid {
			for key, facts := range current.Files {
				if !s.forgotten[key] {
					merged.Files[key] = facts
				}
			}
		}
		maps.Copy(merged.Files, s.added)
		for _, held := range []map[string]int64{current.Held, s.held} {
			for group, until := range held {
				if until > time.Now().UnixMilli() {
					merged.Held[group] = max(merged.Held[group], until)
				}
			}
		}
		for _, stops := range []map[string]int{current.Stops, s.stops} {
			maps.Copy(merged.Stops, stops)
		}
		maps.DeleteFunc(merged.Stops, func(_ string, n int) bool { return n == 0 })
		data, err := json.Marshal(merged)
		if err != nil {
			return err
		}
		if len(s.held) > 0 || s.replan {
			if err := dropCachedCompactionPlan(entry); err != nil {
				return err
			}
		}
		entry.Extended[extendedKeyCompactionKeyRanges] = data
		return nil
	})
	if err != nil {
		// advisory: the next plan reads the footers again
		glog.V(0).Infof("iceberg compact: remember the tier plan of %s/%s: %v", s.bucketName, s.tablePath, err)
	}
}

// ------------------------------------------------------------------------------------------------ planning

// tierFile is one file as the tier planner sees it.
type tierFile struct {
	bytes  int64
	keys   keyRange
	lo, hi float64 // the range in plan units, hi excluded
	mass   float64 // bytes of the table within the range
}

// planUnits drops the low bits of a key: what is left, and one more, is exact in a float64.
const planUnits = 11

// pickTierSet is the set of files whose merge pays best, by index, and its gain; nil when none pays.
//
// The table's bytes within a key range (its mass) are what its files hold there, each spread evenly over its own range.
// A lookup opens a file about as often as the file's range holds what is looked up: mass(range) / table. So merging a set
// spares a lookup (sum of the mass within each file's range - the mass within the set's) / table files, and rewrites
// bytes(set) / table of it. The gain is the first over the second; the table's size cancels out.
func pickTierSet(ctx context.Context, files []tierFile, tiers *spatialTiers) ([]int, float64) {
	if len(files) < tiers.minFiles {
		return nil, 0
	}
	points := make([]float64, 0, 2*len(files))
	starts, ends := make([]int, len(files)), make([]int, len(files))
	for i := range files {
		f := &files[i]
		f.lo, f.hi = float64(f.keys.lo>>planUnits), float64(f.keys.hi>>planUnits+1)
		points = append(points, f.lo, f.hi)
		starts[i], ends[i] = i, i
	}
	slices.Sort(points)
	points = slices.Compact(points)
	slices.SortFunc(starts, func(a, b int) int { return cmp.Compare(files[a].lo, files[b].lo) })
	slices.SortFunc(ends, func(a, b int) int { return cmp.Compare(files[a].hi, files[b].hi) })
	// sweep passes the points in order: the files that end at one leave, those that start there enter.
	sweep := func(leave, enter func(file int), at func(point int)) {
		s, e := 0, 0
		for p, x := range points {
			for ; e < len(ends) && files[ends[e]].hi == x; e++ {
				leave(ends[e])
			}
			for ; s < len(starts) && files[starts[s]].lo == x; s++ {
				enter(starts[s])
			}
			at(p)
		}
	}
	below := make([]float64, len(points)) // bytes of the table before each point
	rates := make(rateSum, 2*len(files))
	sweep(func(i int) { rates.set(i, 0) },
		func(i int) { rates.set(i, float64(files[i].bytes)/(files[i].hi-files[i].lo)) },
		func(p int) {
			if p+1 < len(points) {
				below[p+1] = below[p] + rates[1]*(points[p+1]-points[p])
			}
		})
	first, last := make([]int, len(files)), make([]int, len(files)) // the points a file starts and ends at
	mergeOf, ids := make([]int, len(files)), map[string]int{}
	widest, densest := make([]int, len(files)), make([]int, len(files))
	for i := range files {
		f := &files[i]
		first[i], _ = slices.BinarySearch(points, f.lo)
		last[i], _ = slices.BinarySearch(points, f.hi)
		f.mass, widest[i], densest[i] = below[last[i]]-below[first[i]], i, i
		if _, ok := ids[f.keys.merge]; !ok {
			ids[f.keys.merge] = len(ids)
		}
		mergeOf[i] = ids[f.keys.merge]
	}
	// Two orders to fill a run in: the files most lookups open first, and those that cost least for it first. The second
	// is for a large file under many small ones, which alone would take up the run.
	sort.SliceStable(widest, func(i, j int) bool { return files[widest[i]].mass > files[widest[j]].mass })
	sort.SliceStable(densest, func(i, j int) bool {
		a, b := files[densest[i]], files[densest[j]]
		return a.mass*float64(b.bytes) > b.mass*float64(a.bytes)
	})

	smallest := int64(math.MaxInt64)
	for _, f := range files {
		smallest = min(smallest, f.bytes)
	}

	// The files over the stretch the sweep is at, in either order, by rank. Every stretch is tried: files may overlap most
	// where none of them has its middle.
	orders := [][]int{widest, densest}
	ranks, over := make([][]int, len(orders)), make([][]int, len(orders))
	looked := make([]int, len(orders)) // how many of over the last run was chosen from: it is the same while they are
	for o, order := range orders {
		ranks[o] = make([]int, len(files))
		for rank, i := range order {
			ranks[o][i] = rank
		}
	}
	merges := make([]int64, len(ids)) // bytes by merge: two outputs of one merge do not come apart by sorting them again
	set := make([]int, 0, len(files))
	enough := int64(tiers.minFiles) * tiers.wholeFile
	overlap := int64(0) // what the files over the stretch count for, at most
	var best []int
	bestGain := 0.0
	sweep(func(i int) {
		overlap -= min(files[i].bytes, tiers.wholeFile)
		for o := range orders {
			at, _ := slices.BinarySearch(over[o], ranks[o][i])
			over[o] = slices.Delete(over[o], at, at+1)
			if at < looked[o] {
				looked[o] = 0
			}
		}
	}, func(i int) {
		overlap += min(files[i].bytes, tiers.wholeFile)
		for o := range orders {
			at, _ := slices.BinarySearch(over[o], ranks[o][i])
			over[o] = slices.Insert(over[o], at, ranks[o][i])
			if at <= looked[o] {
				looked[o] = 0
			}
		}
	}, func(int) {
		if overlap < enough || ctx.Err() != nil {
			return
		}
		for o, order := range orders {
			if looked[o] > 0 {
				continue
			}
			set, pays := set[:0], 0
			count := int64(0) // of files, in bytes of wholeFile each
			var bytes int64
			sum, lo, hi := 0.0, len(points), 0
			for _, rank := range over[o] {
				if bytes+smallest > tiers.maxInputBytes {
					break
				}
				looked[o]++
				i := order[rank]
				g := &files[i]
				if bytes+g.bytes > tiers.maxInputBytes {
					continue
				}
				set, bytes, sum, lo, hi = append(set, i), bytes+g.bytes, sum+g.mass, min(lo, first[i]), max(hi, last[i])
				before := merges[mergeOf[i]]
				merges[mergeOf[i]] = before + g.bytes
				count += min(before+g.bytes, tiers.wholeFile) - min(before, tiers.wholeFile)
				if count < enough {
					continue
				}
				if gain := (sum - below[hi] + below[lo]) / float64(max(bytes, 1)); gain >= tiers.minGain && gain > bestGain {
					pays, bestGain = len(set), gain
				}
			}
			if pays > 0 {
				best = slices.Clone(set[:pays])
			}
			for _, i := range set {
				merges[mergeOf[i]] = 0
			}
		}
	})
	if ctx.Err() != nil {
		return nil, 0
	}
	return best, bestGain
}

// rateSum is a sum of terms that come and go, at [1], over a tree of partial sums. Taken off a running sum, the rate of a
// file with a short range would leave a rounding error that is many files over a long one.
type rateSum []float64

func (s rateSum) set(i int, v float64) {
	i += len(s) / 2
	for s[i] = v; i > 1; i /= 2 {
		s[i/2] = s[i] + s[i^1]
	}
}

// pickTierSetOfAnySize is pickTierSet, and when that finds nothing, the best set among the small files alone.
func pickTierSetOfAnySize(ctx context.Context, files []tierFile, tiers *spatialTiers) ([]int, float64) {
	set, gain := pickTierSet(ctx, files, tiers)
	if set != nil {
		return set, gain
	}
	var small []tierFile
	var at []int
	for i, f := range files {
		if f.bytes < tiers.smallFile {
			small, at = append(small, f), append(at, i)
		}
	}
	each := *tiers
	each.wholeFile = 1
	set, gain = pickTierSet(ctx, small, &each)
	for i := range set {
		set[i] = at[set[i]]
	}
	return set, gain
}

// pickTierSetOfOneSchema is the best set among the files of one schema; a file whose footer was not read yet may be of
// any.
func pickTierSetOfOneSchema(ctx context.Context, files []tierFile, tiers *spatialTiers) (best []int, bestGain float64) {
	schemas := map[uint32]bool{}
	for _, f := range files {
		if !f.keys.rough {
			schemas[f.keys.schema] = true
		}
	}
	if len(schemas) <= 1 {
		return pickTierSetOfAnySize(ctx, files, tiers)
	}
	for _, schema := range slices.Sorted(maps.Keys(schemas)) {
		var some []tierFile
		var at []int
		for i, f := range files {
			if f.keys.rough || f.keys.schema == schema {
				some, at = append(some, f), append(at, i)
			}
		}
		if set, gain := pickTierSetOfAnySize(ctx, some, tiers); gain > bestGain {
			best, bestGain = nil, gain
			for _, i := range set {
				best = append(best, at[i])
			}
		}
	}
	return best, bestGain
}

func tierGroupKey(specID int32, partition string) string {
	return fmt.Sprintf("spec%d\x00%s", specID, partition)
}

// planTierBins is one run of tier merges: in each partition the set of files that pays best, the best partitions first,
// up to maxInputBytes in all. Files nothing places are left alone, and so are open time partitions and those whose last
// merge failed, before they take any of the run. source.recheck says when to plan again without a new snapshot.
func planTierBins(ctx context.Context, entries []iceberg.ManifestEntry, plan *compactionRewritePlan, specs map[int]iceberg.PartitionSpec, config Config, source *keyRangeSource) []compactionBin {
	tiers := plan.tiers()
	if tiers == nil || plan.spatial.grid == nil {
		return nil
	}
	now := time.Now()
	source.load(ctx, plan.spatial.grid, now)
	byKey := map[string]int{}
	var groups []compactionBin
	for _, entry := range entries {
		df := entry.DataFile()
		if !strings.EqualFold(string(df.FileFormat()), string(iceberg.ParquetFile)) {
			continue
		}
		partition := partitionKey(df.Partition())
		key := tierGroupKey(df.SpecID(), partition)
		i, ok := byKey[key]
		if !ok {
			i = len(groups)
			byKey[key] = i
			groups = append(groups, compactionBin{PartitionKey: partition, Partition: df.Partition(), SpecID: df.SpecID(), Tier: true})
		}
		groups[i].Entries = append(groups[i].Entries, entry)
	}
	groups = slices.DeleteFunc(groups, func(g compactionBin) bool { return len(g.Entries) < tiers.minFiles })
	groups, release := holdOpenTimePartitions(groups, specs, plan, config, now)
	source.recheckAt(release)
	groups = slices.DeleteFunc(groups, func(g compactionBin) bool {
		if source.refused != nil && source.refused(g) != nil {
			return true
		}
		until, held := source.remembered.Held[shortHash(tierGroupKey(g.SpecID, g.PartitionKey))]
		if held {
			source.recheckAt(time.UnixMilli(until))
		}
		return held
	})
	sort.Slice(groups, func(i, j int) bool {
		return tierGroupKey(groups[i].SpecID, groups[i].PartitionKey) < tierGroupKey(groups[j].SpecID, groups[j].PartitionKey)
	})

	// With the memory full a plan reads what the last one read: it starts where that ended, or no plan gets past it.
	groupHash := func(i int) string { return shortHash(tierGroupKey(groups[i].SpecID, groups[i].PartitionKey)) }
	for i := range groups {
		if groupHash(i) == source.remembered.Next {
			groups = slices.Concat(groups[i:], groups[:i])
			break
		}
	}

	type found struct {
		bin  compactionBin
		gain float64
	}
	var sets []found
	ranOut := ""
	for g, group := range groups {
		spent := source.spent
		var files []tierFile
		var placed []iceberg.ManifestEntry
		for _, entry := range group.Entries {
			if r, ok := source.of(plan.spatial, entry); ok {
				files, placed = append(files, tierFile{bytes: entry.DataFile().FileSizeBytes(), keys: r}), append(placed, entry)
			}
		}
		// A set with a rough file is a candidate only: read those files' footers and plan again.
		for ctx.Err() == nil {
			if source.spent {
				// no more footers in this plan: the files that need one are left out, all at once
				var f []tierFile
				var p []iceberg.ManifestEntry
				for i := range files {
					if !files[i].keys.rough {
						f, p = append(f, files[i]), append(p, placed[i])
					}
				}
				files, placed = f, p
			}
			set, gain := pickTierSetOfOneSchema(ctx, files, tiers)
			if set == nil {
				break
			}
			rough, dropped := false, map[int]bool{}
			for _, i := range set {
				if !files[i].keys.rough {
					continue
				}
				rough = true
				if r, ok := source.refine(ctx, plan.spatial, placed[i], files[i].keys); ok {
					files[i].keys = r
				} else {
					dropped[i] = true
				}
			}
			if !rough {
				bin := group
				bin.Entries = nil
				slices.SortFunc(set, func(a, b int) int { return cmp.Compare(files[a].keys.lo, files[b].keys.lo) })
				for _, i := range set {
					bin.Entries = append(bin.Entries, placed[i])
					bin.TotalSize += files[i].bytes
				}
				sets = append(sets, found{bin, gain})
				break
			}
			if len(dropped) > 0 {
				var f []tierFile
				var p []iceberg.ManifestEntry
				for i := range files {
					if !dropped[i] {
						f, p = append(f, files[i]), append(p, placed[i])
					}
				}
				files, placed = f, p
			}
		}
		if source.spent && !spent {
			ranOut = groupHash(max(g, 1) % len(groups)) // the first had all there was to read
		}
	}
	if len(sets) == 0 && ctx.Err() == nil {
		source.next = ranOut // a job that follows a plan which found something must find it too
	}
	sort.SliceStable(sets, func(i, j int) bool { return sets[i].gain > sets[j].gain })
	var bins []compactionBin
	var total int64
	for _, s := range sets {
		if total+s.bin.TotalSize <= tiers.maxInputBytes {
			bins, total = append(bins, s.bin), total+s.bin.TotalSize
		}
	}
	return bins
}

// planTierBinsWithDeletes is planTierBins for a job: it also reads the deletion vectors of the files to merge, which the
// merge applies, and plans again without a file whose vector cannot be read. That file's partition is then left alone for
// a while: detection does not read vectors, and would find the same set again.
func planTierBinsWithDeletes(ctx context.Context, entries []iceberg.ManifestEntry, plan *compactionRewritePlan, specs map[int]iceberg.PartitionSpec, config Config, dvs *deletionVectorSet, source *keyRangeSource) ([]compactionBin, error) {
	var hold []compactionBin
	defer func() {
		for _, bin := range hold {
			source.hold(bin, tierHoldAfterFailure)
		}
	}()
	for {
		bins := planTierBins(ctx, entries, plan, specs, config, source)
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if dvs == nil || len(dvs.entries) == 0 {
			return bins, nil
		}
		covered := map[string]int64{}
		for _, bin := range bins {
			for _, entry := range bin.Entries {
				key, err := normalizeIcebergPath(entry.DataFile().FilePath(), source.bucketName, source.dataPath)
				if err != nil {
					return nil, fmt.Errorf("resolve data file %s: %w", entry.DataFile().FilePath(), err)
				}
				if dvs.covers(key) {
					covered[key] = entry.DataFile().Count()
				}
			}
		}
		dvs.read(ctx, source.client, source.bucketName, source.dataPath, covered)
		if err := ctx.Err(); err != nil {
			return nil, err // a vector that was not read for this says nothing about its file
		}
		unusable := map[string]bool{}
		for _, bin := range bins {
			before := len(unusable)
			for _, entry := range bin.Entries {
				key, _ := normalizeIcebergPath(entry.DataFile().FilePath(), source.bucketName, source.dataPath)
				if dvs.unusable[key] {
					unusable[entry.DataFile().FilePath()] = true
				}
			}
			if len(unusable) > before {
				hold = append(hold, bin)
			}
		}
		if len(unusable) == 0 {
			return bins, nil
		}
		entries = slices.DeleteFunc(slices.Clone(entries), func(e iceberg.ManifestEntry) bool { return unusable[e.DataFile().FilePath()] })
	}
}

// tierSpaceShort says why the disk the sort spills to has no room for a tier merge; "" when it has.
func tierSpaceShort(plan *compactionRewritePlan, bin compactionBin) string {
	dir := plan.spillDir
	if dir == "" {
		dir = os.TempDir()
	}
	disk, err := stats.DiskUsage(dir)
	if err != nil || disk.All == 0 || disk.Free >= uint64(tierDiskFactor*bin.TotalSize) {
		return ""
	}
	return fmt.Sprintf("%d MB free in %s, a merge of %d MB wants %d", disk.Free>>20, dir, bin.TotalSize/bytesPerMB, tierDiskFactor*bin.TotalSize/bytesPerMB)
}

// smallFileLimit is the size under which a file belongs to the bins: the target size, or in a spatial plan two thirds of
// it, since a tier merge cuts its output into files of about the target size, mostly of three quarters of it and more.
func smallFileLimit(targetSize int64, plan *compactionRewritePlan) int64 {
	if tiers := plan.tiers(); tiers != nil {
		return min(targetSize, tiers.smallFile)
	}
	return targetSize
}
