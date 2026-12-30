package iceberg

import (
	"context"
	"fmt"
	"path"
	"slices"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

func mixedSpecConfig(where string) Config {
	config := wholePassConfig(defaultRewriteStrategy)
	config.Operations = "compact"
	config.Where = where
	return config
}

// A table whose partitioning changed keeps its old files under the old spec.
// Compaction merges the files of each spec on their own, so detection must
// propose such a table whenever one of its specs has files to merge.
func TestDetectionCompactsMixedSpecTables(t *testing.T) {
	a, b := map[int]any{wholePassNameField: "a"}, map[int]any{wholePassNameField: "b"}
	file := func(spec int, partition map[int]any) wholePassFile {
		return wholePassFile{Content: iceberg.EntryContentData, SpecID: spec, Partition: partition, Seq: 1, Rows: []idNameRow{{1, "a"}}}
	}
	// where names the partition field of spec 2, the current one: name_again
	for _, tc := range []struct {
		name     string
		files    []wholePassFile
		where    string
		wantWork bool
	}{
		{"old spec has two files", []wholePassFile{file(0, nil), file(0, nil), file(2, a)}, "", true},
		{"current spec has two files", []wholePassFile{file(0, nil), file(2, a), file(2, a)}, "", true},
		{"one file per spec", []wholePassFile{file(0, nil), file(1, a), file(2, a)}, "", false},
		{"one file per partition", []wholePassFile{file(0, nil), file(2, a), file(2, b)}, "", false},
		{"where selects the two files", []wholePassFile{file(0, nil), file(2, a), file(2, a)}, "name_again = 'a'", true},
		{"where leaves out the old spec", []wholePassFile{file(0, nil), file(0, nil), file(2, a)}, "name_again = 'a'", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for i := range tc.files {
				tc.files[i].Name = fmt.Sprintf("%d.parquet", i)
				tc.files[i].Rows = []idNameRow{{int64(i + 1), "a"}}
			}
			fs, client := startFakeFiler(t)
			populateWholePassTable(t, fs, tc.files, table.UnsortedSortOrder)
			config := mixedSpecConfig(tc.where)

			if detected := detectsMaintenance(t, client, config); detected != tc.wantWork {
				t.Errorf("detection proposed the table = %v, want %v", detected, tc.wantWork)
			}

			before := readWholePassTable(t, client)
			result, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, wholePassSetup.BucketName, wholePassSetup.tablePath(), config, nil)
			if err != nil {
				t.Fatalf("compactDataFiles: %v", err)
			}
			after := readWholePassTable(t, client)
			if committed := after.snapshotID != before.snapshotID; committed != tc.wantWork {
				t.Errorf("compact committed = %v, want %v (%s)", committed, tc.wantWork, result)
			}
			if !slices.Equal(after.rows, before.rows) {
				t.Errorf("rows after compaction = %v, want %v", after.rows, before.rows)
			}
			// the two files of one spec and partition become one
			wantFiles := len(tc.files)
			if tc.wantWork {
				wantFiles--
			}
			if after.liveData != wantFiles {
				t.Errorf("live data files = %d, want %d", after.liveData, wantFiles)
			}
		})
	}
}

// Older versions cached "nothing to compact" for every table with files of
// several specs. That answer must not outlive the upgrade.
func TestDetectionIgnoresMixedSpecAnswerFromOlderVersion(t *testing.T) {
	fs, client := startFakeFiler(t)
	meta := populateWholePassTable(t, fs, []wholePassFile{
		{Name: "0.parquet", Content: iceberg.EntryContentData, Seq: 1, Rows: []idNameRow{{1, "a"}}},
		{Name: "1.parquet", Content: iceberg.EntryContentData, Seq: 1, Rows: []idNameRow{{2, "a"}}},
		{Name: "2.parquet", Content: iceberg.EntryContentData, SpecID: 2, Partition: map[int]any{wholePassNameField: "a"}, Seq: 1, Rows: []idNameRow{{3, "a"}}},
	}, table.UnsortedSortOrder)

	config := normalizeDetectionConfig(mixedSpecConfig(""))
	oldHash := fmt.Sprintf("target=%d|min=%d|delratio=%d|applydeletes=true|strategy=%s|sortcap=%d|hold=false|grace=0|spatial=false",
		config.TargetFileSizeBytes, config.MinInputFiles, config.DeleteRatioThresholdPercent, config.RewriteStrategy, config.SortMaxInputBytes)
	snap := meta.CurrentSnapshot()
	if err := persistPlanningIndex(context.Background(), client, wholePassSetup.BucketName, wholePassSetup.tablePath(), "", &planningIndex{
		Version: planningIndexVersion, SnapshotID: snap.SnapshotID, ManifestList: snap.ManifestList, Compaction: &planningIndexCompaction{ConfigHash: oldHash},
	}); err != nil {
		t.Fatalf("persistPlanningIndex: %v", err)
	}

	if !detectsMaintenance(t, client, config) {
		t.Error("detection used the answer cached by an older version")
	}
}

// An answer an older version cached as "eligible" is computed again too, or its
// job, which commits nothing, would be proposed until the next write.
func TestDetectionIgnoresEligibleAnswerFromOlderVersion(t *testing.T) {
	for _, op := range []string{"compact", "rewrite_manifests"} {
		for _, version := range []int{0, planningIndexVersion - 1, planningIndexVersion} {
			t.Run(fmt.Sprintf("%s/%d", op, version), func(t *testing.T) {
				fs, client := startFakeFiler(t)
				meta := populateWholePassTable(t, fs, []wholePassFile{ // one file: nothing to do
					{Name: "0.parquet", Content: iceberg.EntryContentData, Seq: 1, Rows: []idNameRow{{1, "a"}}},
				}, table.UnsortedSortOrder)
				config := mixedSpecConfig("")
				config.Operations, config.MinManifestsToRewrite = op, 2
				config = normalizeDetectionConfig(config)
				snap := meta.CurrentSnapshot()
				if err := persistPlanningIndex(context.Background(), client, wholePassSetup.BucketName, wholePassSetup.tablePath(), "", &planningIndex{
					Version: version, SnapshotID: snap.SnapshotID, ManifestList: snap.ManifestList,
					Compaction:       &planningIndexCompaction{ConfigHash: compactionPlanningConfigHash(config), Eligible: true},
					RewriteManifests: &planningIndexRewriteManifests{Threshold: config.MinManifestsToRewrite, Eligible: true},
				}); err != nil {
					t.Fatalf("persistPlanningIndex: %v", err)
				}
				// twice: the first scan must not store the other section of the old index as its own
				for scan := range 2 {
					if got, want := detectsMaintenance(t, client, config), version == planningIndexVersion; got != want {
						t.Errorf("scan %d proposed the table = %v, want %v", scan, got, want)
					}
				}
				state, err := loadCurrentMetadata(context.Background(), client, wholePassSetup.BucketName, wholePassSetup.tablePath())
				if err != nil {
					t.Fatal(err)
				}
				if kept := state.PlanningIndex.Compaction != nil && state.PlanningIndex.RewriteManifests != nil; kept != (version == planningIndexVersion) {
					t.Errorf("both sections stored = %v after a scan for %s", kept, op)
				}
			})
		}
	}
}

// mixedSpecFile is a data file of four rows in partition a of spec 1 or 2. The
// partitions compare equal, so only the spec ID tells the files apart.
type mixedSpecFile struct {
	spec int32
	x    float64 // where its geometry lies, which orders the files of a spatial bin
	size int64
}

func mixedSpecEntries(t *testing.T, files []mixedSpecFile) []iceberg.ManifestEntry {
	t.Helper()

	snapshot := int64(1)
	var entries []iceberg.ManifestEntry
	for _, f := range files {
		spec := iceberg.NewPartitionSpecID(int(f.spec), iceberg.PartitionField{SourceIDs: []int{2}, FieldID: wholePassNameField, Name: "name", Transform: iceberg.IdentityTransform{}})
		df, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData, fmt.Sprintf("data/%d-%g", f.spec, f.x), iceberg.ParquetFile,
			map[int]any{wholePassNameField: "a"}, nil, nil, 4, f.size)
		if err != nil {
			t.Fatal(err)
		}
		bound := map[int][]byte{mixedSpecSpatial.spatial.fieldID: xyBound(f.x, 0)}
		entries = append(entries, iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshot, nil, nil, df.LowerBoundValues(bound).UpperBoundValues(bound).Build()))
	}
	return entries
}

var mixedSpecSpatial = &compactionRewritePlan{strategy: rewriteStrategySpatial, spatial: &spatialPlan{fieldID: 3, column: "geom"}}

// requireSpecBins compares bins, each written as its spec and then its files.
func requireSpecBins(t *testing.T, bins []compactionBin, want ...string) {
	t.Helper()

	var got []string
	for _, bin := range bins {
		text := fmt.Sprintf("spec %d:", bin.SpecID)
		for _, entry := range bin.Entries {
			text += " " + path.Base(entry.DataFile().FilePath())
		}
		got = append(got, text)
	}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Errorf("bins = %q, want %q", got, want)
	}
}

func TestDeleteHeavyBinsKeepSpecsApart(t *testing.T) {
	entries := mixedSpecEntries(t, []mixedSpecFile{{1, 0, 1024}, {2, 0, 1024}})
	for _, tc := range []struct {
		name    string
		deleted int64
		drop    bool
	}{
		{"some rows deleted", 2, false},
		{"every row deleted", 4, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dvs := &deletionVectorSet{cardinality: map[string]int64{}}
			for _, entry := range entries {
				key, err := normalizeIcebergPath(entry.DataFile().FilePath(), "test-bucket", "ns/tbl")
				if err != nil {
					t.Fatal(err)
				}
				dvs.cardinality[key] = tc.deleted
			}
			bins, err := buildDeleteHeavyBins(entries, dvs, 4096, 0, nil, nil, "test-bucket", "ns/tbl")
			if err != nil {
				t.Fatalf("buildDeleteHeavyBins: %v", err)
			}
			requireSpecBins(t, bins, "spec 1: 1-0", "spec 2: 2-0")
			for _, bin := range bins {
				if bin.DropOnly != tc.drop {
					t.Errorf("bin of spec %d: drop only = %v, want %v", bin.SpecID, bin.DropOnly, tc.drop)
				}
			}
		})
	}
}

// A spatial run is cut where a file too large to merge lies between its files.
// A file of another spec cuts nothing.
func TestSpatialBinsKeepSpecsApart(t *testing.T) {
	bins := buildPlannedCompactionBins(mixedSpecEntries(t, []mixedSpecFile{
		{1, 21, 10}, {1, 0, 10}, {1, 20, 10}, {1, 1, 10},
		{2, 6, 10}, {2, 5, 10}, {2, 10, 9999},
	}), 4096, 2, nil, mixedSpecSpatial)
	requireSpecBins(t, bins, "spec 1: 1-0 1-1 1-20 1-21", "spec 2: 2-5 2-6")
}

// A bin split at the target size, 100 here, keeps its spec: the merged files
// are written under it.
func TestSplitBinsKeepTheirSpec(t *testing.T) {
	for _, tc := range []struct {
		name  string
		plan  *compactionRewritePlan
		sizes []int64
		want  []string
	}{
		{"by size", nil, []int64{43, 42, 41, 40}, []string{"spec 1: 1-0 1-1", "spec 1: 1-2 1-3", "spec 2: 2-0 2-1", "spec 2: 2-2 2-3"}},
		{"in spatial order", mixedSpecSpatial, []int64{40, 40, 40, 40}, []string{"spec 1: 1-0 1-1", "spec 1: 1-2 1-3", "spec 2: 2-0 2-1", "spec 2: 2-2 2-3"}},
		{"files no spatial run takes", mixedSpecSpatial, []int64{41, 90, 40, 91}, []string{"spec 1: 1-0 1-2", "spec 2: 2-0 2-2"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var files []mixedSpecFile
			for _, spec := range []int32{1, 2} {
				for i, size := range tc.sizes {
					files = append(files, mixedSpecFile{spec, float64(i), size})
				}
			}
			requireSpecBins(t, buildPlannedCompactionBins(mixedSpecEntries(t, files), 100, 2, nil, tc.plan), tc.want...)
		})
	}
}
