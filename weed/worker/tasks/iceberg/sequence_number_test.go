package iceberg

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"path"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// snapshotCommit is a maintenance operation that commits a snapshot, with a table
// it has work to do on, in the format versions it works on: a v3 table takes no
// position-delete files.
type snapshotCommit struct {
	name     string
	versions []int
	setup    func(*testing.T, *fakeFilerServer) tableSetup
	config   Config
	run      func(filer_pb.SeaweedFilerClient, tableSetup) error
}

var snapshotCommits = []snapshotCommit{
	{"compaction", []int{2, 3}, populateTwoSmallFiles, twoSmallFilesConfig, compactTwoSmallFiles},
	{"manifest rewrite", []int{2, 3}, populateSmallManifests, smallManifestsConfig, func(client filer_pb.SeaweedFilerClient, setup tableSetup) error {
		_, _, err := NewHandler(nil).rewriteManifests(context.Background(), client, setup.BucketName, setup.tablePath(), smallManifestsConfig)
		return err
	}},
	{"delete rewrite", []int{2}, populateTwoPositionDeleteFiles, twoDeleteFilesConfig, func(client filer_pb.SeaweedFilerClient, setup tableSetup) error {
		_, _, err := NewHandler(nil).rewritePositionDeleteFiles(context.Background(), client, setup.BucketName, setup.tablePath(), twoDeleteFilesConfig)
		return err
	}},
}

var (
	twoSmallFilesConfig  = Config{Operations: "compact", TargetFileSizeBytes: 256 << 20, MinInputFiles: 2, MaxCommitRetries: 3}
	smallManifestsConfig = Config{Operations: "rewrite_manifests", MinInputFiles: 3, MinManifestsToRewrite: 3, MaxCommitRetries: 3}
	twoDeleteFilesConfig = func() Config {
		config := twoDeleteFilesRewriteConfig
		config.Operations = "rewrite_position_delete_files"
		return config
	}()
)

func populateTwoSmallFiles(t *testing.T, fs *fakeFilerServer) tableSetup {
	setup := tableSetup{BucketName: "tb", Namespace: "ns", TableName: "tbl"}
	populateBoundedTable(t, fs, setup, []boundedFile{
		{Name: "hi.parquet", IDs: []int64{3, 4}, Lower: 3, Upper: 4},
		{Name: "lo.parquet", IDs: []int64{1, 2}, Lower: 1, Upper: 2},
	})
	return setup
}

func compactTwoSmallFiles(client filer_pb.SeaweedFilerClient, setup tableSetup) error {
	_, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), twoSmallFilesConfig, nil)
	return err
}

func changeTable(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup, change func(table.Metadata, *table.MetadataBuilder) error) {
	t.Helper()
	if err := NewHandler(nil).commitWithRetry(context.Background(), client, setup.BucketName, setup.tablePath(), "", Config{MaxCommitRetries: 3}, change); err != nil {
		t.Fatal(err)
	}
}

func upgradeTable(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup, version int) {
	t.Helper()
	changeTable(t, client, setup, func(_ table.Metadata, builder *table.MetadataBuilder) error {
		return builder.SetFormatVersion(version)
	})
}

// commitOnto adds a snapshot on top of ref as a client would, and points ref at
// it. A ref the table does not have starts from main, and an empty one leaves
// the snapshot staged.
func commitOnto(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup, ref string, id int64) {
	t.Helper()
	changeTable(t, client, setup, func(meta table.Metadata, builder *table.MetadataBuilder) error {
		main := meta.CurrentSnapshot()
		parent := main
		if head := meta.SnapshotByName(ref); head != nil {
			parent = head
		}
		sequenceNumber := meta.LastSequenceNumber() + 1
		if meta.FormatVersion() == 1 {
			sequenceNumber = 0
		}
		snapshot := &table.Snapshot{
			SnapshotID:       id,
			ParentSnapshotID: &parent.SnapshotID,
			SequenceNumber:   sequenceNumber,
			TimestampMs:      time.Now().UnixMilli(),
			ManifestList:     main.ManifestList,
			Summary:          &table.Summary{Operation: table.OpAppend},
		}
		addedRows := int64(1)
		setRowLineage(snapshot, meta.FormatVersion(), meta.NextRowID(), &addedRows)
		if err := builder.AddSnapshot(snapshot); err != nil || ref == "" {
			return err
		}
		return builder.SetSnapshotRef(ref, id, table.BranchRef)
	})
}

func pointAtMain(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup, ref string, kind table.RefType) {
	t.Helper()
	changeTable(t, client, setup, func(meta table.Metadata, builder *table.MetadataBuilder) error {
		return builder.SetSnapshotRef(ref, meta.CurrentSnapshot().SnapshotID, kind)
	})
}

// refState is where a table's branches, tags and main have got to.
type refState struct {
	name  string
	reach func(*testing.T, filer_pb.SeaweedFilerClient, tableSetup)
}

// inEveryState runs a check for each operation, format version and state.
func inEveryState(t *testing.T, states []refState, check func(*testing.T, *fakeFilerServer, filer_pb.SeaweedFilerClient, tableSetup, snapshotCommit, refState)) {
	for _, op := range snapshotCommits {
		for _, version := range op.versions {
			for _, state := range states {
				t.Run(fmt.Sprintf("%s/v%d/%s", op.name, version, state.name), func(t *testing.T) {
					fs, client := startFakeFiler(t)
					setup := op.setup(t, fs)
					if version > 2 {
						upgradeTable(t, client, setup, version)
					}
					check(t, fs, client, setup, op, state)
				})
			}
		}
	}
}

// The table's last commit is on main.
var mainIsLast = []refState{
	{"main only", func(*testing.T, filer_pb.SeaweedFilerClient, tableSetup) {}},
	{"branch and tag at main", func(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup) {
		pointAtMain(t, client, setup, "audit", table.BranchRef)
		pointAtMain(t, client, setup, "release", table.TagRef)
	}},
	{"main past the branch", func(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup) {
		pointAtMain(t, client, setup, "audit", table.BranchRef)
		commitOnto(t, client, setup, table.MainBranch, 101)
	}},
	{"main and branch both committed", func(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup) {
		commitOnto(t, client, setup, "audit", 101)
		commitOnto(t, client, setup, table.MainBranch, 102)
	}},
	// a table more than a minute ahead of the run's start refuses a snapshot dated by that start
	{"metadata changed two minutes into the run", func(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup) {
		touchMetadata(t, client, setup, time.Now().Add(2*time.Minute).UnixMilli())
	}},
}

// The table's last commit is not on main. Clients can publish some of these only
// while main stays where it is.
var mainIsNotLast = []refState{
	{"branch to publish", func(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup) {
		commitOnto(t, client, setup, "audit", 101)
		commitOnto(t, client, setup, "audit", 102)
	}},
	{"branch committed after main moved past it", func(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup) {
		commitOnto(t, client, setup, "audit", 101)
		commitOnto(t, client, setup, table.MainBranch, 102)
		commitOnto(t, client, setup, "audit", 103)
	}},
	{"main rolled back", func(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup) {
		main := currentTableMetadata(t, client, setup).CurrentSnapshot().SnapshotID
		commitOnto(t, client, setup, table.MainBranch, 101)
		changeTable(t, client, setup, func(_ table.Metadata, builder *table.MetadataBuilder) error {
			return builder.SetSnapshotRef(table.MainBranch, main, table.BranchRef)
		})
	}},
	{"staged snapshot", func(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup) {
		commitOnto(t, client, setup, "", 101)
	}},
}

func TestMaintenanceCommitsAfterMain(t *testing.T) {
	inEveryState(t, mainIsLast, func(t *testing.T, _ *fakeFilerServer, client filer_pb.SeaweedFilerClient, setup tableSetup, op snapshotCommit, state refState) {
		state.reach(t, client, setup)
		before := currentTableMetadata(t, client, setup)
		if err := op.run(client, setup); err != nil {
			t.Fatal(err)
		}
		assertCommittedNext(t, client, setup, before)
	})
}

// A rewrite of a main that is behind was refused at the commit, with the work
// already done, on every run. Now the scan does not propose it, a job that gets
// it anyway writes nothing, and main's next commit ends the wait.
func TestMaintenanceWaitsWithMainBehindTheTable(t *testing.T) {
	inEveryState(t, mainIsNotLast, func(t *testing.T, fs *fakeFilerServer, client filer_pb.SeaweedFilerClient, setup tableSetup, op snapshotCommit, state refState) {
		if got := proposedTables(t, client, op.config); got != 1 {
			t.Fatalf("scan proposed %d tables, want 1", got)
		}
		state.reach(t, client, setup)
		if got := proposedTables(t, client, op.config); got != 0 {
			t.Errorf("scan proposed %d tables with main behind, want 0", got)
		}
		writes := 0
		fs.beforeCreate = func(*fakeFilerServer, *filer_pb.CreateEntryRequest) { writes++ }
		if err := op.run(client, setup); err != nil {
			t.Error(err)
		}
		if writes != 0 {
			t.Errorf("wrote %d files", writes)
		}
		fs.beforeCreate = nil
		commitOnto(t, client, setup, table.MainBranch, 201)
		if got := proposedTables(t, client, op.config); got != 1 {
			t.Errorf("scan proposed %d tables after main's next commit, want 1", got)
		}
		before := currentTableMetadata(t, client, setup)
		if err := op.run(client, setup); err != nil {
			t.Fatal(err)
		}
		assertCommittedNext(t, client, setup, before)
	})
}

// Clients publish a branch, and a staged snapshot that deletes rows, by pointing
// main at it, and refuse to once main has a commit of its own.
func TestMaintenanceLeavesMainWhereItCanBePublishedTo(t *testing.T) {
	inEveryState(t, mainIsNotLast, func(t *testing.T, _ *fakeFilerServer, client filer_pb.SeaweedFilerClient, setup tableSetup, op snapshotCommit, state refState) {
		state.reach(t, client, setup)
		main := currentTableMetadata(t, client, setup).CurrentSnapshot().SnapshotID
		if err := op.run(client, setup); err != nil {
			t.Logf("maintenance: %v", err)
		}
		if got := currentTableMetadata(t, client, setup).CurrentSnapshot().SnapshotID; got != main {
			t.Errorf("main moved from %d to %d", main, got)
		}
	})
}

// assertCommittedNext checks that main moved to a new snapshot numbered right
// after the table's last one, in its manifest list too, and that every other
// ref stayed where it was.
func assertCommittedNext(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup, before table.Metadata) {
	t.Helper()
	state, err := loadCurrentMetadata(context.Background(), client, setup.BucketName, setup.tablePath())
	if err != nil {
		t.Fatal(err)
	}
	head, planned := state.Metadata.CurrentSnapshot(), before.CurrentSnapshot().SnapshotID
	if head.SnapshotID == planned || head.ParentSnapshotID == nil || *head.ParentSnapshotID != planned {
		t.Fatalf("main at %v, want a new snapshot on %d", head, planned)
	}
	want := before.LastSequenceNumber() + 1
	if head.SequenceNumber != want || state.Metadata.LastSequenceNumber() != want {
		t.Errorf("sequence number %d, table's last %d, want %d", head.SequenceNumber, state.Metadata.LastSequenceNumber(), want)
	}
	data, err := loadFileByIcebergPath(context.Background(), client, setup.BucketName, state.DataPath, head.ManifestList)
	if err != nil {
		t.Fatal(err)
	}
	manifests, err := s3tables.ReadManifestList(data)
	if err != nil {
		t.Fatal(err)
	}
	added := 0
	for _, manifest := range manifests {
		if manifest.SnapshotID() != head.SnapshotID {
			continue
		}
		added++
		if manifest.SequenceNumber() != want {
			t.Errorf("manifest %s numbered %d, want its snapshot's %d", manifest.FilePath(), manifest.SequenceNumber(), want)
		}
	}
	if added == 0 {
		t.Error("the snapshot added no manifest")
	}
	otherRefs := func(meta table.Metadata) map[string]int64 {
		heads := map[string]int64{}
		for name, ref := range meta.Refs() {
			if name != table.MainBranch {
				heads[name] = ref.SnapshotID
			}
		}
		return heads
	}
	if got, want := otherRefs(state.Metadata), otherRefs(before); !reflect.DeepEqual(got, want) {
		t.Errorf("other refs %v, want %v", got, want)
	}
	assertCommittedSnapshotReadable(t, client, setup, state)
}

// fastForward publishes a branch as clients do, which refuse to once main is not
// an ancestor of it.
func fastForward(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup, branch string) error {
	t.Helper()
	meta := currentTableMetadata(t, client, setup)
	main, head := meta.CurrentSnapshot().SnapshotID, meta.SnapshotByName(branch)
	for snap := head; snap == nil || snap.SnapshotID != main; snap = meta.SnapshotByID(*snap.ParentSnapshotID) {
		if snap == nil || snap.ParentSnapshotID == nil {
			return fmt.Errorf("cannot fast-forward: main is not an ancestor of %s", branch)
		}
	}
	changeTable(t, client, setup, func(_ table.Metadata, builder *table.MetadataBuilder) error {
		return builder.SetSnapshotRef(table.MainBranch, head.SnapshotID, table.BranchRef)
	})
	return nil
}

func proposedTables(t *testing.T, client filer_pb.SeaweedFilerClient, config Config) int {
	t.Helper()
	found, err := NewHandler(nil).scanTablesForMaintenance(context.Background(), client, config, "", "", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	return len(found)
}

// A commit to a branch at main that lands while files are merged costs that run
// only: it leaves nothing behind, and the branch can be published.
func TestMaintenanceAfterABranchCommitDuringTheMerge(t *testing.T) {
	for _, version := range []int{2, 3} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			fs, client := startFakeFiler(t)
			setup := populateTwoSmallFiles(t, fs)
			if version > 2 {
				upgradeTable(t, client, setup, version)
			}
			dataDir := path.Join(s3tables.TablesPath, setup.BucketName, setup.tablePath(), "data")
			merges := 0
			fs.beforeCreate = func(_ *fakeFilerServer, req *filer_pb.CreateEntryRequest) {
				if req.Directory != dataDir || !strings.HasPrefix(req.Entry.Name, "compact-") {
					return
				}
				if merges++; merges == 1 {
					commitOnto(t, client, setup, "audit", 101)
				}
			}
			if err := compactTwoSmallFiles(client, setup); err == nil {
				t.Error("committed past the branch")
			}
			for _, entry := range fs.listDir(dataDir) {
				if strings.HasPrefix(entry.Name, "compact-") {
					t.Errorf("the refused commit left %s", entry.Name)
				}
			}
			if err := fastForward(t, client, setup, "audit"); err != nil {
				t.Fatal(err)
			}
			before := currentTableMetadata(t, client, setup)
			if err := compactTwoSmallFiles(client, setup); err != nil {
				t.Fatal(err)
			}
			assertCommittedNext(t, client, setup, before)
		})
	}
}

// Expiry adds no snapshot to main, so a branch to publish does not hold it back.
func TestExpiryRunsWithABranchToPublish(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := populateTwoSmallFiles(t, fs)
	old := currentTableMetadata(t, client, setup).CurrentSnapshot().SnapshotID
	time.Sleep(5 * time.Millisecond) // older than what follows, and than the retention
	commitOnto(t, client, setup, table.MainBranch, 101)
	commitOnto(t, client, setup, "audit", 102)
	config := Config{Operations: "all", TargetFileSizeBytes: 256 << 20, MinInputFiles: 2, MaxCommitRetries: 3, SnapshotRetentionMs: 1, MaxSnapshotsToKeep: 1}
	if got := proposedTables(t, client, config); got != 1 {
		t.Fatalf("scan proposed %d tables, want 1", got)
	}
	if _, _, err := NewHandler(nil).expireSnapshots(context.Background(), client, setup.BucketName, setup.tablePath(), config); err != nil {
		t.Fatal(err)
	}
	if meta := currentTableMetadata(t, client, setup); meta.SnapshotByID(old) != nil || len(meta.Snapshots()) != 2 {
		t.Errorf("%d snapshots left, want main's and the branch's", len(meta.Snapshots()))
	}
	if err := fastForward(t, client, setup, "audit"); err != nil {
		t.Error(err)
	}
}

// A v1 table has no sequence numbers, and Java clients (Spark, Trino, Flink)
// do not load one whose snapshots carry any: "Invalid snapshot with sequence
// number 1 greater than last sequence number 0".
func TestMaintenanceLeavesV1SnapshotsUnnumbered(t *testing.T) {
	f := newAppendTable(t, "1")
	for _, step := range []struct {
		name string
		run  func() error
	}{
		{"append", func() error { return f.appendRow(t) }},
		{"append", func() error { return f.appendRow(t) }},
		{"compaction", func() error { return compactTwoSmallFiles(f.client, f.setup) }},
	} {
		before := len(f.state(t).Metadata.Snapshots())
		if err := step.run(); err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		meta := f.state(t).Metadata
		if meta.FormatVersion() != 1 || len(meta.Snapshots()) != before+1 {
			t.Fatalf("%s: v%d table with %d snapshots, want v1 with %d", step.name, meta.FormatVersion(), len(meta.Snapshots()), before+1)
		}
		if got := meta.CurrentSnapshot().SequenceNumber; got != 0 {
			t.Errorf("%s: snapshot numbered %d on a v1 table", step.name, got)
		}
	}
}

// newAppendTable is an empty table for appendRow, in the given format version.
func newAppendTable(t *testing.T, version string) *appendFixture {
	t.Helper()
	fs, client := startFsyncFiler(t)
	schema, err := topictable.Schema(nil)
	if err != nil {
		t.Fatal(err)
	}
	spec, err := topictable.PartitionSpec(schema)
	if err != nil {
		t.Fatal(err)
	}
	f := &appendFixture{fs: fs, client: client, setup: tableSetup{
		BucketName: "lake", Namespace: "ns", TableName: "rows",
		Schema: schema, Spec: &spec, Properties: iceberg.Properties{"format-version": version},
	}}
	populateTable(t, fs.fakeFilerServer, f.setup)
	return f
}

// appendRow commits one row to main as row ingestion does.
func (f *appendFixture) appendRow(t *testing.T) error {
	t.Helper()
	w := f.writer(t)
	f.write(t, w, "a", 1<<20, rawEntry(0, appendDay, "v"))
	w.manifestPrefix = "append"
	_, _, err := w.commit(context.Background(), f.setup.tablePath(), f.state(t).MetadataFileName,
		func(table.Metadata) error { return nil },
		func(table.Metadata) (*tableAppend, error) { return &tableAppend{}, nil })
	return err
}

// Rows sent to a table go to main whatever its branches hold.
func TestRowsCommitWithABranchAheadOfMain(t *testing.T) {
	f := newAppendTable(t, "2")
	if err := f.appendRow(t); err != nil {
		t.Fatal(err)
	}
	commitOnto(t, f.client, f.setup, "audit", 101)
	before := f.state(t).Metadata
	if err := f.appendRow(t); err != nil {
		t.Fatal(err)
	}
	assertCommittedNext(t, f.client, f.setup, before)
}

// touchMetadata commits metadata that differs only in when it was written.
func touchMetadata(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup, at int64) {
	t.Helper()
	ctx := context.Background()
	state, err := loadCurrentMetadata(ctx, client, setup.BucketName, setup.tablePath())
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(state.Metadata)
	if err != nil {
		t.Fatal(err)
	}
	data = bytes.Replace(data, fmt.Appendf(nil, `"last-updated-ms":%d`, state.Metadata.LastUpdatedMillis()), fmt.Appendf(nil, `"last-updated-ms":%d`, at), 1)
	version := extractMetadataVersion(state.MetadataFileName)
	name := fmt.Sprintf("v%d-%d.metadata.json", version+1, at)
	if err := saveFilerFile(ctx, client, path.Join(s3tables.TablesPath, setup.BucketName, setup.dataPath(), "metadata"), name, data); err != nil {
		t.Fatal(err)
	}
	if err := updateTableMetadataXattr(ctx, client, path.Join(s3tables.TablesPath, setup.BucketName, setup.tablePath()), version, data, setup.fileRef("metadata", name), ""); err != nil {
		t.Fatal(err)
	}
	if got := currentTableMetadata(t, client, setup).LastUpdatedMillis(); got != at {
		t.Fatalf("last updated %d, want %d", got, at)
	}
}
