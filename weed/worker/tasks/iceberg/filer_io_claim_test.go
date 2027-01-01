package iceberg

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowchannel"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// A delete or rename claims the table's record, does its work, and finishes
// only if the record still is as it claimed it. Every catalog writer therefore
// leaves a claimed record alone. The worker writes the record on its own, so
// these tests land one of its writes right after the claim.

const claimTestBucket = "claims"

type claimFixture struct {
	fs  *s3tablestest.MemFiler
	arn string
}

// newClaimFixture creates the table ns/t through the catalog.
func newClaimFixture(t *testing.T) *claimFixture {
	t.Helper()
	arn, err := s3tables.BuildBucketARN(s3tables.DefaultRegion, s3tables.DefaultAccountID, claimTestBucket)
	if err != nil {
		t.Fatal(err)
	}
	f := &claimFixture{fs: s3tablestest.Start(t), arn: arn}

	for _, step := range []struct {
		op  string
		req any
	}{
		{"CreateTableBucket", &s3tables.CreateTableBucketRequest{Name: claimTestBucket, Format: s3tables.FormatIceberg}},
		{"CreateNamespace", &s3tables.CreateNamespaceRequest{TableBucketARN: arn, Namespace: []string{"ns"}}},
	} {
		if err := f.catalog(step.op, step.req); err != nil {
			t.Fatalf("%s: %v", step.op, err)
		}
	}
	f.create(t, "ns/t")
	f.fs.PutFile(path.Join(s3tables.GetTablePath(claimTestBucket, "ns", "t"), "data"), "1.parquet", time.Now())
	return f
}

// create creates table ns/t, whose files go under location.
func (f *claimFixture) create(t *testing.T, location string) {
	t.Helper()
	location = "s3://" + claimTestBucket + "/" + location
	meta, err := table.NewMetadata(newTestSchema(), iceberg.UnpartitionedSpec, table.UnsortedSortOrder, location, nil)
	if err != nil {
		t.Fatal(err)
	}
	full, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.catalog("CreateTable", &s3tables.CreateTableRequest{TableBucketARN: f.arn, Namespace: []string{"ns"}, Name: "t", Format: s3tables.FormatIceberg,
		Metadata: &s3tables.TableMetadata{FullMetadata: full}, MetadataVersion: 1, MetadataLocation: location + "/metadata/v1.metadata.json"}); err != nil {
		t.Fatalf("CreateTable: %v", err)
	}
}

func (f *claimFixture) catalog(op string, req any) error {
	manager := s3tables.NewManager()
	manager.SetTrusted(true)
	// as the Iceberg REST catalog calls it, which picks the location itself
	ctx := s3tables.WithCatalogAssignedLocation(context.Background())
	return manager.Execute(ctx, s3tables.NewManagerClient(f.fs.Client), op, req, nil, "")
}

func (f *claimFixture) rename(from, to string) error {
	return f.catalog("RenameTable", &s3tables.RenameTableRequest{TableBucketARN: f.arn,
		SourceNamespace: []string{"ns"}, SourceName: from, DestNamespace: []string{"ns"}, DestName: to})
}

func (f *claimFixture) delete(name string) error {
	return f.catalog("DeleteTable", &s3tables.DeleteTableRequest{TableBucketARN: f.arn, Namespace: []string{"ns"}, Name: name})
}

func (f *claimFixture) exists(name string) bool {
	return f.catalog("GetTable", &s3tables.GetTableRequest{TableBucketARN: f.arn, Namespace: []string{"ns"}, Name: name}) == nil
}

func (f *claimFixture) attributes(name string) map[string][]byte {
	return f.fs.Get(s3tables.GetNamespacePath(claimTestBucket, "ns"), name).GetExtended()
}

func (f *claimFixture) claim(name string) string {
	return string(f.attributes(name)[s3tables.ExtendedKeyDeleting])
}

// leaveClaim leaves the claim of an operation that stopped on table t.
func (f *claimFixture) leaveClaim(claim string) {
	attributes := f.attributes("t")
	attributes[s3tables.ExtendedKeyDeleting] = []byte(claim)
	f.fs.Put(s3tables.GetNamespacePath(claimTestBucket, "ns"), "t", attributes)
}

// enableRows turns row ingestion on for table t and admits rows 1 to 3.
func (f *claimFixture) enableRows(t *testing.T) {
	t.Helper()
	f.fs.ServeVolumes(t)
	channel, err := rowchannel.Enable(t.Context(), f.fs.Client, s3tables.GetTablePath(claimTestBucket, "ns", "t"), rowchannel.EnableOptions{Replication: "000"})
	if err != nil {
		t.Fatalf("enable: %v", err)
	}
	rows := &rowIngestFixture{fs: f.fs, in: rowchannel.NewIngester(singleFilerClient{f.fs.Client}), table: channel}
	rows.admitAs(t, newTestSchema(), *iceberg.UnpartitionedSpec, 1, 2, 3)
}

func (f *claimFixture) ingestRows(ctx context.Context) error {
	_, err := newRowIngest(NewHandler(nil), f.fs.Client, "worker").run(ctx, claimTestBucket, "ns/t", nil)
	return err
}

func (f *claimFixture) ingestState(t *testing.T, name string) s3tables.IngestState {
	t.Helper()
	state, enabled := s3tables.EnabledIngestState(f.attributes(name))
	if !enabled {
		t.Fatalf("row ingestion is not enabled on %s", name)
	}
	return state
}

// workerWrites is every write maintenance makes to a table's record.
var workerWrites = map[string]func(client filer_pb.SeaweedFilerClient, tablePath string){
	"commit": func(client filer_pb.SeaweedFilerClient, tablePath string) {
		_ = NewHandler(nil).commitWithRetry(context.Background(), client, claimTestBucket, tablePath, "v1.metadata.json", Config{MaxCommitRetries: 1},
			func(_ table.Metadata, builder *table.MetadataBuilder) error {
				return builder.SetProperties(iceberg.Properties{"maintained": "true"})
			})
	},
	"planning index": func(client filer_pb.SeaweedFilerClient, tablePath string) {
		var versionToken string
		if state, err := loadCurrentMetadata(context.Background(), client, claimTestBucket, tablePath); err == nil {
			versionToken = state.VersionToken
		}
		_ = persistPlanningIndex(context.Background(), client, claimTestBucket, tablePath, versionToken, &planningIndex{SnapshotID: 1})
	},
	"job status": func(client filer_pb.SeaweedFilerClient, tablePath string) {
		var tableUUID string
		if state, err := loadCurrentMetadata(context.Background(), client, claimTestBucket, tablePath); err == nil {
			tableUUID = state.Metadata.TableUUID().String()
		}
		recordJobStatus(context.Background(), client, claimTestBucket, tablePath, tableUUID, buildJobStatus(map[string]error{"compact": nil}, time.Now()))
	},
}

// Each write reaches a record nobody has claimed; without this the tests below
// would pass for a write that never lands.
func TestWorkerWritesReachUnclaimedRecord(t *testing.T) {
	for name, write := range workerWrites {
		t.Run(name, func(t *testing.T) {
			f := newClaimFixture(t)
			before := f.attributes("t")
			write(f.fs.Client, "ns/t")
			if sameAttributes(before, f.attributes("t")) {
				t.Error("the record did not change")
			}
		})
	}
}

func sameAttributes(a, b map[string][]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for key, value := range a {
		if got, ok := b[key]; !ok || !bytes.Equal(got, value) {
			return false
		}
	}
	return true
}

func TestWorkerCommitRefusesClaimedRecord(t *testing.T) {
	for _, claim := range []string{"rename", "delete", "create", "rename-dest"} {
		t.Run(claim, func(t *testing.T) {
			f := newClaimFixture(t)
			f.leaveClaim(claim)
			before := f.attributes("t")
			state, err := loadCurrentMetadata(context.Background(), f.fs.Client, claimTestBucket, "ns/t")
			if err != nil {
				t.Fatal(err)
			}
			full, err := json.Marshal(state.Metadata)
			if err != nil {
				t.Fatal(err)
			}

			err = updateTableMetadataXattr(context.Background(), f.fs.Client, s3tables.GetTablePath(claimTestBucket, "ns", "t"), 1, full,
				"s3://"+claimTestBucket+"/ns/t/metadata/v2.metadata.json", "")
			if err == nil {
				t.Error("the commit was accepted")
			}
			if !sameAttributes(before, f.attributes("t")) {
				t.Error("the commit changed the record")
			}
		})
	}
}

// A rename whose record changed under its claim answers a conflict and cannot
// lift the claim. The catalog then refuses every commit and delete of the
// table until the same rename is retried. The record at the new name is claimed
// too until the rename publishes it, and no retry takes over one left there.
func TestRenameTableDuringWorkerWrite(t *testing.T) {
	for _, at := range []struct{ record, claim, updated string }{
		// the first write of the new name follows the claim on the old one
		{"t", "rename", "t2"},
		// the old name is cleared once the new one is written
		{"t2", "rename-dest", "t"},
	} {
		for name, write := range workerWrites {
			t.Run(at.claim+"/"+name, func(t *testing.T) {
				f := newClaimFixture(t)
				var written atomic.Bool
				f.fs.OnUpdate = func(_, entry string) {
					if entry != at.updated || f.claim(at.record) != at.claim || !written.CompareAndSwap(false, true) {
						return
					}
					write(f.fs.Client, "ns/"+at.record)
				}

				if err := f.rename("t", "t2"); err != nil {
					t.Errorf("RenameTable: %v", err)
				}
				if !written.Load() {
					t.Fatal("precondition: the worker did not write")
				}
				f.fs.OnUpdate = nil
				if !f.exists("t2") {
					t.Error("the table is not at its new name")
				}
				for _, name := range []string{"t", "t2"} {
					if claim := f.claim(name); claim != "" {
						t.Errorf("%s stays claimed as %q; RenameTable again: %v", name, claim, f.rename("t", "t2"))
					}
				}
			})
		}
	}
}

// A delete whose record changed under its claim answers a conflict and leaves
// the claimed record behind. The files of a renamed table go before its record,
// so that record names files that are gone.
func TestDeleteTableDuringWorkerWrite(t *testing.T) {
	for _, tc := range []struct{ layout, table string }{
		{"files at the table's name", "t"},
		{"renamed table", "t2"},
	} {
		for name, write := range workerWrites {
			t.Run(tc.layout+"/"+name, func(t *testing.T) {
				f := newClaimFixture(t)
				if tc.table != "t" {
					if err := f.rename("t", tc.table); err != nil {
						t.Fatalf("RenameTable: %v", err)
					}
				}
				var written atomic.Bool
				f.fs.BeforeDelete = func() {
					if claim := f.claim(tc.table); !s3tables.IsDeleteClaim([]byte(claim)) {
						t.Errorf("precondition: the record is claimed as %q, want delete", claim)
					}
					write(f.fs.Client, "ns/"+tc.table)
					written.Store(true)
				}

				if err := f.delete(tc.table); err != nil {
					t.Errorf("DeleteTable: %v", err)
				}
				if !written.Load() {
					t.Fatal("precondition: the worker did not write")
				}
				if _, left := f.attributes(tc.table)[s3tables.ExtendedKeyMetadata]; left {
					files := f.fs.Get(path.Join(s3tables.GetTablePath(claimTestBucket, "ns", "t"), "data"), "1.parquet") != nil
					t.Errorf("the record is left behind, claimed as %q; its files exist = %v", f.claim(tc.table), files)
				}
			})
		}
	}
}

// A job outlives the table it ran on when the table is renamed meanwhile. The
// directory at the old name is no record, and a status on it takes the name.
func TestJobStatusAfterRenameLeavesTheNameFree(t *testing.T) {
	f := newClaimFixture(t)
	if err := f.rename("t", "t2"); err != nil {
		t.Fatalf("RenameTable: %v", err)
	}
	for name, write := range workerWrites {
		write(f.fs.Client, "ns/t")
		if left := f.attributes("t"); len(left) != 0 {
			t.Errorf("%s left %d attributes at the old name", name, len(left))
		}
	}
	if err := f.catalog("CreateTable", &s3tables.CreateTableRequest{TableBucketARN: f.arn, Namespace: []string{"ns"}, Name: "t", Format: s3tables.FormatIceberg}); err != nil {
		t.Errorf("CreateTable at the old name: %v", err)
	}
}

// stageSender calls onStage as a job reports each of its stages.
type stageSender struct {
	recordingExecutionSender
	onStage func(stage string)
}

func (s *stageSender) SendProgress(p *plugin_pb.JobProgressUpdate) error {
	s.onStage(p.Stage)
	return s.recordingExecutionSender.SendProgress(p)
}

// A job's status goes to the table it ran on, not to another one created at
// the name while it ran.
func TestJobStatusStaysOffATableThatTookTheName(t *testing.T) {
	for _, tc := range []struct {
		name     string
		vacate   func(f *claimFixture) error
		recorded bool
	}{
		{"same table", nil, true},
		{"dropped and created again", func(f *claimFixture) error { return f.delete("t") }, false},
		{"renamed and created again", func(f *claimFixture) error { return f.rename("t", "t2") }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newClaimFixture(t)
			var compacting bool
			sender := &stageSender{onStage: func(stage string) {
				if stage != "compact" || compacting {
					return
				}
				compacting = true
				if tc.vacate == nil {
					return
				}
				if err := tc.vacate(f); err != nil {
					t.Fatal(err)
				}
				f.create(t, "ns/t-new")
			}}
			if err := NewHandler(grpc.WithTransportCredentials(insecure.NewCredentials())).Execute(t.Context(), &plugin_pb.ExecuteJobRequest{
				Job: &plugin_pb.JobSpec{JobId: "j1", JobType: jobType, Parameters: map[string]*plugin_pb.ConfigValue{
					"bucket_name":   stringValue(claimTestBucket),
					"namespace":     stringValue("ns"),
					"table_name":    stringValue("t"),
					"filer_address": stringValue(f.fs.Address),
				}},
				WorkerConfigValues: map[string]*plugin_pb.ConfigValue{"operations": stringValue("compact")},
			}, sender); err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if !compacting {
				t.Fatal("precondition: the job did not compact")
			}
			if status := f.attributes("t")[s3tables.ExtendedKeyMaintenanceStatus]; (len(status) > 0) != tc.recorded {
				t.Errorf("job status on t: %q, want recorded %v", status, tc.recorded)
			}
		})
	}
}

// A view that takes a dropped table's name keeps no table UUID, and gets no
// status of the table's job.
func TestJobStatusStaysOffAViewThatTookTheName(t *testing.T) {
	f := newClaimFixture(t)
	state, err := loadCurrentMetadata(t.Context(), f.fs.Client, claimTestBucket, "ns/t")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.delete("t"); err != nil {
		t.Fatalf("DeleteTable: %v", err)
	}
	if err := f.catalog("CreateView", &s3tables.CreateViewRequest{TableBucketARN: f.arn, Namespace: []string{"ns"}, Name: "t",
		MetadataLocation: "s3://" + claimTestBucket + "/ns/t/metadata/v1.metadata.json"}); err != nil {
		t.Fatalf("CreateView: %v", err)
	}
	recordJobStatus(t.Context(), f.fs.Client, claimTestBucket, "ns/t", state.Metadata.TableUUID().String(), buildJobStatus(map[string]error{"compact": nil}, time.Now()))
	if status := f.attributes("t")[s3tables.ExtendedKeyMaintenanceStatus]; len(status) > 0 {
		t.Errorf("job status on the view: %q", status)
	}
}

// A record that keeps no UUID cannot tell its table from another, and still
// takes the status.
func TestJobStatusOnARecordWithoutAUUID(t *testing.T) {
	f := newClaimFixture(t)
	attributes := f.attributes("t")
	attributes[s3tables.ExtendedKeyMetadata] = []byte(`{"name":"t"}`)
	f.fs.Put(s3tables.GetNamespacePath(claimTestBucket, "ns"), "t", attributes)
	recordJobStatus(t.Context(), f.fs.Client, claimTestBucket, "ns/t", uuid.NewString(), buildJobStatus(map[string]error{"compact": nil}, time.Now()))
	if len(f.attributes("t")[s3tables.ExtendedKeyMaintenanceStatus]) == 0 {
		t.Error("the status was not recorded")
	}
}

// A commit that meets a claim is a conflict it retries, so it lands once a
// rename that backed out has lifted its claim.
func TestWorkerCommitLandsOnceTheClaimIsLifted(t *testing.T) {
	f := newClaimFixture(t)
	f.leaveClaim("rename")
	attempts := 0
	err := NewHandler(nil).commitWithRetry(t.Context(), f.fs.Client, claimTestBucket, "ns/t", "v1.metadata.json", Config{MaxCommitRetries: 3},
		func(_ table.Metadata, builder *table.MetadataBuilder) error {
			if attempts++; attempts == 2 {
				if err := s3tables.MutateCatalogEntry(t.Context(), f.fs.Client, s3tables.GetTablePath(claimTestBucket, "ns", "t"), nil, func(entry *filer_pb.Entry) error {
					delete(entry.Extended, s3tables.ExtendedKeyDeleting)
					return nil
				}); err != nil {
					return err
				}
			}
			return builder.SetProperties(iceberg.Properties{"maintained": "true"})
		})
	if err != nil {
		t.Fatal(err)
	}
	state, err := loadCurrentMetadata(t.Context(), f.fs.Client, claimTestBucket, "ns/t")
	if err != nil {
		t.Fatal(err)
	}
	if state.Metadata.Properties()["maintained"] != "true" {
		t.Error("the commit is not in the table")
	}
	if files := f.metadataFiles(); len(files) != 1 {
		t.Errorf("metadata files %v, want the committed one alone", files)
	}
}

func (f *claimFixture) metadataFiles() []string {
	return (&rowIngestFixture{fs: f.fs}).names(path.Join(s3tables.GetTablePath(claimTestBucket, "ns", "t"), "metadata"))
}

// A rename of a table with row ingestion waits for the worker to commit the
// rows admitted before it. One that stopped leaves its claim while its fence is
// recovered and admission goes on, so running it again waits for rows that are
// pending under its own claim: the worker must commit those. A delete waits for
// no rows and discards them.
func TestRowsPendingUnderAnAbandonedClaim(t *testing.T) {
	run := func(t *testing.T, claim string, finish func(f *claimFixture) error) *claimFixture {
		f := newClaimFixture(t)
		f.enableRows(t)
		f.leaveClaim(claim)
		stop, stopped := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(stopped)
			for {
				_ = f.ingestRows(context.Background())
				select {
				case <-stop:
					return
				case <-time.After(100 * time.Millisecond):
				}
			}
		}()
		err := finish(f)
		close(stop)
		<-stopped
		if err != nil {
			t.Errorf("the %s run again: %v", claim, err)
		}
		return f
	}
	t.Run("rename", func(t *testing.T) {
		f := run(t, "rename", func(f *claimFixture) error { return f.rename("t", "t2") })
		if !f.exists("t2") || f.exists("t") {
			t.Fatal("the table is not at its new name alone")
		}
		if state := f.ingestState(t, "t2"); state.Watermark.Rows != 3 || state.Fence.State != s3tables.FenceOpen {
			t.Errorf("ingestion after the rename: %+v", state)
		}
	})
	t.Run("delete", func(t *testing.T) {
		f := run(t, "delete", func(f *claimFixture) error { return f.delete("t") })
		if len(f.attributes("t")) != 0 {
			t.Error("the record is left behind")
		}
	})
}

// A delete can outlast its fence, and rows are then admitted to the table whose
// files it is removing. They are the delete's to discard: a commit of them would
// keep its record, over files that are gone.
func TestRowIngestRefusesATableADeleteClaimed(t *testing.T) {
	f := newClaimFixture(t)
	f.enableRows(t)
	f.leaveClaim("delete")
	before := f.attributes("t")
	if err := f.ingestRows(t.Context()); err == nil {
		t.Error("the rows were committed")
	}
	if !sameAttributes(before, f.attributes("t")) {
		t.Error("the commit changed the record")
	}
}

// Maintenance commits while rows are pending, also under the closing fence a
// change waits behind, and leaves the ingestion state and the lock mark to the
// row worker, whose commit then lands on top.
func TestMaintenanceWritesWhileRowsArePending(t *testing.T) {
	for _, fence := range []s3tables.FenceState{s3tables.FenceOpen, s3tables.FenceClosing} {
		t.Run(string(fence), func(t *testing.T) {
			f := newClaimFixture(t)
			f.enableRows(t)
			closed := make(chan error, 1)
			if fence == s3tables.FenceClosing {
				go func() {
					_, err := s3tables.CloseFence(context.Background(), f.fs.Client, s3tables.GetTablePath(claimTestBucket, "ns", "t"), s3tables.IngestState{}, "alice", false, 30*time.Second)
					closed <- err
				}()
				for deadline := time.Now().Add(10 * time.Second); f.ingestState(t, "t").Fence.State != fence; time.Sleep(10 * time.Millisecond) {
					if time.Now().After(deadline) {
						t.Fatal("the fence did not close")
					}
				}
			} else {
				closed <- nil
			}

			for name, write := range workerWrites {
				before := f.attributes("t")
				write(f.fs.Client, "ns/t")
				after := f.attributes("t")
				if sameAttributes(before, after) {
					t.Errorf("%s did not land", name)
				}
				for _, key := range []string{s3tables.ExtendedKeyIngest, filer_pb.ExtLockRequiredKey} {
					if !bytes.Equal(before[key], after[key]) {
						t.Errorf("%s changed %s", name, key)
					}
				}
			}
			if err := f.ingestRows(t.Context()); err != nil {
				t.Fatalf("row ingest: %v", err)
			}
			if err := <-closed; err != nil {
				t.Fatalf("close the fence: %v", err)
			}
			if state := f.ingestState(t, "t"); state.Watermark.Rows != 3 || state.Fence.State != fence {
				t.Errorf("ingestion state %+v", state)
			}
			state, err := loadCurrentMetadata(t.Context(), f.fs.Client, claimTestBucket, "ns/t")
			if err != nil {
				t.Fatal(err)
			}
			if state.Metadata.CurrentSnapshot() == nil || state.Metadata.Properties()["maintained"] != "true" {
				t.Error("the table does not hold both commits")
			}
		})
	}
}

// The mark a topic leaves on its table stops the copier for good; a claim only
// makes it try again. A table with both reports the mark.
func TestTopicCopyReportsTheLeftMarkOfAClaimedTable(t *testing.T) {
	f := newClaimFixture(t)
	f.leaveClaim("rename")
	attributes := f.attributes("t")
	attributes[s3tables.ExtendedKeyTopicDetached] = []byte("left")
	f.fs.Put(s3tables.GetNamespacePath(claimTestBucket, "ns"), "t", attributes)
	err := updateTableMetadataXattr(t.Context(), f.fs.Client, s3tables.GetTablePath(claimTestBucket, "ns", "t"), 1, []byte(`{}`), "metadata/v2.metadata.json", s3tables.ExtendedKeyTopicDetached)
	if !errors.Is(err, errTopicTableMarkedLeft) {
		t.Errorf("commit: %v, want %v", err, errTopicTableMarkedLeft)
	}
}

// Work on a claimed table is refused at its commit, so detection proposes the
// other tables only, and the table again once its claim is gone.
func TestDetectionSkipsAClaimedTable(t *testing.T) {
	fs, client := startFakeFiler(t)
	now := time.Now().UnixMilli()
	for _, name := range []string{"claimed", "other"} {
		populateTable(t, fs, tableSetup{
			BucketName: claimTestBucket, Namespace: "ns", TableName: name, Age: 200 * time.Hour,
			Snapshots: []table.Snapshot{
				{SnapshotID: 1, TimestampMs: now, ManifestList: "metadata/snap-1.avro"},
				{SnapshotID: 2, TimestampMs: now + 1, ManifestList: "metadata/snap-2.avro"},
				{SnapshotID: 3, TimestampMs: now + 2, ManifestList: "metadata/snap-3.avro"},
			},
		})
	}
	extended := fs.getEntry(s3tables.GetNamespacePath(claimTestBucket, "ns"), "claimed").Extended
	proposed := func() []string {
		t.Helper()
		tables, err := NewHandler(nil).scanTablesForMaintenance(t.Context(), client, Config{SnapshotRetentionMs: hoursToMs(0), MaxSnapshotsToKeep: 2, MaxCommitRetries: 3}, "", "", "", 0)
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, info := range tables {
			names = append(names, info.TableName)
		}
		slices.Sort(names)
		return names
	}
	for _, claim := range []string{"rename", "delete", "create", "rename-dest"} {
		extended[s3tables.ExtendedKeyDeleting] = []byte(claim)
		if got := proposed(); !slices.Equal(got, []string{"other"}) {
			t.Errorf("claimed by a %s: proposed %v, want the other table alone", claim, got)
		}
	}
	delete(extended, s3tables.ExtendedKeyDeleting)
	if got := proposed(); !slices.Equal(got, []string{"claimed", "other"}) {
		t.Errorf("unclaimed: proposed %v, want both tables", got)
	}
}
