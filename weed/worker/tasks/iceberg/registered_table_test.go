package iceberg

import (
	"encoding/json"
	"path"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowchannel"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// registerTable registers ns/reg with the catalog from the metadata file fileName, as a
// client does with a table that another catalog created.
func (f *claimFixture) registerTable(t *testing.T, fileName string) {
	t.Helper()
	location := "s3://" + claimTestBucket + "/ns/reg"
	meta, err := table.NewMetadata(newTestSchema(), iceberg.UnpartitionedSpec, table.UnsortedSortOrder, location, nil)
	if err != nil {
		t.Fatal(err)
	}
	full, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.catalog("RegisterTable", &s3tables.RegisterTableRequest{TableBucketARN: f.arn, Namespace: []string{"ns"}, Name: "reg",
		MetadataLocation: location + "/metadata/" + fileName, Metadata: &s3tables.TableMetadata{FullMetadata: full}}); err != nil {
		t.Fatalf("RegisterTable: %v", err)
	}
}

func (f *claimFixture) recordedVersion(t *testing.T, name string) int {
	t.Helper()
	var record tableMetadataEnvelope
	if err := json.Unmarshal(f.attributes(name)[s3tables.ExtendedKeyMetadata], &record); err != nil {
		t.Fatal(err)
	}
	return record.MetadataVersion
}

// The worker commits to a registered table whatever its metadata file is called. Iceberg's
// Java library numbers the first file of a table 0, which the catalog records as version 1.
func TestWorkerCommitsToRegisteredTable(t *testing.T) {
	for fileName, registered := range map[string]int{
		"00000-2b1f6d0a-3a52-4b4e-9d55-0f1f8f8a1c11.metadata.json": 1,
		"v0.metadata.json":    1,
		"table.metadata.json": 1,
		"00001-2b1f6d0a-3a52-4b4e-9d55-0f1f8f8a1c11.metadata.json": 1,
		"00004-2b1f6d0a-3a52-4b4e-9d55-0f1f8f8a1c11.metadata.json": 4,
		"v7.metadata.json": 7,
	} {
		t.Run(fileName, func(t *testing.T) {
			f := newClaimFixture(t)
			f.registerTable(t, fileName)
			if got := f.recordedVersion(t, "reg"); got != registered {
				t.Fatalf("registered as version %d, want %d", got, registered)
			}
			for commit, value := range []string{"first", "second"} {
				err := NewHandler(nil).commitWithRetry(t.Context(), f.fs.Client, claimTestBucket, "ns/reg", fileName, Config{MaxCommitRetries: 1},
					func(_ table.Metadata, builder *table.MetadataBuilder) error {
						return builder.SetProperties(iceberg.Properties{"maintained": value})
					})
				if err != nil {
					t.Fatalf("%s commit: %v", value, err)
				}
				if got, want := f.recordedVersion(t, "reg"), registered+commit+1; got != want {
					t.Fatalf("version %d after the %s commit, want %d", got, value, want)
				}
			}
			state, err := loadCurrentMetadata(t.Context(), f.fs.Client, claimTestBucket, "ns/reg")
			if err != nil {
				t.Fatal(err)
			}
			if got := state.Metadata.Properties()["maintained"]; got != "second" {
				t.Fatalf("maintained = %q, want the second commit", got)
			}
		})
	}
}

// Admitted rows reach a table registered from metadata file 0. Until they do, the table
// takes no commit from a client either.
func TestRowIngestIntoRegisteredTable(t *testing.T) {
	f := newClaimFixture(t)
	f.registerTable(t, "00000-2b1f6d0a-3a52-4b4e-9d55-0f1f8f8a1c11.metadata.json")
	f.fs.ServeVolumes(t)
	channel, err := rowchannel.Enable(t.Context(), f.fs.Client, s3tables.GetTablePath(claimTestBucket, "ns", "reg"), rowchannel.EnableOptions{Replication: "000"})
	if err != nil {
		t.Fatalf("enable: %v", err)
	}
	rows := &rowIngestFixture{fs: f.fs, in: rowchannel.NewIngester(singleFilerClient{f.fs.Client}), table: channel}
	rows.admitAs(t, newTestSchema(), *iceberg.UnpartitionedSpec, 1, 2, 3)

	result, err := newRowIngest(NewHandler(nil), f.fs.Client, "worker").run(t.Context(), claimTestBucket, "ns/reg", nil)
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	if !result.committed || result.rows != 3 {
		t.Fatalf("result %+v, want 3 rows committed", result)
	}
}

// A client can point the table at a metadata file without giving a version, which
// leaves the version the catalog holds. The worker commits against that version.
func TestWorkerCommitsAfterLocationOnlyUpdate(t *testing.T) {
	f := newClaimFixture(t)
	f.registerTable(t, "v1.metadata.json")
	moved := "00007-2b1f6d0a-3a52-4b4e-9d55-0f1f8f8a1c11.metadata.json"
	if err := f.catalog("UpdateTable", &s3tables.UpdateTableRequest{TableBucketARN: f.arn, Namespace: []string{"ns"}, Name: "reg",
		MetadataLocation: "s3://" + claimTestBucket + "/ns/reg/metadata/" + moved}); err != nil {
		t.Fatalf("UpdateTable: %v", err)
	}
	if got := f.recordedVersion(t, "reg"); got != 1 {
		t.Fatalf("version %d after the location update, want 1", got)
	}
	err := NewHandler(nil).commitWithRetry(t.Context(), f.fs.Client, claimTestBucket, "ns/reg", moved, Config{MaxCommitRetries: 1},
		func(_ table.Metadata, builder *table.MetadataBuilder) error {
			return builder.SetProperties(iceberg.Properties{"maintained": "yes"})
		})
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	if got := f.recordedVersion(t, "reg"); got != 2 {
		t.Fatalf("version %d after the commit, want 2", got)
	}
}

// An update that keeps the version but lands between the worker's read and its commit
// sends the worker back to read the table again, instead of being written over.
func TestWorkerRereadsAfterVersionKeepingUpdate(t *testing.T) {
	f := newClaimFixture(t)
	f.registerTable(t, "v1.metadata.json")
	attempts := 0
	opts := commitOptions{beforeUpdate: func() error {
		if attempts++; attempts > 1 {
			return nil
		}
		return f.catalog("UpdateTable", &s3tables.UpdateTableRequest{TableBucketARN: f.arn, Namespace: []string{"ns"}, Name: "reg",
			MetadataLocation: "s3://" + claimTestBucket + "/ns/reg/metadata/00008-2b1f6d0a-3a52-4b4e-9d55-0f1f8f8a1c11.metadata.json"})
	}}
	err := NewHandler(nil).commitWithOptions(t.Context(), f.fs.Client, claimTestBucket, "ns/reg", "v1.metadata.json", Config{MaxCommitRetries: 2}, opts,
		func(_ table.Metadata, builder *table.MetadataBuilder) error {
			return builder.SetProperties(iceberg.Properties{"maintained": "yes"})
		})
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	if attempts != 2 {
		t.Fatalf("committed in %d attempts, want a second one after the update", attempts)
	}
	if got := f.recordedVersion(t, "reg"); got != 2 {
		t.Fatalf("version %d after the commit, want 2", got)
	}
}

// The worker's commit logs the file the table was registered from where it is, also
// in a directory below metadata/.
func TestWorkerLogsRegisteredMetadataFile(t *testing.T) {
	f := newClaimFixture(t)
	fileName := "imported/00000-2b1f6d0a-3a52-4b4e-9d55-0f1f8f8a1c11.metadata.json"
	f.registerTable(t, fileName)
	err := NewHandler(nil).commitWithRetry(t.Context(), f.fs.Client, claimTestBucket, "ns/reg", path.Base(fileName), Config{MaxCommitRetries: 1},
		func(_ table.Metadata, builder *table.MetadataBuilder) error {
			return builder.SetProperties(iceberg.Properties{"maintained": "yes"})
		})
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	state, err := loadCurrentMetadata(t.Context(), f.fs.Client, claimTestBucket, "ns/reg")
	if err != nil {
		t.Fatal(err)
	}
	var logged []string
	for entry := range state.Metadata.PreviousFiles() {
		logged = append(logged, entry.MetadataFile)
	}
	if want := "s3://" + claimTestBucket + "/ns/reg/metadata/" + fileName; len(logged) == 0 || logged[len(logged)-1] != want {
		t.Fatalf("metadata log %v, want it to end with %s", logged, want)
	}
}

// A job maintains the registration whose settings it read, not one registered
// at the name before an operation starts.
func TestMaintenanceStaysOnTheRegistrationItRead(t *testing.T) {
	for _, op := range []string{"compact", "rewrite_position_delete_files", "expire_snapshots", "remove_orphans", "rewrite_manifests"} {
		t.Run(op, func(t *testing.T) {
			f := newClaimFixture(t)
			f.registerTable(t, "00000-a.metadata.json")
			var replaced bool
			sender := &stageSender{onStage: func(stage string) {
				if stage != op || replaced {
					return
				}
				replaced = true
				if err := f.delete("reg"); err != nil {
					t.Fatal(err)
				}
				f.registerTable(t, "00000-b.metadata.json")
			}}
			if err := NewHandler(grpc.WithTransportCredentials(insecure.NewCredentials())).Execute(t.Context(), &plugin_pb.ExecuteJobRequest{
				Job: &plugin_pb.JobSpec{JobId: "j1", JobType: jobType, Parameters: map[string]*plugin_pb.ConfigValue{
					"bucket_name":   stringValue(claimTestBucket),
					"namespace":     stringValue("ns"),
					"table_name":    stringValue("reg"),
					"filer_address": stringValue(f.fs.Address),
				}},
				WorkerConfigValues: map[string]*plugin_pb.ConfigValue{"operations": stringValue(op)},
			}, sender); err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if !replaced {
				t.Fatal("precondition: the operation did not start")
			}
			if c := sender.completed; c == nil || c.Success || !strings.Contains(c.ErrorMessage, errStalePlan.Error()) {
				t.Errorf("completed = %v, want a stale plan", c)
			}
		})
	}
}
