package iceberg

import (
	"context"
	"encoding/json"
	"path"
	"testing"
	"time"

	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// These tests pin which catalog records keep a table out of maintenance: any
// other record, in any namespace, whose files overlap the table's - including
// a record an update is moving and a live Iceberg stage-create.

const rootsBucket = "test-bucket"

// populateMaintainableTable seeds ns/name with snapshots old enough that the
// scan schedules it unless something holds its location. DataPath makes the
// record name its location as an s3:// URI, so a copy of the record elsewhere
// still points at these files.
func populateMaintainableTable(t *testing.T, fs *fakeFilerServer, ns, name string) {
	t.Helper()
	now := time.Now().UnixMilli()
	populateTable(t, fs, tableSetup{
		BucketName: rootsBucket,
		Namespace:  ns,
		TableName:  name,
		DataPath:   ns + "/" + name,
		Snapshots: []table.Snapshot{
			{SnapshotID: 1, TimestampMs: now, ManifestList: "metadata/snap-1.avro"},
			{SnapshotID: 2, TimestampMs: now + 1, ManifestList: "metadata/snap-2.avro"},
			{SnapshotID: 3, TimestampMs: now + 2, ManifestList: "metadata/snap-3.avro"},
		},
		Age: 200 * time.Hour,
	})
}

func scanTables(t *testing.T, client filer_pb.SeaweedFilerClient, namespaceFilter string) []tableInfo {
	t.Helper()
	config := Config{SnapshotRetentionMs: hoursToMs(0), MaxSnapshotsToKeep: 2, MaxCommitRetries: 3}
	tables, err := NewHandler(nil).scanTablesForMaintenance(context.Background(), client, config, "", namespaceFilter, "", 0)
	if err != nil {
		t.Fatalf("scanTablesForMaintenance: %v", err)
	}
	return tables
}

func putNamespace(fs *fakeFilerServer, ns string) {
	fs.putEntry(path.Join(s3tables.TablesPath, rootsBucket), ns, &filer_pb.Entry{Name: ns, IsDirectory: true})
}

func recordXattr(t *testing.T, location string) []byte {
	t.Helper()
	data, err := json.Marshal(map[string]string{"metadataLocation": location})
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// putStage writes a stage-create marker the way the catalog does.
func putStage(t *testing.T, fs *fakeFilerServer, ns, name, location string, expiresAt time.Time) {
	t.Helper()
	content, err := json.Marshal(map[string]string{"location": location, "expires_at": expiresAt.UTC().Format(time.RFC3339Nano)})
	if err != nil {
		t.Fatal(err)
	}
	stagedDir := path.Join(s3tables.TablesPath, rootsBucket, s3tables.StagedTablesDirName)
	fs.putEntry(path.Join(s3tables.TablesPath, rootsBucket), s3tables.StagedTablesDirName, &filer_pb.Entry{Name: s3tables.StagedTablesDirName, IsDirectory: true})
	fs.putEntry(stagedDir, ns, &filer_pb.Entry{Name: ns, IsDirectory: true})
	fs.putEntry(path.Join(stagedDir, ns), name, &filer_pb.Entry{Name: name, IsDirectory: true})
	fs.putEntry(path.Join(stagedDir, ns, name), name+".json", &filer_pb.Entry{Name: name + ".json", Content: content})
}

func TestDetectSkipsTableUnderALiveStage(t *testing.T) {
	for _, tc := range []struct {
		name      string
		expiresAt time.Time
		want      int
	}{
		{"live", time.Now().Add(time.Hour), 0},
		{"expired", time.Now().Add(-time.Hour), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, client := startFakeFiler(t)
			populateMaintainableTable(t, fs, "analytics", "events")
			putStage(t, fs, "sales", "pending", "s3://"+rootsBucket+"/analytics/events", tc.expiresAt)
			if got := scanTables(t, client, ""); len(got) != tc.want {
				t.Fatalf("scheduled %d tables beside a %s stage-create over their location, want %d", len(got), tc.name, tc.want)
			}
		})
	}
}

// A stage has no files at the path of its name, so a table whose directory
// that path is stays in maintenance.
func TestDetectKeepsTableAStageIsNamedAfter(t *testing.T) {
	fs, client := startFakeFiler(t)
	populateMaintainableTable(t, fs, "analytics", "events")
	putStage(t, fs, "analytics", "events", "s3://"+rootsBucket+"/analytics/events-fresh", time.Now().Add(time.Hour))
	if got := scanTables(t, client, ""); len(got) != 1 {
		t.Fatalf("scheduled %d tables beside a stage-create named after their directory, want 1", len(got))
	}
}

// An alias in another namespace is found whether or not the scan is limited
// to the table's own namespace.
func TestDetectSkipsLocationSharedAcrossNamespaces(t *testing.T) {
	for _, filter := range []string{"", "analytics"} {
		t.Run("filter="+filter, func(t *testing.T) {
			fs, client := startFakeFiler(t)
			populateMaintainableTable(t, fs, "analytics", "events")
			if got := scanTables(t, client, filter); len(got) != 1 {
				t.Fatalf("before the alias: scheduled %d tables, want 1", len(got))
			}
			nsPath := path.Join(s3tables.TablesPath, rootsBucket, "analytics")
			alias := proto.Clone(fs.getEntry(nsPath, "events")).(*filer_pb.Entry)
			alias.Name = "alias"
			putNamespace(fs, "sales")
			fs.putEntry(path.Join(s3tables.TablesPath, rootsBucket, "sales"), alias.Name, alias)
			if got := scanTables(t, client, filter); len(got) != 0 {
				t.Fatalf("scheduled %+v although a record in another namespace shares the location", got)
			}
		})
	}
}

// Any catalog record counts, whatever its format, and a record an update is
// moving holds the location it moves to as well as its own.
func TestDetectSkipsLocationAnyRecordHolds(t *testing.T) {
	location := "s3://" + rootsBucket + "/analytics/events/metadata/v9.metadata.json"
	for _, tc := range []struct {
		name     string
		extended func(t *testing.T) map[string][]byte
	}{
		{"lance table", func(t *testing.T) map[string][]byte {
			return map[string][]byte{s3tables.ExtendedKeyMetadata: recordXattr(t, "s3://"+rootsBucket+"/analytics/events")}
		}},
		{"record being moved", func(t *testing.T) map[string][]byte {
			return map[string][]byte{
				s3tables.ExtendedKeyMetadata: recordXattr(t, "s3://"+rootsBucket+"/sales/moving/metadata/v1.metadata.json"),
				s3tables.ExtendedKeyMoving:   recordXattr(t, location),
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, client := startFakeFiler(t)
			populateMaintainableTable(t, fs, "analytics", "events")
			putNamespace(fs, "sales")
			fs.putEntry(path.Join(s3tables.TablesPath, rootsBucket, "sales"), "other",
				&filer_pb.Entry{Name: "other", IsDirectory: true, Extended: tc.extended(t)})
			if got := scanTables(t, client, ""); len(got) != 0 {
				t.Fatalf("scheduled %+v although a %s holds the location", got, tc.name)
			}
		})
	}
}

// Only directories carrying record metadata are records: a file with the
// attribute over the same location holds nothing.
func TestDetectIgnoresEntriesThatAreNotRecords(t *testing.T) {
	fs, client := startFakeFiler(t)
	populateMaintainableTable(t, fs, "analytics", "events")
	putNamespace(fs, "sales")
	fs.putEntry(path.Join(s3tables.TablesPath, rootsBucket, "sales"), "notes", &filer_pb.Entry{
		Name:     "notes",
		Extended: map[string][]byte{s3tables.ExtendedKeyMetadata: recordXattr(t, "s3://"+rootsBucket+"/analytics/events")},
	})
	fs.putEntry(path.Join(s3tables.TablesPath, rootsBucket, "sales"), "plain", &filer_pb.Entry{Name: "plain", IsDirectory: true})
	if got := scanTables(t, client, ""); len(got) != 1 {
		t.Fatalf("scheduled %d tables, want 1: entries that are not records claimed the location", len(got))
	}
}

// listFailingClient fails the listing of chosen directories.
type listFailingClient struct {
	filer_pb.SeaweedFilerClient
	fail map[string]bool
}

func (c *listFailingClient) ListEntries(ctx context.Context, req *filer_pb.ListEntriesRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	if c.fail[req.Directory] {
		return nil, status.Error(codes.Unavailable, "filer unavailable")
	}
	return c.SeaweedFilerClient.ListEntries(ctx, req, opts...)
}

// A namespace that cannot be listed may hold a record over any table's files,
// so no table of the bucket is maintained on that pass.
func TestDetectSkipsBucketWhoseRecordsCannotBeListed(t *testing.T) {
	fs, client := startFakeFiler(t)
	populateMaintainableTable(t, fs, "analytics", "events")
	populateMaintainableTable(t, fs, "sales", "orders")
	if got := scanTables(t, client, ""); len(got) != 2 {
		t.Fatalf("with every namespace readable: scheduled %d tables, want 2", len(got))
	}
	failing := &listFailingClient{SeaweedFilerClient: client, fail: map[string]bool{
		path.Join(s3tables.TablesPath, rootsBucket, "sales"): true,
	}}
	if got := scanTables(t, failing, ""); len(got) != 0 {
		t.Fatalf("scheduled %+v while a namespace of the bucket could not be listed", got)
	}
}

// stageGoneOnceClient fails the first listing of failDir, and before failing
// deletes the stage-create marker at markerDir/markerName, as a stage-create
// committed or expiring between two reads of the roots does.
type stageGoneOnceClient struct {
	filer_pb.SeaweedFilerClient
	failDir, markerDir, markerName string
	failed                         bool
}

func (c *stageGoneOnceClient) ListEntries(ctx context.Context, req *filer_pb.ListEntriesRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	if req.Directory == c.failDir && !c.failed {
		c.failed = true
		if _, err := c.SeaweedFilerClient.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{Directory: c.markerDir, Name: c.markerName}); err != nil {
			return nil, err
		}
		return nil, status.Error(codes.Unavailable, "filer unavailable")
	}
	return c.SeaweedFilerClient.ListEntries(ctx, req, opts...)
}

// A read of the stage-creates that fails part way keeps nothing it read: the
// next table reads them afresh, so a marker gone in between no longer holds
// its location.
func TestDetectRereadsStagesAfterAFailedRead(t *testing.T) {
	fs, client := startFakeFiler(t)
	populateMaintainableTable(t, fs, "analytics", "events")
	populateMaintainableTable(t, fs, "ops", "metrics")
	putStage(t, fs, "a", "pending", "s3://"+rootsBucket+"/ops/metrics", time.Now().Add(time.Hour))
	putStage(t, fs, "b", "other", "s3://"+rootsBucket+"/elsewhere", time.Now().Add(time.Hour))
	stagedDir := path.Join(s3tables.TablesPath, rootsBucket, s3tables.StagedTablesDirName)
	flaky := &stageGoneOnceClient{
		SeaweedFilerClient: client,
		failDir:            path.Join(stagedDir, "b"),
		markerDir:          path.Join(stagedDir, "a", "pending"),
		markerName:         "pending.json",
	}
	// analytics/events meets the failed read and is skipped; ops/metrics reads
	// the stages again and finds no marker over its location.
	got := scanTables(t, flaky, "")
	if len(got) != 1 || got[0].TablePath != "ops/metrics" {
		t.Fatalf("scheduled %+v, want only ops/metrics: a marker from the failed read still held its location", got)
	}
}
