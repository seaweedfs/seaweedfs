package iceberg

import (
	"context"
	"errors"
	"path"
	"sync"
	"testing"
	"time"

	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// listCountingClient counts ListEntries calls by directory and passes every
// call on to the filer.
type listCountingClient struct {
	filer_pb.SeaweedFilerClient
	mu    sync.Mutex
	lists map[string]int
}

func newListCountingClient(client filer_pb.SeaweedFilerClient) *listCountingClient {
	return &listCountingClient{SeaweedFilerClient: client, lists: map[string]int{}}
}

func (c *listCountingClient) ListEntries(ctx context.Context, req *filer_pb.ListEntriesRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	c.mu.Lock()
	c.lists[req.Directory]++
	c.mu.Unlock()
	return c.SeaweedFilerClient.ListEntries(ctx, req, opts...)
}

func (c *listCountingClient) count(dir string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lists[dir]
}

// The scan lists a bucket's namespaces and each namespace's tables, which is
// every catalog record the shared-location check needs. Listing them all again
// through CatalogRecordRoots, whose paging ends on an empty page, makes three
// listings of every catalog directory where one is enough. The staged-create
// directory is the one thing the scan does not list itself, and it must still
// be read: a live stage-create holds its location too.
func TestScanListsEachCatalogDirectoryOnce(t *testing.T) {
	fs, client := startFakeFiler(t)
	now := time.Now().UnixMilli()
	namespaces := []string{"analytics", "ops", "sales"}
	for _, ns := range namespaces {
		populateTable(t, fs, tableSetup{
			BucketName: "test-bucket",
			Namespace:  ns,
			TableName:  "events",
			Snapshots: []table.Snapshot{
				{SnapshotID: 1, TimestampMs: now, ManifestList: "metadata/snap-1.avro"},
				{SnapshotID: 2, TimestampMs: now + 1, ManifestList: "metadata/snap-2.avro"},
				{SnapshotID: 3, TimestampMs: now + 2, ManifestList: "metadata/snap-3.avro"},
			},
			Age: 200 * time.Hour,
		})
	}
	counting := newListCountingClient(client)
	config := Config{SnapshotRetentionMs: hoursToMs(0), MaxSnapshotsToKeep: 2, MaxCommitRetries: 3}

	tables, err := NewHandler(nil).scanTablesForMaintenance(context.Background(), counting, config, "", "", "", 0)
	if err != nil {
		t.Fatalf("scanTablesForMaintenance: %v", err)
	}
	if len(tables) != len(namespaces) {
		t.Fatalf("scheduled %d tables, want %d: %+v", len(tables), len(namespaces), tables)
	}

	bucketPath := path.Join(s3tables.TablesPath, "test-bucket")
	if n := counting.count(bucketPath); n != 1 {
		t.Errorf("bucket %s listed %d times, want 1", bucketPath, n)
	}
	for _, ns := range namespaces {
		if n := counting.count(path.Join(bucketPath, ns)); n != 1 {
			t.Errorf("namespace %s listed %d times, want 1", ns, n)
		}
	}
	stagedDir := path.Join(bucketPath, s3tables.StagedTablesDirName)
	if n := counting.count(stagedDir); n != 1 {
		t.Errorf("staged creates %s listed %d times, want 1: a live stage-create holds its location too", stagedDir, n)
	}
}

// A bucket with no Iceberg table to check never needs the roots, so the
// stage-create directory is not read for it at all.
func TestScanReadsNoRootsWithoutAnIcebergTable(t *testing.T) {
	fs, client := startFakeFiler(t)
	bucketPath := path.Join(s3tables.TablesPath, rootsBucket)
	fs.putEntry(s3tables.TablesPath, rootsBucket, &filer_pb.Entry{
		Name: rootsBucket, IsDirectory: true,
		Extended: map[string][]byte{s3tables.ExtendedKeyTableBucket: []byte("true")},
	})
	putNamespace(fs, "vectors")
	fs.putEntry(path.Join(bucketPath, "vectors"), "idx", &filer_pb.Entry{
		Name: "idx", IsDirectory: true,
		Extended: map[string][]byte{s3tables.ExtendedKeyMetadata: []byte(`{"format":"LANCE","metadataLocation":"s3://` + rootsBucket + `/vectors/idx"}`)},
	})
	counting := newListCountingClient(client)

	if got := scanTables(t, counting, ""); len(got) != 0 {
		t.Fatalf("scheduled %+v from a bucket without Iceberg tables", got)
	}
	if n := counting.count(path.Join(bucketPath, s3tables.StagedTablesDirName)); n != 0 {
		t.Errorf("staged creates listed %d times for a bucket with nothing to check, want 0", n)
	}
	if n := counting.count(path.Join(bucketPath, "vectors")); n != 1 {
		t.Errorf("namespace listed %d times, want 1", n)
	}
}

// A bucket too large to hold whole is scanned a namespace at a time, and its
// roots are listed separately: a record in another namespace and a live
// stage-create still keep a table out of maintenance.
func TestScanOfALargeBucketStillFindsSharedLocations(t *testing.T) {
	limit := maxGatheredTableEntries
	maxGatheredTableEntries = 1
	t.Cleanup(func() { maxGatheredTableEntries = limit })

	fs, client := startFakeFiler(t)
	populateMaintainableTable(t, fs, "analytics", "events")
	populateMaintainableTable(t, fs, "ops", "metrics")
	if got := scanTables(t, client, ""); len(got) != 2 {
		t.Fatalf("scheduled %d tables, want 2", len(got))
	}

	nsPath := path.Join(s3tables.TablesPath, rootsBucket, "analytics")
	alias := proto.Clone(fs.getEntry(nsPath, "events")).(*filer_pb.Entry)
	alias.Name = "alias"
	putNamespace(fs, "sales")
	fs.putEntry(path.Join(s3tables.TablesPath, rootsBucket, "sales"), alias.Name, alias)
	putStage(t, fs, "sales", "pending", "s3://"+rootsBucket+"/ops/metrics", time.Now().Add(time.Hour))

	if got := scanTables(t, client, ""); len(got) != 0 {
		t.Fatalf("scheduled %+v although an alias and a live stage-create hold their locations", got)
	}
}

// cancelOnListClient cancels the scan's context when it lists dir, the way a
// caller giving up mid-scan does, and fails that listing as gRPC would.
type cancelOnListClient struct {
	filer_pb.SeaweedFilerClient
	dir    string
	cancel context.CancelFunc
}

func (c *cancelOnListClient) ListEntries(ctx context.Context, req *filer_pb.ListEntriesRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	if req.Directory == c.dir {
		c.cancel()
		return nil, ctx.Err()
	}
	return c.SeaweedFilerClient.ListEntries(ctx, req, opts...)
}

// A scan cancelled while it lists a namespace reports the cancellation rather
// than skipping the bucket and finishing as if the scan were complete.
func TestScanReportsACancelDuringNamespaceListing(t *testing.T) {
	fs, client := startFakeFiler(t)
	populateMaintainableTable(t, fs, "analytics", "events")
	populateMaintainableTable(t, fs, "ops", "metrics")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cancelling := &cancelOnListClient{
		SeaweedFilerClient: client,
		dir:                path.Join(s3tables.TablesPath, rootsBucket, "analytics"),
		cancel:             cancel,
	}
	config := Config{SnapshotRetentionMs: hoursToMs(0), MaxSnapshotsToKeep: 2, MaxCommitRetries: 3}
	if _, err := NewHandler(nil).scanTablesForMaintenance(ctx, cancelling, config, "", "", "", 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("scan cancelled while listing a namespace returned %v, want context.Canceled", err)
	}
}

// A bucket over the gather cap is scanned with the entries already read, not
// listed again: a Lance-only namespace is listed once, as on master, and an
// Iceberg one once by the scan and only by CatalogRecordRoots after that (two
// calls, its paging ending on an empty page), also as on master.
func TestScanOfALargeBucketListsItsNamespacesOnce(t *testing.T) {
	limit := maxGatheredTableEntries
	maxGatheredTableEntries = 1
	t.Cleanup(func() { maxGatheredTableEntries = limit })

	for _, tc := range []struct {
		name string
		seed func(t *testing.T, fs *fakeFilerServer)
		ns   string
		want int
	}{
		{"lance only", func(t *testing.T, fs *fakeFilerServer) {
			fs.putEntry(s3tables.TablesPath, rootsBucket, &filer_pb.Entry{
				Name: rootsBucket, IsDirectory: true,
				Extended: map[string][]byte{s3tables.ExtendedKeyTableBucket: []byte("true")},
			})
			putNamespace(fs, "vectors")
			for _, name := range []string{"a", "b"} {
				fs.putEntry(path.Join(s3tables.TablesPath, rootsBucket, "vectors"), name, &filer_pb.Entry{
					Name: name, IsDirectory: true,
					Extended: map[string][]byte{s3tables.ExtendedKeyMetadata: []byte(`{"format":"LANCE","metadataLocation":"s3://` + rootsBucket + `/vectors/` + name + `"}`)},
				})
			}
		}, "vectors", 1},
		{"iceberg", func(t *testing.T, fs *fakeFilerServer) {
			populateMaintainableTable(t, fs, "analytics", "events")
			populateMaintainableTable(t, fs, "analytics", "clicks")
		}, "analytics", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, client := startFakeFiler(t)
			tc.seed(t, fs)
			counting := newListCountingClient(client)
			scanTables(t, counting, "")
			if n := counting.count(path.Join(s3tables.TablesPath, rootsBucket, tc.ns)); n != tc.want {
				t.Errorf("namespace %s listed %d times, want %d as on master", tc.ns, n, tc.want)
			}
		})
	}
}
