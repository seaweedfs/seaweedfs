package iceberg

import (
	"context"
	"path"
	"strconv"
	"testing"
	"time"

	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/stretchr/testify/require"
)

func complianceUntil(until time.Time) map[string][]byte {
	return map[string][]byte{
		s3_constants.ExtObjectLockModeKey:     []byte(s3_constants.RetentionModeCompliance),
		s3_constants.ExtRetentionUntilDateKey: []byte(strconv.FormatInt(until.Unix(), 10)),
	}
}

func TestRemoveOrphansKeepsLockedFiles(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableSetup{
		BucketName: "test-bucket",
		Namespace:  "analytics",
		TableName:  "events",
		Snapshots:  []table.Snapshot{{SnapshotID: 1, TimestampMs: time.Now().UnixMilli(), ManifestList: "metadata/snap-1.avro"}},
	}
	populateTable(t, fs, setup)
	dataDir := path.Join(s3tables.TablesPath, setup.BucketName, setup.tablePath(), "data")
	old := &filer_pb.FuseAttributes{Mtime: time.Now().Add(-200 * time.Hour).Unix()}
	for name, lock := range map[string]map[string][]byte{
		"retained.parquet": complianceUntil(time.Now().Add(time.Hour)),
		"held.parquet":     {s3_constants.ExtLegalHoldKey: []byte(s3_constants.LegalHoldOn)},
		"ended.parquet":    complianceUntil(time.Now().Add(-time.Hour)),
		"unlocked.parquet": nil,
	} {
		fs.putEntry(dataDir, name, &filer_pb.Entry{Name: name, Attributes: old, Extended: lock})
	}

	_, metrics, err := NewHandler(nil).removeOrphans(context.Background(), client, setup.BucketName, setup.tablePath(),
		Config{OrphanOlderThanHours: 72, MaxCommitRetries: 3})
	require.NoError(t, err)
	require.EqualValues(t, 2, metrics[MetricOrphansRemoved])
	require.NotNil(t, fs.getEntry(dataDir, "retained.parquet"))
	require.NotNil(t, fs.getEntry(dataDir, "held.parquet"))
	require.Nil(t, fs.getEntry(dataDir, "ended.parquet"))
	require.Nil(t, fs.getEntry(dataDir, "unlocked.parquet"))
}

func TestExpireSnapshotsKeepsLockedFiles(t *testing.T) {
	fs, client := startFakeFiler(t)
	now := time.Now().Add(-10 * time.Second).UnixMilli()
	setup := tableSetup{
		BucketName: "test-bucket",
		Namespace:  "analytics",
		TableName:  "events",
		Snapshots: []table.Snapshot{
			{SnapshotID: 1, TimestampMs: now, ManifestList: "metadata/snap-1.avro"},
			{SnapshotID: 2, TimestampMs: now + 1, ManifestList: "metadata/snap-2.avro"},
			{SnapshotID: 3, TimestampMs: now + 2, ManifestList: "metadata/snap-3.avro"},
		},
	}
	populateTable(t, fs, setup)
	metaDir := path.Join(s3tables.TablesPath, setup.BucketName, setup.tablePath(), "metadata")
	fs.getEntry(metaDir, "snap-1.avro").Extended = complianceUntil(time.Now().Add(time.Hour))

	_, metrics, err := NewHandler(nil).expireSnapshots(context.Background(), client, setup.BucketName, setup.tablePath(),
		Config{MaxSnapshotsToKeep: 1, MaxCommitRetries: 3, Operations: "expire_snapshots"})
	require.NoError(t, err)
	require.EqualValues(t, 2, metrics[MetricSnapshotsExpired])
	require.NotNil(t, fs.getEntry(metaDir, "snap-1.avro"))
	require.Nil(t, fs.getEntry(metaDir, "snap-2.avro"))
}
