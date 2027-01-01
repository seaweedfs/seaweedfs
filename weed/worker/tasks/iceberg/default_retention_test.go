package iceberg

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_objectlock"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/stretchr/testify/require"
)

func putDefaultRetention(fs *fakeFilerServer, bucket, days string) {
	fs.putEntry(s3tables.TablesPath, bucket, &filer_pb.Entry{Name: bucket, IsDirectory: true, Extended: map[string][]byte{
		s3_constants.ExtObjectLockEnabledKey:     []byte(s3_constants.ObjectLockEnabled),
		s3_constants.ExtObjectLockDefaultModeKey: []byte(s3_constants.RetentionModeCompliance),
		s3_constants.ExtObjectLockDefaultDaysKey: []byte(days),
	}})
}

func TestSaveFilerFileUnderDefaultRetention(t *testing.T) {
	fs, client := startFakeFiler(t)
	volumeServer := startFakeVolumeServer(t)
	fs.enableAssign(volumeServer.hostPort(t))
	putDefaultRetention(fs, "lake", "30")
	const dir = "/buckets/lake/ns/tbl/data"

	for name, size := range map[string]int{"inline.avro": 10, "chunked.parquet": inlineContentLimit + 1} {
		require.NoError(t, saveFilerFile(context.Background(), client, dir, name, make([]byte, size)))
		entry := fs.getEntry(dir, name)
		require.True(t, s3_objectlock.EntryHasActiveLock(entry, time.Now().AddDate(0, 0, 29)), name)
		require.False(t, s3_objectlock.EntryHasActiveLock(entry, time.Now().AddDate(0, 0, 31)), name)
	}

	// A name that is written again holds the new content, with its own retention.
	putDefaultRetention(fs, "lake", "60")
	require.NoError(t, saveFilerFile(context.Background(), client, dir, "inline.avro", []byte("again")))
	entry := fs.getEntry(dir, "inline.avro")
	require.Equal(t, "again", string(entry.Content))
	require.True(t, s3_objectlock.EntryHasActiveLock(entry, time.Now().AddDate(0, 0, 59)))
}

// Every file an append writes is retained once it is committed, and none stays
// behind when the commit fails.
func TestAppendUnderDefaultRetention(t *testing.T) {
	for _, fails := range []bool{false, true} {
		f := newAppendFixture(t)
		putDefaultRetention(f.fs.fakeFilerServer, f.setup.BucketName, "30")
		metadataBefore := map[string]bool{}
		for _, entry := range f.fs.listDir(f.dir("metadata")) {
			metadataBefore[entry.Name] = true
		}
		w := f.writer(t)
		f.write(t, w, "a", 1<<20, entries(0, 2, appendDay)...)

		lost := errors.New("lost the lock")
		checks := 0
		committed, _, err := w.commit(context.Background(), f.setup.tablePath(), f.state(t).MetadataFileName,
			func(table.Metadata) error {
				if checks++; fails && checks == 2 {
					return lost
				}
				return nil
			},
			func(table.Metadata) (*tableAppend, error) { return &tableAppend{}, nil })

		written := f.fs.listDir(f.dir("data", "a"))
		for _, entry := range f.fs.listDir(f.dir("metadata")) {
			if !metadataBefore[entry.Name] {
				written = append(written, entry)
			}
		}
		if fails {
			require.ErrorIs(t, err, lost)
			require.Empty(t, written)
			continue
		}
		require.NoError(t, err)
		require.True(t, committed)
		// data file, manifest, manifest list, metadata
		require.Len(t, written, 4)
		for _, entry := range written {
			require.True(t, s3_objectlock.EntryHasActiveLock(entry, time.Now().AddDate(0, 0, 29)), entry.Name)
		}
	}
}
