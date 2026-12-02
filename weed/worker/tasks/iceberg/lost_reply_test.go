package iceberg

import (
	"context"
	"errors"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// A maintenance commit whose table update applied but whose reply was lost
// keeps everything it wrote: the table now references it.
func TestMaintenanceKeepsWhatAnUnansweredCommitReferences(t *testing.T) {
	for _, c := range []struct {
		name  string
		setup func(*testing.T, *fakeFilerServer) tableSetup
		run   func(*Handler, filer_pb.SeaweedFilerClient, tableSetup) error
	}{
		{
			name: "compaction",
			setup: func(t *testing.T, fs *fakeFilerServer) tableSetup {
				setup := tableSetup{BucketName: "tb", Namespace: "ns", TableName: "tbl"}
				populateBoundedTable(t, fs, setup, []boundedFile{
					{Name: "hi.parquet", IDs: []int64{3, 4}, Lower: 3, Upper: 4},
					{Name: "lo.parquet", IDs: []int64{1, 2}, Lower: 1, Upper: 2},
				})
				return setup
			},
			run: func(h *Handler, client filer_pb.SeaweedFilerClient, setup tableSetup) error {
				config := Config{TargetFileSizeBytes: 256 * 1024 * 1024, MinInputFiles: 2, MaxCommitRetries: 3}
				_, _, err := h.compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), config, nil)
				return err
			},
		},
		{
			name:  "manifest rewrite",
			setup: populateSmallManifests,
			run: func(h *Handler, client filer_pb.SeaweedFilerClient, setup tableSetup) error {
				_, _, err := h.rewriteManifests(context.Background(), client, setup.BucketName, setup.tablePath(), Config{MinInputFiles: 3, MaxCommitRetries: 3})
				return err
			},
		},
		{
			name:  "delete rewrite",
			setup: populateTwoPositionDeleteFiles,
			run: func(h *Handler, client filer_pb.SeaweedFilerClient, setup tableSetup) error {
				_, _, err := h.rewritePositionDeleteFiles(context.Background(), client, setup.BucketName, setup.tablePath(), twoDeleteFilesRewriteConfig)
				return err
			},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			fs, client := startFakeFiler(t)
			setup := c.setup(t, fs)
			before, err := loadCurrentMetadata(context.Background(), client, setup.BucketName, setup.tablePath())
			if err != nil {
				t.Fatal(err)
			}
			fs.loseUpdateReply = true
			if err := c.run(NewHandler(nil), client, setup); !errors.Is(err, errCommitOutcomeUnknown) {
				t.Fatalf("got %v, want the unanswered commit's error", err)
			}
			state, err := loadCurrentMetadata(context.Background(), client, setup.BucketName, setup.tablePath())
			if err != nil {
				t.Fatal(err)
			}
			snapshot := state.Metadata.CurrentSnapshot()
			if snapshot == nil || snapshot.SnapshotID == before.Metadata.CurrentSnapshot().SnapshotID {
				t.Fatal("the commit did not land, so the test proves nothing")
			}
			assertCommittedSnapshotReadable(t, client, setup, state)
		})
	}
}

// assertCommittedSnapshotReadable checks the files a reader of the current
// snapshot opens: its metadata file, manifest list, manifests, and the files
// the snapshot added.
func assertCommittedSnapshotReadable(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup, state *tableState) {
	t.Helper()
	ctx := context.Background()
	open := func(what, location string) []byte {
		t.Helper()
		data, err := loadFileByIcebergPath(ctx, client, setup.BucketName, state.DataPath, location)
		if err != nil {
			t.Fatalf("%s %s: %v", what, location, err)
		}
		return data
	}
	open("metadata file", state.MetadataLocation)
	snapshot := state.Metadata.CurrentSnapshot()
	manifests, err := s3tables.ReadManifestList(open("manifest list", snapshot.ManifestList))
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range manifests {
		entries, err := s3tables.ReadManifest(mf, open("manifest", mf.FilePath()), true, specByID(state.Metadata), state.Metadata.CurrentSchema())
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			if entry.Status() == iceberg.EntryStatusADDED && entry.SnapshotID() == snapshot.SnapshotID {
				open("added file", entry.DataFile().FilePath())
			}
		}
	}
}
