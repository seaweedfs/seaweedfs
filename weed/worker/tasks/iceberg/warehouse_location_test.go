package iceberg

import (
	"context"
	"encoding/json"
	"path"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// A table whose record has a warehouse location and no metadata file yet is
// maintained in that directory, not at its name path.
func TestCompactTableAtWarehouseLocation(t *testing.T) {
	type row = struct {
		ID   int64
		Name string
	}
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "lake", Namespace: "ns", TableName: "t", DataPath: "ns/t-0cd81bca"}
	populateTableWithDeleteFiles(t, fs, setup, []struct {
		Name string
		Rows []row
	}{
		{"d1.parquet", []row{{1, "a"}}},
		{"d2.parquet", []row{{2, "b"}}},
	}, nil, nil)
	const warehouse = "s3://lake/ns/t-0cd81bca"
	nsPath := path.Join(s3tables.TablesPath, setup.BucketName, setup.Namespace)
	var record map[string]json.RawMessage
	if err := json.Unmarshal(fs.getEntry(nsPath, setup.TableName).Extended[s3tables.ExtendedKeyMetadata], &record); err != nil {
		t.Fatal(err)
	}
	delete(record, "metadataLocation")
	record["warehouseLocation"] = json.RawMessage(`"` + warehouse + `"`)
	xattr, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	fs.putEntry(nsPath, setup.TableName, &filer_pb.Entry{Name: setup.TableName, IsDirectory: true, Extended: map[string][]byte{
		s3tables.ExtendedKeyMetadata:        xattr,
		s3tables.ExtendedKeyMetadataVersion: metadataVersionXattr(1),
	}})

	config := Config{TargetFileSizeBytes: 256 << 20, MinInputFiles: 2, MaxCommitRetries: 3, Operations: "compact"}
	if !detectsMaintenance(t, client, config) {
		t.Fatal("two files can be merged, but detection found no work")
	}
	result, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), config, nil)
	if err != nil || !strings.Contains(result, "compacted 2 files into 1") {
		t.Fatalf("compactDataFiles = %q, %v", result, err)
	}

	state, err := loadCurrentMetadata(context.Background(), client, setup.BucketName, setup.tablePath())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(state.MetadataLocation, warehouse+"/metadata/") || state.Metadata.Location() != warehouse {
		t.Errorf("committed %s located at %s, want both under %s", state.MetadataLocation, state.Metadata.Location(), warehouse)
	}
	data, _ := liveFiles(t, client, setup)
	if len(data) != 1 || !strings.HasPrefix(data[0].FilePath(), warehouse+"/data/") {
		t.Errorf("live files = %v, want one under %s", data, warehouse)
	}
	for _, dir := range []string{"data", "metadata"} {
		if written := fs.listDir(path.Join(nsPath, setup.TableName, dir)); len(written) != 0 {
			t.Errorf("wrote %d files to the %s directory of the name path", len(written), dir)
		}
	}
}
