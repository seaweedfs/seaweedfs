package command

import (
	"archive/tar"
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

func TestExportUnreadableNeedleBody(t *testing.T) {
	oldDir, oldCollection, oldID := *export.dir, *export.collection, *export.volumeId
	oldOutput, oldLimit, oldStatus := *output, *limit, commandExitStatus
	oldTar, oldHeader, oldTemplate := tarOutputFile, tarHeader, fileNameTemplate
	t.Cleanup(func() {
		*export.dir, *export.collection, *export.volumeId = oldDir, oldCollection, oldID
		*output, *limit, commandExitStatus = oldOutput, oldLimit, oldStatus
		tarOutputFile, tarHeader, fileNameTemplate = oldTar, oldHeader, oldTemplate
	})

	for _, tc := range []struct {
		name       string
		indexLast  bool
		limit      int
		wantStatus int
	}{
		{"live record", true, 0, 1},
		{"past the requested limit", true, 1, 0},
		{"unindexed record", false, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			base, offsets := writeFixTestVolume(t, dir, 2, needle.GetCurrentVersion())
			doFixOneVolume(dir, "fix_7", "fix", 7, true)
			if !tc.indexLast {
				if err := os.Truncate(base+".idx", int64(types.NeedleMapEntrySize)); err != nil {
					t.Fatal(err)
				}
			}
			// The last record still has its complete header and declared size.
			if err := os.Truncate(base+".dat", offsets[1]+int64(types.NeedleHeaderSize)); err != nil {
				t.Fatal(err)
			}

			*export.dir, *export.collection, *export.volumeId = dir, "fix", 7
			*output, *limit, commandExitStatus = filepath.Join(dir, "export.tar"), tc.limit, 0
			runExport(cmdExport, nil)
			if got := CommandExitStatus(); got != tc.wantStatus {
				t.Errorf("exit status = %d, want %d", got, tc.wantStatus)
			}

			f, err := os.Open(*output)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			r := tar.NewReader(f)
			if _, err = r.Next(); err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(r)
			if err != nil || !bytes.Equal(got, bytes.Repeat([]byte{1}, 1000)) {
				t.Fatalf("first member: %d bytes, error %v", len(got), err)
			}
			if h, err := r.Next(); err != io.EOF {
				t.Fatalf("unexpected second member: %+v, error %v", h, err)
			}
		})
	}
}
