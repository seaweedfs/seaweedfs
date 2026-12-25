package command

import (
	"archive/tar"
	"bytes"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"text/template"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

func TestExportDefaultFileNameKeepsOneExtension(t *testing.T) {
	saved := tarOutputFile
	oldTemplate := fileNameTemplate
	t.Cleanup(func() { tarOutputFile, fileNameTemplate = saved, oldTemplate })

	var buffer bytes.Buffer
	tarOutputFile = tar.NewWriter(&buffer)
	fileNameTemplate = template.Must(template.New("name").Parse(defaultFnFormat))
	if err := writeFile(7, &needle.Needle{Id: 1, Name: []byte("photo.jpg"), Data: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	header, err := tar.NewReader(&buffer).Next()
	if err != nil {
		t.Fatal(err)
	}
	if header.Name != "1_photo.jpg" {
		t.Errorf("tar member %q, want 1_photo.jpg", header.Name)
	}
}

func TestExportUnreadableNeedleBody(t *testing.T) {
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

			checkTestExport(t, dir, tc.limit, "", tc.wantStatus, bytes.Repeat([]byte{1}, 1000))
		})
	}
}

func TestExportDeletedFlagTarMembers(t *testing.T) {
	dir := t.TempDir()
	gone := needle.Needle{Id: 2, Data: []byte("gone")}
	old := needle.Needle{Id: 1, Data: []byte("old")}
	current := needle.Needle{Id: 1, Data: []byte("current")}
	writeTestVolume(t, dir, needle.GetCurrentVersion(), gone, old, current, needle.Needle{Id: 2})
	doFixOneVolume(dir, "fix_7", "fix", 7, true)

	saved := *showDeleted
	t.Cleanup(func() { *showDeleted = saved })
	*showDeleted = false
	checkTestExport(t, dir, 0, "", 0, current.Data)
	*showDeleted = true
	checkTestExport(t, dir, 0, "", 0, gone.Data, current.Data)
}

func TestExportDeletedFlagStillListsUnindexedRecords(t *testing.T) {
	saved, savedTar := *showDeleted, tarOutputFile
	t.Cleanup(func() { *showDeleted, tarOutputFile = saved, savedTar })
	*showDeleted, tarOutputFile = true, nil

	scanner := VolumeFileScanner4Export{needleMap: needle_map.NewMemDb(), version: needle.GetCurrentVersion()}
	defer scanner.needleMap.Close()
	if selected, _ := scanner.selectNeedle(&needle.Needle{Id: 1, Size: 10}, 8); !selected {
		t.Fatal("expected -deleted to include an unindexed record in listing mode")
	}
}

func TestExportNewerWithDamagedRecord(t *testing.T) {
	const cutoff = 3600
	since := time.Unix(cutoff, 0).In(localLocation).Format(timeFormat)
	later := needle.Needle{Id: 2, Data: []byte("later"), LastModified: cutoff + 1, Flags: needle.FlagHasLastModifiedDate}
	for _, tc := range []struct {
		name        string
		modified    uint64
		damageDate  bool
		wantStatus  int
		wantMembers [][]byte
	}{
		{"before cutoff", 0, false, 0, [][]byte{later.Data}},
		{"at cutoff", cutoff, false, 1, nil},
		{"unreadable date", 0, true, 1, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			first := needle.Needle{Id: 1, Data: []byte("first"), LastModified: tc.modified, Flags: needle.FlagHasLastModifiedDate}
			base, offsets := writeTestVolume(t, dir, needle.GetCurrentVersion(), first, later)
			doFixOneVolume(dir, "fix_7", "fix", 7, true)
			payload := offsets[0] + types.NeedleHeaderSize + types.DataSizeSize
			overwriteAt(t, base+".dat", payload, []byte{'X'})
			if tc.damageDate {
				// The extra name field leaves too few bytes for the declared timestamp.
				overwriteAt(t, base+".dat", payload+int64(len(first.Data)), []byte{needle.FlagHasName | needle.FlagHasLastModifiedDate})
			}
			checkTestExport(t, dir, 0, since, tc.wantStatus, tc.wantMembers...)
		})
	}
}

func checkTestExport(t *testing.T, dir string, maxEntries int, since string, wantStatus int, wantMembers ...[]byte) {
	t.Helper()
	oldDir, oldCollection, oldID := *export.dir, *export.collection, *export.volumeId
	oldOutput, oldLimit, oldStatus := *output, *limit, commandExitStatus
	oldTar, oldHeader, oldTemplate := tarOutputFile, tarHeader, fileNameTemplate
	oldNewer, oldTime, oldUnix := *newer, newerThan, newerThanUnix
	t.Cleanup(func() {
		*export.dir, *export.collection, *export.volumeId = oldDir, oldCollection, oldID
		*output, *limit, commandExitStatus = oldOutput, oldLimit, oldStatus
		tarOutputFile, tarHeader, fileNameTemplate = oldTar, oldHeader, oldTemplate
		*newer, newerThan, newerThanUnix = oldNewer, oldTime, oldUnix
	})

	*export.dir, *export.collection, *export.volumeId = dir, "fix", 7
	*output, *limit, commandExitStatus = filepath.Join(dir, "export.tar"), maxEntries, 0
	*newer, newerThanUnix = since, -1
	if !runExport(cmdExport, nil) {
		t.Fatal("export rejected test arguments")
	}
	if got := CommandExitStatus(); got != wantStatus {
		t.Errorf("exit status = %d, want %d", got, wantStatus)
	}
	f, err := os.Open(*output)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	r := tar.NewReader(f)
	for i, want := range wantMembers {
		if _, err := r.Next(); err != nil {
			t.Fatalf("member %d: %v", i, err)
		}
		got, err := io.ReadAll(r)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("member %d: got %d bytes, want %d bytes, error %v", i, len(got), len(want), err)
		}
	}
	if h, err := r.Next(); err != io.EOF {
		t.Fatalf("unexpected tar member: %+v, error %v", h, err)
	}
}

func TestExportDeletedFlagListsDeletedFilesAsDeleted(t *testing.T) {
	dir := t.TempDir()
	gone := needle.Needle{Id: 2, Data: []byte("gone")}
	old := needle.Needle{Id: 1, Data: []byte("old")}
	current := needle.Needle{Id: 1, Data: []byte("current")}
	writeTestVolume(t, dir, needle.GetCurrentVersion(), gone, old, current, needle.Needle{Id: 2})
	doFixOneVolume(dir, "fix_7", "fix", 7, true)

	oldDir, oldCollection, oldID := *export.dir, *export.collection, *export.volumeId
	oldOutput, oldTar, oldDeleted, oldStdout := *output, tarOutputFile, *showDeleted, os.Stdout
	t.Cleanup(func() {
		*export.dir, *export.collection, *export.volumeId = oldDir, oldCollection, oldID
		*output, tarOutputFile, *showDeleted, os.Stdout = oldOutput, oldTar, oldDeleted, oldStdout
	})
	*export.dir, *export.collection, *export.volumeId = dir, "fix", 7
	*output, tarOutputFile, *showDeleted = "", nil, true

	listing, err := os.Create(filepath.Join(dir, "listing"))
	if err != nil {
		t.Fatal(err)
	}
	defer listing.Close()
	os.Stdout = listing
	runExport(cmdExport, nil)
	os.Stdout = oldStdout

	out, err := os.ReadFile(listing.Name())
	if err != nil {
		t.Fatal(err)
	}
	var deleted []string
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n")[1:] {
		deleted = append(deleted, strings.Split(line, "\t")[7])
	}
	// the deleted file, the overwritten record, the current one, the tombstone
	if want := []string{"true", "false", "false", "true"}; !slices.Equal(deleted, want) {
		t.Errorf("deleted column = %q, want %q\n%s", deleted, want, out)
	}
}
