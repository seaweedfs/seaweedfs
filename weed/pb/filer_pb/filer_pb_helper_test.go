package filer_pb

import (
	"errors"
	"os"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

func TestMetadataEventUpdateOrRename(t *testing.T) {
	for _, tc := range []struct {
		name, parent, newName string
		wantRename            bool
	}{
		{"omitted parent", "", "file", false},
		{"explicit parent", "/src", "file", false},
		{"new name without parent", "", "renamed", true},
		{"new parent with same name", "/dst", "file", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			event := &SubscribeMetadataResponse{
				Directory: "/src",
				EventNotification: &EventNotification{
					OldEntry:      &Entry{Name: "file"},
					NewEntry:      &Entry{Name: tc.newName},
					NewParentPath: tc.parent,
				},
			}
			if got := IsRename(event); got != tc.wantRename {
				t.Errorf("IsRename = %v, want %v", got, tc.wantRename)
			}
			if got := IsUpdate(event); got != !tc.wantRename {
				t.Errorf("IsUpdate = %v, want %v", got, !tc.wantRename)
			}
		})
	}
}

func TestAssignVolumeResponseError(t *testing.T) {
	if err := AssignVolumeResponseError(&AssignVolumeResponse{FileId: "3,01"}); err != nil {
		t.Fatalf("success response: err = %v, want nil", err)
	}

	// A filer that predates error_code: the text survives, no sentinel is implied.
	err := AssignVolumeResponseError(&AssignVolumeResponse{Error: "assign volume: no free volumes"})
	if err == nil || err.Error() != "assign volume: no free volumes" {
		t.Fatalf("uncoded response: err = %v, want the filer's text", err)
	}
	if errors.Is(err, ErrReadOnly) {
		t.Fatal("uncoded response must not match ErrReadOnly")
	}

	msg := "assign volume: read only: /buckets/b (e.g. bucket over quota)"
	err = AssignVolumeResponseError(&AssignVolumeResponse{Error: msg, ErrorCode: FilerError_READ_ONLY})
	if !errors.Is(err, ErrReadOnly) {
		t.Fatalf("READ_ONLY response: err = %v, want ErrReadOnly", err)
	}
	if err.Error() != msg {
		t.Fatalf("READ_ONLY response: message = %q, want %q", err.Error(), msg)
	}
}

func TestIsDirectoryKeyObject(t *testing.T) {
	chunk := []*FileChunk{{FileId: "1,01", Size: 75}}

	cases := []struct {
		name string
		e    *Entry
		want bool
	}{
		{"plain directory", &Entry{IsDirectory: true, Attributes: &FuseAttributes{}}, false},
		{"directory marker with mime", &Entry{IsDirectory: true, Attributes: &FuseAttributes{Mime: "application/octet-stream"}}, true},
		{"directory promoted from file keeps chunks", &Entry{IsDirectory: true, Attributes: &FuseAttributes{}, Chunks: chunk}, true},
		{"directory promoted from small file keeps content", &Entry{IsDirectory: true, Attributes: &FuseAttributes{}, Content: []byte("abc")}, true},
		{"directory promoted from remote-tiered file", &Entry{IsDirectory: true, Attributes: &FuseAttributes{}, RemoteEntry: &RemoteEntry{RemoteSize: 100}}, true},
		{"directory with chunks and nil attributes", &Entry{IsDirectory: true, Chunks: chunk}, true},
		{"regular file with chunks", &Entry{IsDirectory: false, Attributes: &FuseAttributes{}, Chunks: chunk}, false},
		{"remote mount directory has no remote size", &Entry{IsDirectory: true, Attributes: &FuseAttributes{}, RemoteEntry: &RemoteEntry{StorageName: "s3"}}, false},
		{"empty prefix object has only the mark", &Entry{IsDirectory: true, Attributes: &FuseAttributes{}, Extended: map[string][]byte{s3_constants.SeaweedFSPrefixObject: []byte("true")}}, true},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := c.e.IsDirectoryKeyObject(); got != c.want {
				t.Errorf("IsDirectoryKeyObject() = %v, want %v", got, c.want)
			}
		})
	}
}

func TestIsVersionsFolder(t *testing.T) {
	folder := func(mime string, keys ...string) *Entry {
		e := &Entry{IsDirectory: true, Attributes: &FuseAttributes{Mime: mime}, Extended: map[string][]byte{}}
		for _, key := range keys {
			e.Extended[key] = []byte("x")
		}
		return e
	}
	pointer := []string{s3_constants.ExtLatestVersionIdKey, s3_constants.ExtLatestVersionFileNameKey, s3_constants.ExtLatestVersionETagKey}
	withContent := folder(s3_constants.FolderMimeType)
	withContent.Content = []byte("abc")

	cases := []struct {
		name                string
		e                   *Entry
		want, wantIfHeldOne bool
	}{
		{"nothing there", nil, false, false},
		{"file", &Entry{Attributes: &FuseAttributes{}}, false, false},
		{"folder", folder(""), true, true},
		{"folder with a pointer", folder("", pointer...), true, true},
		{"folder of 3.98 to 4.03", folder(s3_constants.FolderMimeType), false, true},
		{"folder of 3.98 to 4.03 with a pointer", folder(s3_constants.FolderMimeType, pointer...), false, true},
		{"marker", folder(s3_constants.FolderMimeType, s3_constants.ExtETagKey), false, false},
		{"marker with a pointer", folder(s3_constants.FolderMimeType, append(pointer, s3_constants.ExtAmzOwnerKey)...), false, false},
		{"marker with a retention only", folder(s3_constants.FolderMimeType, s3_constants.ExtRetentionUntilDateKey), false, false},
		{"marker with a type of its own", folder("text/plain"), false, false},
		{"marker with content", withContent, false, false},
		{"empty prefix object", folder("", s3_constants.SeaweedFSPrefixObject), false, false},
		{"namespace named like a folder of versions", folder("", s3_constants.ExtS3TablesPrefix+"metadata"), false, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := c.e.IsVersionsFolder(false); got != c.want {
				t.Errorf("IsVersionsFolder(false) = %v, want %v", got, c.want)
			}
			if got := c.e.IsVersionsFolder(true); got != c.wantIfHeldOne {
				t.Errorf("IsVersionsFolder(true) = %v, want %v", got, c.wantIfHeldOne)
			}
		})
	}
}

// A promotion before promotions were marked left the file's data on the directory.
// A directory has no chunks of its own, so chunks are the object of the key without
// the slash, as the mark says on a promotion since. Inline content stays ambiguous,
// since a "dir/" marker keeps its body there too, and data kept only remotely is not
// taken off a directory when its object is removed, so neither counts.
func TestIsPrefixObject(t *testing.T) {
	chunk := []*FileChunk{{FileId: "1,01", Size: 75}}
	mark := map[string][]byte{s3_constants.SeaweedFSPrefixObject: []byte("true")}

	cases := []struct {
		name string
		e    *Entry
		want bool
	}{
		{"marked directory", &Entry{IsDirectory: true, Attributes: &FuseAttributes{}, Extended: mark}, true},
		{"directory promoted from file keeps chunks", &Entry{IsDirectory: true, Attributes: &FuseAttributes{}, Chunks: chunk}, true},
		{"plain directory", &Entry{IsDirectory: true, Attributes: &FuseAttributes{}}, false},
		{"directory promoted from remote-tiered file", &Entry{IsDirectory: true, Attributes: &FuseAttributes{}, RemoteEntry: &RemoteEntry{RemoteSize: 100}}, false},
		{"directory marker with mime", &Entry{IsDirectory: true, Attributes: &FuseAttributes{Mime: "application/x-directory"}}, false},
		{"directory marker with a body", &Entry{IsDirectory: true, Attributes: &FuseAttributes{Mime: "text/plain"}, Content: []byte("abc")}, false},
		{"remote mount directory has no remote size", &Entry{IsDirectory: true, Attributes: &FuseAttributes{}, RemoteEntry: &RemoteEntry{StorageName: "s3"}}, false},
		{"regular file with chunks", &Entry{Attributes: &FuseAttributes{}, Chunks: chunk}, false},
		{"marked file", &Entry{Attributes: &FuseAttributes{}, Extended: mark}, false},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := c.e.IsPrefixObject(); got != c.want {
				t.Errorf("IsPrefixObject() = %v, want %v", got, c.want)
			}
		})
	}
}

func TestMarkPrefixObject(t *testing.T) {
	entry := &Entry{Name: "foo", Attributes: &FuseAttributes{FileMode: 0644}}

	if entry.IsPrefixObject() {
		t.Fatal("a file is not a prefix object")
	}

	entry.MarkPrefixObject()

	if !entry.IsDirectory || !entry.IsPrefixObject() {
		t.Errorf("MarkPrefixObject() left %+v", entry)
	}
	// The filer derives the entry type from the mode, so the directory bit has to be
	// on it for the store to keep this as a directory.
	if mode := os.FileMode(entry.Attributes.FileMode); mode&os.ModeDir == 0 || mode.Perm()&0111 != 0111 {
		t.Errorf("FileMode = %v, want a traversable directory", mode)
	}

	// A directory the mark was stripped from is a plain directory again.
	delete(entry.Extended, s3_constants.SeaweedFSPrefixObject)
	if entry.IsPrefixObject() || entry.IsDirectoryKeyObject() {
		t.Error("a demoted directory names no key")
	}
}

// A symlink copied onto a key other keys are nested under becomes that
// directory's prefix object. The directory keeps no other type bit: with the
// symlink's as well, a mount shows it as a regular file.
func TestMarkPrefixObjectDropsOtherTypeBits(t *testing.T) {
	entry := &Entry{Name: "foo", Attributes: &FuseAttributes{FileMode: uint32(os.ModeSymlink | 0660), SymlinkTarget: "bar"}}
	entry.MarkPrefixObject()
	if mode := os.FileMode(entry.Attributes.FileMode); mode != os.ModeDir|0771 {
		t.Errorf("FileMode = %v, want %v", mode, os.ModeDir|0771)
	}
	if target := entry.Attributes.SymlinkTarget; target != "" {
		t.Errorf("SymlinkTarget = %q, want none on a directory", target)
	}
}
