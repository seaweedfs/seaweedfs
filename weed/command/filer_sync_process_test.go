package command

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink/localsink"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

var _ sink.ReplicationSink = (*recordingSyncSink)(nil)

type recordingSyncSink struct {
	deleteKeys  []string
	createKeys  []string
	updateKeys  []string
	incremental bool
	// updateFoundExisting is what UpdateEntry reports; false exercises the
	// delete-then-create fallback for an in-place update missing on the sink.
	updateFoundExisting bool
	// ordered records the sink method names in call order so tests can assert
	// create-before-delete sequencing.
	ordered []string
}

func (s *recordingSyncSink) GetName() string { return "recording" }
func (s *recordingSyncSink) Initialize(util.Configuration, string) error {
	return nil
}
func (s *recordingSyncSink) DeleteEntry(key string, isDirectory, deleteIncludeChunks bool, signatures []int32) error {
	s.deleteKeys = append(s.deleteKeys, key)
	s.ordered = append(s.ordered, "delete")
	return nil
}
func (s *recordingSyncSink) CreateEntry(key string, entry *filer_pb.Entry, signatures []int32) error {
	s.createKeys = append(s.createKeys, key)
	s.ordered = append(s.ordered, "create")
	return nil
}
func (s *recordingSyncSink) UpdateEntry(key string, oldEntry *filer_pb.Entry, newParentPath string, newEntry *filer_pb.Entry, deleteIncludeChunks bool, signatures []int32) (bool, error) {
	s.updateKeys = append(s.updateKeys, key)
	s.ordered = append(s.ordered, "update")
	return s.updateFoundExisting, nil
}

func equalSyncStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
func (s *recordingSyncSink) GetSinkToDirectory() string         { return "/dest" }
func (s *recordingSyncSink) GetDestinationIdentity() string     { return "/dest" }
func (s *recordingSyncSink) SetSourceFiler(*source.FilerSource) {}
func (s *recordingSyncSink) IsIncremental() bool                { return s.incremental }

// TestDestKeyPreservesColonForNonLocalSink guards against the command layer
// stripping colons from keys destined for non-local sinks. Colon
// sanitization belongs to the local filesystem sink only.
func TestDestKeyPreservesColonForNonLocalSink(t *testing.T) {
	t.Run("non-incremental", func(t *testing.T) {
		got := destKey(&recordingSyncSink{}, "/backup", "/src", util.FullPath("/src/2024:01:02/file:name.txt"), 0)
		want := "/backup/2024:01:02/file:name.txt"
		if got != want {
			t.Errorf("destKey() = %q, want %q", got, want)
		}
	})
	t.Run("incremental", func(t *testing.T) {
		got := destKey(&recordingSyncSink{incremental: true}, "/backup", "/src", util.FullPath("/src/file:name.txt"), 0)
		// the date partition varies by timezone; assert the colon-bearing name survives.
		if !strings.HasPrefix(got, "/backup/") || !strings.HasSuffix(got, "/file:name.txt") {
			t.Errorf("destKey() = %q, want /backup/<date>/file:name.txt with colon preserved", got)
		}
	})
}

// movingSyncSink is a recordingSyncSink that also implements sink.EntryMover,
// modeling a sink (like the filer) with a native atomic move.
type movingSyncSink struct {
	*recordingSyncSink
	moveOldKeys []string
	moveNewKeys []string
}

var _ sink.EntryMover = (*movingSyncSink)(nil)

func (s *movingSyncSink) MoveEntry(oldKey, newKey string, oldEntry, newEntry *filer_pb.Entry, signatures []int32) error {
	s.moveOldKeys = append(s.moveOldKeys, oldKey)
	s.moveNewKeys = append(s.moveNewKeys, newKey)
	s.ordered = append(s.ordered, "move")
	return nil
}

func TestPathIsEqualOrUnderUsesDirectoryBoundaries(t *testing.T) {
	tests := []struct {
		name      string
		candidate string
		other     string
		expected  bool
	}{
		{name: "equal", candidate: "/foo", other: "/foo", expected: true},
		{name: "descendant", candidate: "/foo/bar", other: "/foo", expected: true},
		{name: "sibling prefix", candidate: "/foobar/bar", other: "/foo", expected: false},
		{name: "root", candidate: "/foo/bar", other: "/", expected: true},
		{name: "empty", candidate: "", other: "/foo", expected: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := util.IsEqualOrUnder(tt.candidate, tt.other); got != tt.expected {
				t.Fatalf("IsEqualOrUnder(%q, %q) = %v, want %v", tt.candidate, tt.other, got, tt.expected)
			}
		})
	}
}

func TestMatchesExcludePathUsesDirectoryBoundaries(t *testing.T) {
	if !matchesExcludePath("/tmp", []string{"/tmp"}) {
		t.Fatal("expected exact directory match to be excluded")
	}
	if !matchesExcludePath("/tmp/sub", []string{"/tmp"}) {
		t.Fatal("expected descendant directory to be excluded")
	}
	if matchesExcludePath("/tmp2/sub", []string{"/tmp"}) {
		t.Fatal("did not expect sibling directory to be excluded")
	}
}

// A combined rename event (old and new both under sourcePath, doDeleteFiles=true)
// creates at the new key then deletes the old key — never UpdateEntry.
func TestGenProcessFunctionRenameCreatesThenDeletes(t *testing.T) {
	dataSink := &recordingSyncSink{}
	processFn := genProcessFunction("/foo", "/dest", nil, nil, nil, nil, dataSink, true, false)

	err := processFn(&filer_pb.SubscribeMetadataResponse{
		Directory: "/foo/dir",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "old.txt"},
			NewEntry:      &filer_pb.Entry{Name: "new.txt"},
			NewParentPath: "/foo/dir",
		},
	})
	if err != nil {
		t.Fatalf("processFn rename: %v", err)
	}

	if len(dataSink.updateKeys) != 0 {
		t.Fatalf("expected rename to bypass UpdateEntry, got %v", dataSink.updateKeys)
	}
	if len(dataSink.createKeys) != 1 || dataSink.createKeys[0] != "/dest/dir/new.txt" {
		t.Fatalf("create keys = %v, want [/dest/dir/new.txt]", dataSink.createKeys)
	}
	if len(dataSink.deleteKeys) != 1 || dataSink.deleteKeys[0] != "/dest/dir/old.txt" {
		t.Fatalf("delete keys = %v, want [/dest/dir/old.txt]", dataSink.deleteKeys)
	}
	if got, want := dataSink.ordered, []string{"create", "delete"}; !equalSyncStrings(got, want) {
		t.Fatalf("call order = %v, want create before delete %v", got, want)
	}
}

func TestGenProcessFunctionRemoteOnlyRenameKeepsOldBackup(t *testing.T) {
	dir := t.TempDir()
	old := filepath.Join(dir, "old")
	if err := os.WriteFile(old, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	dst := &localsink.LocalSink{Dir: dir}
	process := genProcessFunction("/src", dir, nil, nil, nil, nil, dst, true, false)
	err := process(&filer_pb.SubscribeMetadataResponse{
		Directory: "/src",
		EventNotification: &filer_pb.EventNotification{
			OldEntry: &filer_pb.Entry{Name: "old"},
			NewEntry: &filer_pb.Entry{
				Name:        "new",
				Attributes:  &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 4},
				RemoteEntry: &filer_pb.RemoteEntry{RemoteSize: 4},
			},
			NewParentPath: "/src",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(old); err != nil || string(got) != "keep" {
		t.Fatalf("old backup = %q, %v, want keep", got, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "new")); !os.IsNotExist(err) {
		t.Fatalf("expected no placeholder at new name, got %v", err)
	}
}

type guardedRenameSink struct {
	recordingSyncSink
	sourcePath util.FullPath
	targetKey  string
	deletedAt  int64
}

func (s *guardedRenameSink) CreateRenameTarget(key string, sourcePath util.FullPath, entry *filer_pb.Entry, signatures []int32) error {
	s.sourcePath, s.targetKey = sourcePath, key
	s.ordered = append(s.ordered, "guard")
	return nil // already superseded
}

func (s *guardedRenameSink) DeleteEntryVersion(key string, old *filer_pb.Entry, tsNs int64, deleteChunks bool, signatures []int32) error {
	s.deletedAt = tsNs
	return s.DeleteEntry(key, old.IsDirectory, deleteChunks, signatures)
}

func TestGenProcessFunctionRenameRetriesDeleteAfterSupersededTarget(t *testing.T) {
	dst := &guardedRenameSink{}
	process := genProcessFunction("/foo", "/dest", nil, nil, nil, nil, dst, true, false)
	err := process(&filer_pb.SubscribeMetadataResponse{
		Directory: "/foo/dir", MutationTsNs: 100, TsNs: 200,
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "old"},
			NewEntry:      &filer_pb.Entry{Name: "new"},
			NewParentPath: "/foo/other",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if dst.sourcePath != "/foo/other/new" || dst.targetKey != "/dest/other/new" {
		t.Fatalf("guard got source %q, target %q", dst.sourcePath, dst.targetKey)
	}
	if !equalSyncStrings(dst.ordered, []string{"guard", "delete"}) ||
		!equalSyncStrings(dst.deleteKeys, []string{"/dest/dir/old"}) || dst.deletedAt != 100 {
		t.Fatalf("calls %v, deletes %v at %d", dst.ordered, dst.deleteKeys, dst.deletedAt)
	}
}

// A sink with a native move relocates a rename via MoveEntry, not create-then-delete.
func TestGenProcessFunctionRenameUsesMoveEntryWhenSupported(t *testing.T) {
	dataSink := &movingSyncSink{recordingSyncSink: &recordingSyncSink{}}
	processFn := genProcessFunction("/foo", "/dest", nil, nil, nil, nil, dataSink, true, false)

	err := processFn(&filer_pb.SubscribeMetadataResponse{
		Directory: "/foo/dir",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "old.txt"},
			NewEntry:      &filer_pb.Entry{Name: "new.txt"},
			NewParentPath: "/foo/dir",
		},
	})
	if err != nil {
		t.Fatalf("processFn rename via mover: %v", err)
	}

	if len(dataSink.moveOldKeys) != 1 || dataSink.moveOldKeys[0] != "/dest/dir/old.txt" || dataSink.moveNewKeys[0] != "/dest/dir/new.txt" {
		t.Fatalf("move old=%v new=%v, want one move /dest/dir/old.txt => /dest/dir/new.txt", dataSink.moveOldKeys, dataSink.moveNewKeys)
	}
	if len(dataSink.createKeys) != 0 || len(dataSink.deleteKeys) != 0 || len(dataSink.updateKeys) != 0 {
		t.Fatalf("native move must not create/delete/update: creates=%v deletes=%v updates=%v", dataSink.createKeys, dataSink.deleteKeys, dataSink.updateKeys)
	}
}

// With deletes disabled (backup/incremental), even a mover keeps the old entry:
// it creates the new one and does not move or delete the old.
func TestGenProcessFunctionRenameMoverKeepsOldWhenDeletesDisabled(t *testing.T) {
	dataSink := &movingSyncSink{recordingSyncSink: &recordingSyncSink{}}
	processFn := genProcessFunction("/foo", "/dest", nil, nil, nil, nil, dataSink, false, false)

	err := processFn(&filer_pb.SubscribeMetadataResponse{
		Directory: "/foo/dir",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "old.txt"},
			NewEntry:      &filer_pb.Entry{Name: "new.txt"},
			NewParentPath: "/foo/dir",
		},
	})
	if err != nil {
		t.Fatalf("processFn rename (no delete) via mover: %v", err)
	}

	if len(dataSink.createKeys) != 1 || dataSink.createKeys[0] != "/dest/dir/new.txt" {
		t.Fatalf("create keys = %v, want [/dest/dir/new.txt]", dataSink.createKeys)
	}
	if len(dataSink.moveOldKeys) != 0 || len(dataSink.deleteKeys) != 0 {
		t.Fatalf("deletes-disabled rename must keep old: moves=%v deletes=%v", dataSink.moveOldKeys, dataSink.deleteKeys)
	}
}

// An in-place update (same dir + same name) must route to UpdateEntry, never the
// rename create-then-delete path — otherwise it would delete the key it just wrote.
func TestGenProcessFunctionInPlaceUpdateUsesUpdateEntry(t *testing.T) {
	t.Run("explicit parent", func(t *testing.T) { checkInPlaceUpdate(t, "/foo/dir") })
	t.Run("omitted parent", func(t *testing.T) { checkInPlaceUpdate(t, "") })
}

func checkInPlaceUpdate(t *testing.T, newParentPath string) {
	t.Helper()
	dataSink := &recordingSyncSink{updateFoundExisting: true}
	processFn := genProcessFunction("/foo", "/dest", nil, nil, nil, nil, dataSink, true, false)

	err := processFn(&filer_pb.SubscribeMetadataResponse{
		Directory: "/foo/dir",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "file.txt"},
			NewEntry:      &filer_pb.Entry{Name: "file.txt"},
			NewParentPath: newParentPath,
		},
	})
	if err != nil {
		t.Fatalf("processFn in-place update: %v", err)
	}

	if len(dataSink.updateKeys) != 1 || dataSink.updateKeys[0] != "/dest/dir/file.txt" {
		t.Fatalf("update keys = %v, want [/dest/dir/file.txt] (calls=%v creates=%v deletes=%v)",
			dataSink.updateKeys, dataSink.ordered, dataSink.createKeys, dataSink.deleteKeys)
	}
	if len(dataSink.createKeys) != 0 || len(dataSink.deleteKeys) != 0 {
		t.Fatalf("in-place update must not create or delete: creates=%v deletes=%v", dataSink.createKeys, dataSink.deleteKeys)
	}
}

// When an in-place update finds no existing entry on the sink, it falls back to
// delete-then-create on the same key — and must delete before create, or the
// recreated entry would be removed.
func TestGenProcessFunctionInPlaceUpdateFallbackDeletesBeforeCreate(t *testing.T) {
	dataSink := &recordingSyncSink{updateFoundExisting: false}
	processFn := genProcessFunction("/foo", "/dest", nil, nil, nil, nil, dataSink, true, false)

	err := processFn(&filer_pb.SubscribeMetadataResponse{
		Directory: "/foo/dir",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "file.txt"},
			NewEntry:      &filer_pb.Entry{Name: "file.txt"},
			NewParentPath: "/foo/dir",
		},
	})
	if err != nil {
		t.Fatalf("processFn in-place update fallback: %v", err)
	}

	if got, want := dataSink.ordered, []string{"update", "delete", "create"}; !equalSyncStrings(got, want) {
		t.Fatalf("call order = %v, want %v", got, want)
	}
	if len(dataSink.deleteKeys) != 1 || dataSink.deleteKeys[0] != "/dest/dir/file.txt" ||
		len(dataSink.createKeys) != 1 || dataSink.createKeys[0] != "/dest/dir/file.txt" {
		t.Fatalf("fallback keys: deletes=%v creates=%v, want both [/dest/dir/file.txt]", dataSink.deleteKeys, dataSink.createKeys)
	}
}

// A directory missing on the sink is created without a delete: a child copied
// concurrently may have created it, and a recursive delete would drop that child.
func TestGenProcessFunctionInPlaceDirUpdateFallbackDoesNotDelete(t *testing.T) {
	for _, parent := range []string{"/foo", ""} {
		dataSink := &recordingSyncSink{updateFoundExisting: false}
		processFn := genProcessFunction("/foo", "/dest", nil, nil, nil, nil, dataSink, true, false)

		err := processFn(&filer_pb.SubscribeMetadataResponse{
			Directory: "/foo",
			EventNotification: &filer_pb.EventNotification{
				OldEntry:      &filer_pb.Entry{Name: "dir", IsDirectory: true},
				NewEntry:      &filer_pb.Entry{Name: "dir", IsDirectory: true},
				NewParentPath: parent,
			},
		})
		if err != nil {
			t.Fatalf("parent %q: %v", parent, err)
		}
		if got, want := dataSink.ordered, []string{"update", "create"}; !equalSyncStrings(got, want) {
			t.Fatalf("parent %q: call order = %v, want %v", parent, got, want)
		}
		if len(dataSink.createKeys) != 1 || dataSink.createKeys[0] != "/dest/dir" {
			t.Fatalf("parent %q: creates = %v, want [/dest/dir]", parent, dataSink.createKeys)
		}
	}
}

// With deletes disabled (e.g. incremental backup), a rename creates the new
// entry only — the old key is left in place.
func TestGenProcessFunctionRenameCreateOnlyWhenDeletesDisabled(t *testing.T) {
	dataSink := &recordingSyncSink{}
	processFn := genProcessFunction("/foo", "/dest", nil, nil, nil, nil, dataSink, false, false)

	err := processFn(&filer_pb.SubscribeMetadataResponse{
		Directory: "/foo/dir",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "old.txt"},
			NewEntry:      &filer_pb.Entry{Name: "new.txt"},
			NewParentPath: "/foo/dir",
		},
	})
	if err != nil {
		t.Fatalf("processFn rename (no delete): %v", err)
	}

	if len(dataSink.createKeys) != 1 || dataSink.createKeys[0] != "/dest/dir/new.txt" {
		t.Fatalf("create keys = %v, want [/dest/dir/new.txt]", dataSink.createKeys)
	}
	if len(dataSink.deleteKeys) != 0 || len(dataSink.updateKeys) != 0 {
		t.Fatalf("unexpected delete/update calls: deletes=%v updates=%v", dataSink.deleteKeys, dataSink.updateKeys)
	}
}

func TestGenProcessFunctionRenameToSiblingPrefixBecomesDelete(t *testing.T) {
	dataSink := &recordingSyncSink{}
	processFn := genProcessFunction("/foo", "/dest", nil, nil, nil, nil, dataSink, true, false)

	err := processFn(&filer_pb.SubscribeMetadataResponse{
		Directory: "/foo/dir",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "file.txt"},
			NewEntry:      &filer_pb.Entry{Name: "file.txt"},
			NewParentPath: "/foobar/dir",
		},
	})
	if err != nil {
		t.Fatalf("processFn rename to sibling prefix: %v", err)
	}

	if len(dataSink.deleteKeys) != 1 || dataSink.deleteKeys[0] != "/dest/dir/file.txt" {
		t.Fatalf("delete keys = %v, want [/dest/dir/file.txt]", dataSink.deleteKeys)
	}
	if len(dataSink.createKeys) != 0 || len(dataSink.updateKeys) != 0 {
		t.Fatalf("unexpected create/update calls: creates=%v updates=%v", dataSink.createKeys, dataSink.updateKeys)
	}
}

func TestGenProcessFunctionRenameFromExcludedDirBecomesCreate(t *testing.T) {
	dataSink := &recordingSyncSink{}
	processFn := genProcessFunction("/foo", "/dest", []string{"/foo/excluded"}, nil, nil, nil, dataSink, true, false)

	err := processFn(&filer_pb.SubscribeMetadataResponse{
		Directory: "/foo/excluded",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "file.txt"},
			NewEntry:      &filer_pb.Entry{Name: "file.txt"},
			NewParentPath: "/foo/live",
		},
	})
	if err != nil {
		t.Fatalf("processFn rename from excluded dir: %v", err)
	}

	if len(dataSink.createKeys) != 1 || dataSink.createKeys[0] != "/dest/live/file.txt" {
		t.Fatalf("create keys = %v, want [/dest/live/file.txt]", dataSink.createKeys)
	}
	if len(dataSink.deleteKeys) != 0 || len(dataSink.updateKeys) != 0 {
		t.Fatalf("unexpected delete/update calls: deletes=%v updates=%v", dataSink.deleteKeys, dataSink.updateKeys)
	}
}

func TestGenProcessFunctionLocalSinkStaysInsideTarget(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "backup")
	dataSink := &localsink.LocalSink{Dir: target}
	dataSink.SetSourceFiler(&source.FilerSource{})
	processFn := genProcessFunction("/", target, nil, nil, nil, nil, dataSink, true, false)

	for _, dir := range []string{"/safe", "/../escape"} {
		err := processFn(&filer_pb.SubscribeMetadataResponse{
			Directory: dir,
			EventNotification: &filer_pb.EventNotification{
				NewParentPath: dir,
				NewEntry: &filer_pb.Entry{
					Name:       "marker.txt",
					Content:    []byte("marker"),
					Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 6},
				},
			},
		})
		if err != nil {
			t.Fatalf("processFn %s: %v", dir, err)
		}
	}

	if _, err := os.Stat(filepath.Join(target, "safe", "marker.txt")); err != nil {
		t.Fatalf("inside file missing: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "escape")); !os.IsNotExist(err) {
		t.Fatalf("local sink wrote outside %s: %v", target, err)
	}
}

func TestGenProcessFunctionSkipsSyncCursors(t *testing.T) {
	dataSink := &recordingSyncSink{}
	processFn := genProcessFunction("/", "/", nil, nil, nil, nil, dataSink, true, false)
	for _, key := range []util.FullPath{util.FullPath(filer.SyncCursorDir), util.FullPath(filer.SyncCursorDir).Child("cursor.json"), util.FullPath(filer.DirectoryEtcSeaweedFS).Child("cursor.json")} {
		dir, name := key.DirAndName()
		err := processFn(&filer_pb.SubscribeMetadataResponse{
			Directory: dir,
			EventNotification: &filer_pb.EventNotification{
				NewEntry:      &filer_pb.Entry{Name: name},
				NewParentPath: dir,
			},
		})
		if err != nil {
			t.Fatalf("processFn %s: %v", key, err)
		}
	}
	if want := []string{filer.DirectoryEtcSeaweedFS + "/cursor.json"}; !equalSyncStrings(dataSink.createKeys, want) {
		t.Fatalf("create keys = %v, want %v", dataSink.createKeys, want)
	}
}

func TestGenProcessFunctionSyncCursorRenames(t *testing.T) {
	event := func(oldDir, oldName, newDir, newName string) *filer_pb.SubscribeMetadataResponse {
		resp := &filer_pb.SubscribeMetadataResponse{Directory: oldDir, EventNotification: &filer_pb.EventNotification{NewParentPath: newDir}}
		if oldName != "" {
			resp.EventNotification.OldEntry = &filer_pb.Entry{Name: oldName}
		}
		if newName != "" {
			resp.EventNotification.NewEntry = &filer_pb.Entry{Name: newName}
		}
		return resp
	}
	tests := []struct {
		name                   string
		resp                   *filer_pb.SubscribeMetadataResponse
		wantCreate, wantDelete []string
	}{
		{name: "into the cursor directory", resp: event("/data", "file", filer.SyncCursorDir, "file"), wantDelete: []string{"/data/file"}},
		{name: "out of the cursor directory", resp: event(filer.SyncCursorDir, "file", "/data", "file"), wantCreate: []string{"/data/file"}},
		{name: "inside the cursor directory", resp: event(filer.SyncCursorDir, "a.json", filer.SyncCursorDir, "b.json")},
		{name: "cursor deleted", resp: event(filer.SyncCursorDir, "a.json", "", "")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dataSink := &recordingSyncSink{}
			if err := genProcessFunction("/", "/", nil, nil, nil, nil, dataSink, true, false)(tt.resp); err != nil {
				t.Fatalf("processFn: %v", err)
			}
			if !equalSyncStrings(dataSink.createKeys, tt.wantCreate) || !equalSyncStrings(dataSink.deleteKeys, tt.wantDelete) || len(dataSink.updateKeys) > 0 {
				t.Fatalf("create %v delete %v update %v, want create %v delete %v", dataSink.createKeys, dataSink.deleteKeys, dataSink.updateKeys, tt.wantCreate, tt.wantDelete)
			}
		})
	}
}

func TestGenProcessFunctionKeepsDeletesOffFolderTimesOut(t *testing.T) {
	folder := func(mime string, mtime int64) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "a", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: mime, Mtime: mtime}}
	}
	for name, tc := range map[string]struct {
		newEntry *filer_pb.Entry
		want     []string
	}{
		"times saved":         {folder(s3_constants.FolderMimeType, 2), nil},
		"folder object added": {folder("text/plain", 1), []string{"/dest/dir/a"}},
		"mode changed": {func() *filer_pb.Entry {
			entry := folder(s3_constants.FolderMimeType, 2)
			entry.Attributes.FileMode = 0700
			return entry
		}(), []string{"/dest/dir/a"}},
		"remote object changed": {func() *filer_pb.Entry {
			entry := folder(s3_constants.FolderMimeType, 1)
			entry.RemoteEntry = &filer_pb.RemoteEntry{RemoteETag: "new", RemoteSize: 4}
			return entry
		}(), []string{"/dest/dir/a"}},
	} {
		t.Run(name, func(t *testing.T) {
			dataSink := &recordingSyncSink{}
			processFn := genProcessFunction("/foo", "/dest", nil, nil, nil, nil, dataSink, false, false)
			err := processFn(&filer_pb.SubscribeMetadataResponse{
				Directory: "/foo/dir",
				EventNotification: &filer_pb.EventNotification{
					OldEntry:      folder(s3_constants.FolderMimeType, 1),
					NewEntry:      tc.newEntry,
					NewParentPath: "/foo/dir",
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			if !equalSyncStrings(dataSink.createKeys, tc.want) || len(dataSink.ordered) != len(tc.want) {
				t.Fatalf("calls = %v creates = %v, want creates %v", dataSink.ordered, dataSink.createKeys, tc.want)
			}
		})
	}
}

func TestGenProcessFunctionLeavesOutPathsWithEmptySegments(t *testing.T) {
	entry := &filer_pb.Entry{Name: "b", Attributes: &filer_pb.FuseAttributes{FileMode: 0644}}
	nameless := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileMode: 0644}}
	for name, event := range map[string]*filer_pb.SubscribeMetadataResponse{
		"create":   {Directory: "/src/a/", EventNotification: &filer_pb.EventNotification{NewEntry: entry, NewParentPath: "/src/a/"}},
		"delete":   {Directory: "/src/a/", EventNotification: &filer_pb.EventNotification{OldEntry: entry}},
		"nameless": {Directory: "/src/a", EventNotification: &filer_pb.EventNotification{OldEntry: nameless}},
		"move":     {Directory: "/src/a", EventNotification: &filer_pb.EventNotification{OldEntry: entry, NewEntry: entry, NewParentPath: "/src//a"}},
	} {
		dst := &recordingSyncSink{}
		if err := genProcessFunction("/src", "/dest", nil, nil, nil, nil, dst, true, false)(event); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if len(dst.ordered) != 0 {
			t.Errorf("%s: the sink got %v", name, dst.ordered)
		}
	}
}
