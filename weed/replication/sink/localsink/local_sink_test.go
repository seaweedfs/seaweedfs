package localsink

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestLocalSinkSkipsRemoteOnlyFile(t *testing.T) {
	sink := &LocalSink{Dir: t.TempDir()}
	sink.SetSourceFiler(&source.FilerSource{})
	entry := &filer_pb.Entry{
		Name:        "file",
		Attributes:  &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 4},
		RemoteEntry: &filer_pb.RemoteEntry{RemoteSize: 4},
	}
	key := filepath.Join(sink.Dir, entry.Name)
	if err := sink.CreateEntry(key, entry, nil); err != nil {
		t.Fatal(err)
	}
	if files, err := os.ReadDir(sink.Dir); err != nil || len(files) != 0 {
		t.Errorf("expected no placeholder or temporary file, got %v, err=%v", files, err)
	}

	if err := os.WriteFile(key, []byte("keep"), 0644); err != nil {
		t.Fatal(err)
	}
	if found, err := sink.UpdateEntry(key, nil, "", entry, false, nil); err != nil || !found {
		t.Fatalf("update: found=%v, err=%v", found, err)
	}
	if got, err := os.ReadFile(key); err != nil || string(got) != "keep" {
		t.Errorf("backup after uncached update: got %q, err=%v", got, err)
	}

	// An explicit truncate is a real local change even with the remote stamp.
	entry.MarkRemoteCut()
	entry.Attributes.FileSize = 0
	if err := sink.CreateEntry(key, entry, nil); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(key); err != nil || len(got) != 0 {
		t.Errorf("backup after truncate: got %q, err=%v", got, err)
	}
}

func TestLocalSinkKeepsModificationTime(t *testing.T) {
	sink := &LocalSink{}
	sink.initialize(t.TempDir(), false)
	sink.SetSourceFiler(&source.FilerSource{})
	key := filepath.Join(sink.Dir, "file")

	// the second version is older than the first, as after cp -p
	for _, mtime := range []time.Time{time.Unix(1700000000, 123456789), time.Unix(946684800, 0)} {
		entry := &filer_pb.Entry{
			Content:    []byte("data"),
			Attributes: &filer_pb.FuseAttributes{FileMode: 0444, FileSize: 4, Mtime: mtime.Unix(), MtimeNs: int32(mtime.Nanosecond())},
		}
		if err := sink.CreateEntry(key, entry, nil); err != nil {
			t.Fatal(err)
		}
		// file systems keep the time with different precision: compare with what this one stores
		reference := filepath.Join(sink.Dir, "reference")
		if err := os.WriteFile(reference, nil, 0644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(reference, time.Time{}, mtime); err != nil {
			t.Fatal(err)
		}
		want, err := os.Stat(reference)
		if err != nil {
			t.Fatal(err)
		}
		got, err := os.Stat(key)
		if err != nil {
			t.Fatal(err)
		}
		if !got.ModTime().Equal(want.ModTime()) {
			t.Fatalf("mtime = %v, want %v", got.ModTime().UTC(), want.ModTime().UTC())
		}
	}
}

// TestCreateEntry_OverwriteReadOnlyFile reproduces a bug where
// filer.backup receives a create event (0-byte, mode 0400) followed by
// an update event (with chunks) for the same file. The update event
// calls CreateEntry again, which fails with "permission denied" because
// OpenFile with O_RDWR cannot open the 0400 file created by the first
// event.
func TestCreateEntry_OverwriteReadOnlyFile(t *testing.T) {
	tmpDir := t.TempDir()
	sink := &LocalSink{}
	sink.initialize(tmpDir, false)
	sink.SetSourceFiler(&source.FilerSource{})

	key := filepath.Join(tmpDir, "objects", "5c", "9fb207")

	// Create event: 0-byte file with mode 0400 (metadata only, no chunks)
	createEntry := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{
			FileMode: uint32(0400),
		},
	}
	if err := os.MkdirAll(filepath.Dir(key), 0755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := sink.CreateEntry(key, createEntry, nil); err != nil {
		t.Fatalf("CreateEntry (create event) failed: %v", err)
	}

	// Verify: 0-byte, 0400 file exists
	fi, err := os.Stat(key)
	if err != nil {
		t.Fatalf("stat after create event: %v", err)
	}
	if fi.Size() != 0 {
		t.Errorf("expected 0 bytes after create event, got %d", fi.Size())
	}
	if fi.Mode().Perm() != 0400 {
		t.Fatalf("expected 0400 after create event, got %o", fi.Mode().Perm())
	}

	// Update event: same file, now with content (simulated by entry.Content)
	updateEntry := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{
			FileMode: uint32(0400),
			FileSize: 552,
		},
		Content: []byte("git object data placeholder"),
	}
	if err := sink.CreateEntry(key, updateEntry, nil); err != nil {
		t.Fatalf("CreateEntry (update event) failed on read-only file: %v", err)
	}

	// Verify: file has content and correct permissions
	fi, err = os.Stat(key)
	if err != nil {
		t.Fatalf("stat after update event: %v", err)
	}
	if fi.Size() == 0 {
		t.Errorf("expected non-zero size after update event, got 0")
	}
	if fi.Mode().Perm() != 0400 {
		t.Errorf("expected 0400 after update event, got %o", fi.Mode().Perm())
	}
}

func TestLocalSinkGrownInlineFile(t *testing.T) {
	sink := &LocalSink{Dir: t.TempDir()}
	sink.SetSourceFiler(&source.FilerSource{})
	entry := &filer_pb.Entry{
		Name:       "file",
		Content:    []byte("abc"),
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 6},
	}
	key := filepath.Join(sink.Dir, entry.Name)
	if err := sink.CreateEntry(key, entry, nil); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(key)
	if err != nil {
		t.Fatal(err)
	}
	if want := "abc\x00\x00\x00"; string(got) != want {
		t.Fatalf("backup = %q, want %q", got, want)
	}
}

func TestLocalSinkWritesSymlinks(t *testing.T) {
	if err := os.Symlink("x", filepath.Join(t.TempDir(), "probe")); err != nil {
		t.Skipf("symlink: %v", err)
	}
	sink := &LocalSink{}
	sink.initialize(t.TempDir(), false)
	sink.SetSourceFiler(&source.FilerSource{})

	victim := filepath.Join(sink.Dir, "victim")
	if err := os.WriteFile(victim, []byte("keep"), 0644); err != nil {
		t.Fatal(err)
	}
	link := func(target string) *filer_pb.Entry {
		return &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeSymlink | 0777), SymlinkTarget: target}}
	}
	file := &filer_pb.Entry{Content: []byte("new"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 3}}
	key := filepath.Join(sink.Dir, "sub", "latest")

	for _, target := range []string{"run-005", victim, "../nowhere"} {
		if err := sink.CreateEntry(key, link(target), nil); err != nil {
			t.Fatalf("create link to %s: %v", target, err)
		}
		if got, err := os.Readlink(key); err != nil || got != filepath.FromSlash(target) {
			t.Fatalf("link = %q, %v, want %q", got, err, target)
		}
	}
	if found, err := sink.UpdateEntry(key, nil, "", link("../nowhere"), false, nil); err != nil || !found {
		t.Fatalf("update a dangling link: found %v, %v", found, err)
	}

	// a file that replaces the link does not write through it
	if err := sink.CreateEntry(key, link(victim), nil); err != nil {
		t.Fatal(err)
	}
	if err := sink.CreateEntry(key, file, nil); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Lstat(key); err != nil || !info.Mode().IsRegular() {
		t.Fatalf("after the file: %v, %v, want a regular file", info, err)
	}
	if got, err := os.ReadFile(victim); err != nil || string(got) != "keep" {
		t.Fatalf("link target = %q, %v, want it untouched", got, err)
	}
}

func TestLocalSinkFolderReplacesLink(t *testing.T) {
	sink := &LocalSink{}
	sink.initialize(t.TempDir(), false)
	sink.SetSourceFiler(&source.FilerSource{})

	model := filepath.Join(sink.Dir, "run-005", "model")
	if err := os.MkdirAll(filepath.Dir(model), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(model, []byte("old"), 0644); err != nil {
		t.Fatal(err)
	}
	latest := filepath.Join(sink.Dir, "latest")
	if err := os.Symlink("run-005", latest); err != nil {
		t.Skipf("symlink: %v", err)
	}

	// the source removed the link and made a folder; the backup kept the link
	folder := &filer_pb.Entry{IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)}}
	if err := sink.CreateEntry(latest, folder, nil); err != nil {
		t.Fatal(err)
	}
	file := &filer_pb.Entry{Content: []byte("new"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 3}}
	if err := sink.CreateEntry(filepath.Join(latest, "model"), file, nil); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Lstat(latest); err != nil || !info.IsDir() {
		t.Fatalf("latest = %v, %v, want a folder", info, err)
	}
	if got, err := os.ReadFile(filepath.Join(latest, "model")); err != nil || string(got) != "new" {
		t.Fatalf("latest/model = %q, %v, want %q", got, err, "new")
	}
	if got, err := os.ReadFile(model); err != nil || string(got) != "old" {
		t.Fatalf("run-005/model = %q, %v, want it untouched", got, err)
	}

	// the same under a name that is shortened in the backup
	long := filepath.Join(sink.Dir, strings.Repeat("l", 300))
	if err := sink.CreateEntry(long, &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeSymlink | 0777), SymlinkTarget: "run-005"}}, nil); err != nil {
		t.Fatal(err)
	}
	if err := sink.CreateEntry(long, folder, nil); err != nil {
		t.Fatal(err)
	}
	if err := sink.CreateEntry(filepath.Join(long, "model"), file, nil); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(util.ToShortFileName(long), "model")); err != nil || string(got) != "new" {
		t.Fatalf("the file below the long name = %q, %v, want %q", got, err, "new")
	}
	if got, err := os.ReadFile(model); err != nil || string(got) != "old" {
		t.Fatalf("run-005/model = %q, %v, want it untouched", got, err)
	}
}

// a restart replays events from before the source replaced a folder with a link
func TestLocalSinkReplayUnderLink(t *testing.T) {
	folder := &filer_pb.Entry{IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)}}
	link := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeSymlink | 0777), SymlinkTarget: "run-005"}}
	file := &filer_pb.Entry{Content: []byte("old"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 3}}
	for _, tc := range []struct {
		name   string
		live   map[string]*filer_pb.Entry
		lookup error
		want   string
		asked  string
	}{
		{"source link", map[string]*filer_pb.Entry{"/src/latest": link}, nil, "keep", "/src/latest"},
		// the source made a folder again in place of the link
		{"source folder again", map[string]*filer_pb.Entry{"/src/latest": folder, "/src/run-005": folder}, nil, "keep", "/src/run-005"},
		{"user link", map[string]*filer_pb.Entry{"/src/latest": folder}, nil, "old", "/src/run-005"},
		{"lookup failed", nil, status.Error(codes.Unavailable, "down"), "keep", "/src/latest"},
		{"source gone", map[string]*filer_pb.Entry{}, nil, "keep", "/src/latest"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := &liveSourceFiler{byPath: tc.live, err: tc.lookup}
			sink := &LocalSink{}
			sink.initialize(t.TempDir(), false)
			sink.SetSourceFiler(startLiveSourceFiler(t, src))

			model := filepath.Join(sink.Dir, "run-005", "model")
			if err := os.MkdirAll(filepath.Dir(model), 0755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(model, []byte("keep"), 0644); err != nil {
				t.Fatal(err)
			}
			cfg := filepath.Join(sink.Dir, "run-005", "cfg")
			latest := filepath.Join(sink.Dir, "latest")
			if err := os.Symlink("model", cfg); err != nil {
				t.Skipf("symlink: %v", err)
			}
			if err := os.Symlink("run-005", latest); err != nil {
				t.Fatal(err)
			}

			err := sink.CreateEntry(filepath.Join(latest, "model"), file, nil)
			if (err != nil) != (tc.lookup != nil) {
				t.Fatalf("write: %v", err)
			}
			if got, err := os.ReadFile(model); err != nil || string(got) != tc.want {
				t.Fatalf("run-005/model = %q, %v, want %q", got, err, tc.want)
			}
			if got := src.asked.Load(); got != tc.asked {
				t.Fatalf("looked up %v, want %s", got, tc.asked)
			}
			if tc.want != "keep" || tc.lookup != nil {
				return
			}

			old := stampedEntry("model", 100, 10, false)
			if err := sink.DeleteEntryVersion(filepath.Join(latest, "model"), old, 100, false, nil); err != nil {
				t.Fatalf("delete: %v", err)
			}
			if err := sink.DeleteEntry(filepath.Join(latest, "model"), false, false, nil); err != nil {
				t.Fatalf("delete: %v", err)
			}
			if got, err := os.ReadFile(model); err != nil || string(got) != "keep" {
				t.Fatalf("run-005/model after deletes = %q, %v, want it kept", got, err)
			}
			if err := sink.CreateEntry(filepath.Join(latest, "cfg"), folder, nil); err != nil {
				t.Fatalf("folder: %v", err)
			}
			if _, err := os.Lstat(cfg); err != nil {
				t.Fatalf("run-005/cfg after a folder event: %v, want the link kept", err)
			}
			if info, err := os.Lstat(latest); err != nil || info.Mode()&os.ModeSymlink == 0 {
				t.Fatalf("latest = %v, %v, want the link", info, err)
			}
		})
	}
}

// a link under a link the user made is checked too
func TestLocalSinkReplayUnderNestedLink(t *testing.T) {
	folder := &filer_pb.Entry{IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)}}
	link := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeSymlink | 0777), SymlinkTarget: "../run-005"}}
	src := &liveSourceFiler{byPath: map[string]*filer_pb.Entry{"/src/outer": folder, "/src/outer/latest": link}}
	sink := &LocalSink{}
	sink.initialize(t.TempDir(), false)
	sink.SetSourceFiler(startLiveSourceFiler(t, src))

	model := filepath.Join(sink.Dir, "run-005", "model")
	for _, dir := range []string{filepath.Dir(model), filepath.Join(sink.Dir, "real")} {
		if err := os.MkdirAll(dir, 0755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(model, []byte("keep"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("real", filepath.Join(sink.Dir, "outer")); err != nil {
		t.Skipf("symlink: %v", err)
	}
	if err := os.Symlink(filepath.Join("..", "run-005"), filepath.Join(sink.Dir, "real", "latest")); err != nil {
		t.Fatal(err)
	}

	file := &filer_pb.Entry{Content: []byte("old"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 3}}
	if err := sink.CreateEntry(filepath.Join(sink.Dir, "outer", "latest", "model"), file, nil); err != nil {
		t.Fatalf("write: %v", err)
	}
	if got, err := os.ReadFile(model); err != nil || string(got) != "keep" {
		t.Fatalf("run-005/model = %q, %v, want it kept", got, err)
	}
	if err := sink.CreateEntry(filepath.Join(sink.Dir, "outer", "new"), file, nil); err != nil {
		t.Fatalf("write under the user link: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(sink.Dir, "real", "new")); err != nil || string(got) != "old" {
		t.Fatalf("real/new = %q, %v, want it written through the user link", got, err)
	}
}

// an incremental backup keeps a link a folder replaced, in the link's date folder
func TestLocalIncrementalSinkWritesUnderReplacedLink(t *testing.T) {
	sink := &LocalSink{}
	sink.initialize(t.TempDir(), true)
	sink.SetSourceFiler(&source.FilerSource{})

	model := filepath.Join(sink.Dir, "2026-12-01", "run-005", "model")
	if err := os.MkdirAll(filepath.Dir(model), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(model, []byte("keep"), 0644); err != nil {
		t.Fatal(err)
	}
	latest := filepath.Join(sink.Dir, "2026-12-01", "latest")
	if err := os.Symlink("run-005", latest); err != nil {
		t.Skipf("symlink: %v", err)
	}

	file := &filer_pb.Entry{Content: []byte("new"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 3}}
	if err := sink.CreateEntry(filepath.Join(latest, "model"), file, nil); err != nil {
		t.Fatalf("write: %v", err)
	}
	if got, err := os.ReadFile(model); err != nil || string(got) != "keep" {
		t.Fatalf("run-005/model = %q, %v, want it kept", got, err)
	}
	if got, err := os.ReadFile(filepath.Join(latest, "model")); err != nil || string(got) != "new" {
		t.Fatalf("latest/model = %q, %v, want %q", got, err, "new")
	}
}

func inlineFile(content string) *filer_pb.Entry {
	return &filer_pb.Entry{Name: "x", Content: []byte(content), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: uint64(len(content))}}
}

func TestLocalSinkStoresUnderLongFolderNames(t *testing.T) {
	for _, folder := range []string{strings.Repeat("d", 256), strings.Repeat("d", 300), strings.Repeat("k", 250) + ".versions", "a/" + strings.Repeat("\u00e9", 200) + "/b"} {
		dir := t.TempDir()
		sink := &LocalSink{Dir: dir}
		if err := sink.CreateEntry(filepath.Join(dir, folder), &filer_pb.Entry{Name: "x", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}, nil); err != nil {
			t.Fatalf("create the folder: %v", err)
		}
		// names that differ only at the end stay apart
		for _, key := range []string{folder + "/x", folder + "z/x"} {
			if err := sink.CreateEntry(filepath.Join(dir, key), inlineFile(key), nil); err != nil {
				t.Fatalf("create: %v", err)
			}
		}
		stored := filepath.Join(dir, toShortPath(filepath.FromSlash(folder+"/x")))
		if content, err := os.ReadFile(stored); string(content) != folder+"/x" {
			t.Fatalf("stored %q, %v", content, err)
		}
		if err := sink.DeleteEntry(filepath.Join(dir, folder, "x"), false, true, nil); err != nil {
			t.Fatalf("delete: %v", err)
		}
		if _, err := os.Lstat(stored); !os.IsNotExist(err) {
			t.Fatalf("still there after the delete: %v", err)
		}
	}
}

func TestLocalSinkTellsWhatIsInTheWay(t *testing.T) {
	dir := t.TempDir()
	sink := &LocalSink{Dir: dir}
	for key, want := range map[string]error{"file/x": filer_pb.ErrParentIsFile, "folder": filer_pb.ErrExistingIsDirectory} {
		for _, first := range []string{"file", "folder/x"} {
			if err := sink.CreateEntry(filepath.Join(dir, first), inlineFile(first), nil); err != nil {
				t.Fatal(err)
			}
		}
		if err := sink.CreateEntry(filepath.Join(dir, key), inlineFile("new"), nil); !errors.Is(err, want) {
			t.Errorf("create %s: %v, want %v", key, err, want)
		}
	}
	link := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeSymlink | 0777), SymlinkTarget: strings.Repeat("a/", 5000)}}
	if err := sink.CreateEntry(filepath.Join(dir, "link"), link, nil); !errors.Is(err, filer_pb.ErrEntryNameTooLong) {
		t.Errorf("create a link with a long target: %v", err)
	}
	// a directory of the sink that cannot be made is for the operator to repair
	broken := &LocalSink{Dir: filepath.Join(dir, "file", "sink")}
	if err := broken.CreateEntry(filepath.Join(broken.Dir, "a"), inlineFile("a"), nil); err == nil || errors.Is(err, filer_pb.ErrParentIsFile) {
		t.Errorf("create in a sink without a directory: %v", err)
	}
}
