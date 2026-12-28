package localsink

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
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
