//go:build windows

package localsink

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
)

func TestSanitizeFsKeyStripsColons(t *testing.T) {
	if got := sanitizeFsKey("/backup/a:b/c:d.txt"); got != "/backup/ab/cd.txt" {
		t.Errorf("sanitizeFsKey() = %q, want %q", got, "/backup/ab/cd.txt")
	}
	if got := sanitizeFsKey(`C:\a:b`); got != `C:\ab` {
		t.Errorf("sanitizeFsKey() = %q, want drive letter preserved %q", got, `C:\ab`)
	}
}

// TestCreateEntryWritesSanitizedPath confirms CreateEntry strips colons from
// the destination path before writing, so keys land at NTFS-legal paths.
func TestCreateEntryWritesSanitizedPath(t *testing.T) {
	tmpDir := t.TempDir()
	sink := &LocalSink{}
	sink.initialize(tmpDir, false)
	sink.SetSourceFiler(&source.FilerSource{})

	key := filepath.Join(tmpDir, "20:24", "fi:le.txt")
	entry := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{FileMode: uint32(0644)},
		Content:    []byte("data"),
	}
	if err := sink.CreateEntry(key, entry, nil); err != nil {
		t.Fatalf("CreateEntry failed: %v", err)
	}

	want := sanitizeFsKey(key)
	if _, err := os.Stat(want); err != nil {
		t.Errorf("expected file at sanitized path %q: %v", want, err)
	}
	if _, err := os.Stat(key); err == nil {
		t.Errorf("unexpected file at unsanitized path %q", key)
	}

	updated := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{FileMode: uint32(0644)},
		Content:    []byte("data-v2"),
	}
	if _, err := sink.UpdateEntry(key, entry, filepath.Dir(key), updated, false, nil); err != nil {
		t.Fatalf("UpdateEntry failed: %v", err)
	}
	if _, err := os.Stat(want); err != nil {
		t.Errorf("expected updated file at sanitized path %q: %v", want, err)
	}

	if err := sink.DeleteEntry(key, false, false, nil); err != nil {
		t.Fatalf("DeleteEntry failed: %v", err)
	}
	if _, err := os.Stat(want); !os.IsNotExist(err) {
		t.Errorf("expected sanitized path %q removed, stat err=%v", want, err)
	}
}

func TestReplayedEventBelowAFileWithAColonName(t *testing.T) {
	file := stampedEntry("a:b", 100, 10, false)
	file.Content = []byte("x")
	file.Attributes.FileSize = 1
	dst := &LocalSink{Dir: t.TempDir()}
	src := &liveSourceFiler{}
	dst.SetSourceFiler(startLiveSourceFiler(t, src))
	if err := dst.CreateEntry(filepath.Join(dst.Dir, "a:b"), file, nil); err != nil {
		t.Fatal(err)
	}
	if err := dst.CreateEntry(filepath.Join(dst.Dir, "a:b", "c"), file, nil); err != nil {
		t.Fatalf("create below the file: %v", err)
	}
	if asked := src.asked.Load(); asked != "/src/a:b/c" {
		t.Fatalf("asked the source for %v, want /src/a:b/c", asked)
	}
}
