//go:build !windows

package localsink

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func TestSanitizeFsKeyKeepsColons(t *testing.T) {
	key := "/backup/a:b/c:d.txt"
	if got := sanitizeFsKey(key); got != key {
		t.Errorf("sanitizeFsKey(%q) = %q, want identity", key, got)
	}
}

// only a link that can never be made is skipped, any other failure is retried
func TestSymlinkUnsupported(t *testing.T) {
	for errno, want := range map[syscall.Errno]bool{
		syscall.EPERM:   true,
		syscall.ENOTSUP: true,
		syscall.EACCES:  false,
		syscall.ENOSPC:  false,
	} {
		if got := symlinkUnsupported(&os.LinkError{Op: "symlinkat", Err: errno}); got != want {
			t.Errorf("symlinkUnsupported(%v) = %v, want %v", errno, got, want)
		}
	}
}

// a folder event retries when it cannot tell whether a link is in its place
func TestFolderEventReportsLookupErrors(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads a folder without permission")
	}
	sink := &LocalSink{}
	sink.initialize(t.TempDir(), false)
	folder := &filer_pb.Entry{IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)}}

	if err := os.WriteFile(filepath.Join(sink.Dir, "file"), nil, 0644); err != nil {
		t.Fatal(err)
	}
	if err := sink.CreateEntry(filepath.Join(sink.Dir, "file", "sub"), folder, nil); err != nil {
		t.Errorf("folder under a file: %v, want no link to remove", err)
	}

	locked := filepath.Join(sink.Dir, "locked")
	if err := os.Mkdir(locked, 0); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(locked, 0755)
	if err := sink.CreateEntry(filepath.Join(locked, "sub"), folder, nil); err == nil {
		t.Error("folder in an unreadable folder: no error, want one to retry")
	}
}

func TestLocalSinkKeepsPermissionBitsOnly(t *testing.T) {
	dir := t.TempDir()
	localSink := &LocalSink{}
	if err := localSink.initialize(dir, false); err != nil {
		t.Fatal(err)
	}
	// without content: a write by an ordinary user clears setuid and setgid
	entry := &filer_pb.Entry{
		Name:       "tool",
		Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeSetuid | os.ModeSetgid | os.ModeSticky | 0751)},
	}
	key := filepath.Join(dir, "tool")
	checkMode := func(step string) {
		t.Helper()
		fi, err := os.Stat(key)
		if err != nil {
			t.Fatalf("%s: %v", step, err)
		}
		if fi.Mode() != 0751 {
			t.Errorf("%s: mode %v, want %v", step, fi.Mode(), os.FileMode(0751))
		}
	}
	if err := localSink.CreateEntry(key, entry, nil); err != nil {
		t.Fatal(err)
	}
	checkMode("create")
	if _, err := localSink.UpdateEntry(key, entry, dir, entry, false, nil); err != nil {
		t.Fatal(err)
	}
	checkMode("update")
}
