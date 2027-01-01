//go:build !windows

package mount

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
)

func TestHandoverBackgroundGate(t *testing.T) {
	wfs := newHandoverWFS(t)
	if !wfs.beginBackgroundWork() {
		t.Fatal("gate closed at start")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := wfs.QuiesceBackground(ctx); err == nil {
		t.Fatal("quiesced with a writer running")
	}
	if wfs.beginBackgroundWork() {
		t.Fatal("a writer began behind a closed gate")
	}
	wfs.endBackgroundWork()
	if err := wfs.QuiesceBackground(context.Background()); err != nil {
		t.Fatal(err)
	}
	wfs.ResumeBackground()
	if !wfs.beginBackgroundWork() {
		t.Fatal("gate still closed after resume")
	}
	wfs.endBackgroundWork()
}

func TestTakeoverCacheDirectories(t *testing.T) {
	read, write := t.TempDir(), t.TempDir()
	newOption := func(takeover bool) *Option {
		return &Option{
			CacheDirForRead: read, CacheDirForWrite: write, Takeover: takeover,
			MountDirectory: "/mnt/x", FilerMountRootPath: "/",
			FilerAddresses: []pb.ServerAddress{"127.0.0.1:8888"},
		}
	}
	first := newOption(false)
	first.setupUniqueCacheDirectory()
	id := filepath.Base(first.getUniqueCacheDirForRead())

	// A takeover in the same version computes the same id: it gets a suffix
	// of its own, with a random part, as two processes in containers can
	// both be pid 1.
	second := newOption(true)
	second.setupUniqueCacheDirectory()
	got := filepath.Base(second.getUniqueCacheDirForRead())
	if prefix := fmt.Sprintf("%s.t%d-", id, os.Getpid()); !strings.HasPrefix(got, prefix) {
		t.Fatalf("takeover read directory %s, want %s<random>", got, prefix)
	}
	if swap := filepath.Base(filepath.Dir(second.getUniqueCacheDirForWrite())); swap != got {
		t.Fatalf("takeover swap directory under %s, want %s", swap, got)
	}
	again := newOption(true)
	again.setupUniqueCacheDirectory()
	if filepath.Base(again.getUniqueCacheDirForRead()) == got {
		t.Fatalf("two takeovers by one pid got the same directory %s", got)
	}
	// The predecessor's directories are still there.
	for _, d := range []string{first.getUniqueCacheDirForRead(), first.getUniqueCacheDirForWrite()} {
		if _, err := os.Stat(d); err != nil {
			t.Fatalf("a takeover removed %s: %v", d, err)
		}
	}
	// A normal start removes the stale takeover siblings and keeps its own.
	third := newOption(false)
	third.setupUniqueCacheDirectory()
	for _, d := range []string{second.getUniqueCacheDirForRead(), filepath.Dir(second.getUniqueCacheDirForWrite())} {
		if _, err := os.Stat(d); !os.IsNotExist(err) {
			t.Fatalf("stale directory %s was not removed: %v", d, err)
		}
	}
	if _, err := os.Stat(third.getUniqueCacheDirForRead()); err != nil {
		t.Fatal(err)
	}
}

// The name of the cache directory is known and its base is shared by default: a
// directory that others can change, or a link, is left alone.
func TestCacheDirectoryIsPrivate(t *testing.T) {
	read, write, elsewhere := t.TempDir(), t.TempDir(), t.TempDir()
	option := &Option{
		CacheDirForRead: read, CacheDirForWrite: write, Umask: 022,
		MountDirectory: "/mnt/x", FilerMountRootPath: "/",
		FilerAddresses: []pb.ServerAddress{"127.0.0.1:8888"},
	}
	used := func() []string {
		t.Helper()
		option.setupUniqueCacheDirectory()
		dirs := []string{option.getUniqueCacheDirForRead(), filepath.Dir(option.getUniqueCacheDirForWrite())}
		for _, d := range append(dirs, option.getUniqueCacheDirForWrite()) {
			if fi, err := os.Lstat(d); err != nil || !fi.IsDir() || fi.Mode().Perm() != 0700 {
				t.Fatalf("cache directory %s: %v, error %v", d, fi, err)
			}
		}
		return dirs
	}
	own := used()
	for _, d := range own {
		if err := os.Chmod(d, 0755); err != nil {
			t.Fatal(err)
		}
	}
	if again := used(); again[0] != own[0] || again[1] != own[1] {
		t.Fatalf("directories %v after %v of an earlier run", again, own)
	}

	if err := os.Chmod(own[0], 0777); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(own[1]); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(elsewhere, own[1]); err != nil {
		t.Fatal(err)
	}
	others := used()
	if others[0] == own[0] || others[1] == own[1] {
		t.Fatalf("used %v, which others made", own)
	}
	if entries, err := os.ReadDir(elsewhere); err != nil || len(entries) != 0 {
		t.Fatalf("wrote through the link: %v, error %v", entries, err)
	}
	// the next start removes what this one used instead
	used()
	for _, d := range others {
		if _, err := os.Stat(d); !os.IsNotExist(err) {
			t.Fatalf("directory %s was not removed: %v", d, err)
		}
	}

	// with no room for another one beside it, the directory for reads has both
	if os.Getuid() != 0 {
		if err := os.Chmod(write, 0500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.Chmod(write, 0700) })
		if dirs := used(); dirs[1] != dirs[0] {
			t.Fatalf("swap directory in %s, want it in %s", dirs[1], dirs[0])
		}
	}

	option.CacheDirForWrite = read
	option.setupUniqueCacheDirectory()
	if r, w := option.getUniqueCacheDirForRead(), option.getUniqueCacheDirForWrite(); w != filepath.Join(r, "swap") {
		t.Fatalf("swap directory %s, want it in %s", w, r)
	}
}
