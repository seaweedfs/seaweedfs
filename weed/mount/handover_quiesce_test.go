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
