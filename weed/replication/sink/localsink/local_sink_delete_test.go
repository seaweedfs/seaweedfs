package localsink

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
)

type liveSourceFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	live    *filer_pb.Entry
	byPath  map[string]*filer_pb.Entry
	err     error
	lookups atomic.Int32
	asked   atomic.Value
}

func (s *liveSourceFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	s.lookups.Add(1)
	s.asked.Store(req.Directory + "/" + req.Name)
	if s.err != nil {
		return nil, s.err
	}
	if s.byPath != nil {
		if entry := s.byPath[req.Directory+"/"+req.Name]; entry != nil {
			return &filer_pb.LookupDirectoryEntryResponse{Entry: entry}, nil
		}
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	if s.live == nil {
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: s.live}, nil
}

func startLiveSourceFiler(t *testing.T, impl *liveSourceFiler) *source.FilerSource {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, impl)
	go server.Serve(listener)
	// A later filer can get the same port, and must not be asked over this one's connection.
	t.Cleanup(func() { server.Stop(); pb.InvalidateGrpcConnection(listener.Addr().String()) })

	address := listener.Addr().String()
	filerSource := &source.FilerSource{}
	if err := filerSource.DoInitialize(address, address, "/src", false); err != nil {
		t.Fatalf("DoInitialize: %v", err)
	}
	filerSource.SetGrpcDialOption(grpc.WithTransportCredentials(insecure.NewCredentials()))
	return filerSource
}

func stampedEntry(name string, commitTsNs, mtimeSec int64, isDirectory bool) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name:        name,
		IsDirectory: isDirectory,
		CommitTsNs:  commitTsNs,
		Attributes:  &filer_pb.FuseAttributes{Mtime: mtimeSec, FileMode: 0644},
	}
}

func TestDeleteEntryVersionAgainstLiveSource(t *testing.T) {
	deleted := stampedEntry("x", 100, 10, false)
	tests := []struct {
		name     string
		live     *filer_pb.Entry
		lookup   error
		oldEntry *filer_pb.Entry
		tsNs     int64
		wantKept bool
		wantErr  bool
	}{
		{name: "source recreated the path", live: stampedEntry("x", 300, 5, false), oldEntry: deleted, tsNs: 200, wantKept: true},
		{name: "source deleted the path", oldEntry: deleted, tsNs: 200},
		{name: "source store lags the delete", live: stampedEntry("x", 100, 10, false), oldEntry: deleted, tsNs: 200},
		{name: "source holds a version written before the delete", live: stampedEntry("x", 200, 20, false), oldEntry: deleted, tsNs: 300},
		{name: "source recreated a directory", live: stampedEntry("x", 300, 30, true), oldEntry: deleted, tsNs: 200},
		{name: "stamped replacement of an unstamped entry", live: stampedEntry("x", 300, 5, false), oldEntry: stampedEntry("x", 0, 10, false), tsNs: 200, wantKept: true},
		{name: "no delete time, newer than the deleted stamp", live: stampedEntry("x", 300, 5, false), oldEntry: deleted, wantKept: true},
		{name: "no delete time, the deleted version", live: stampedEntry("x", 100, 10, false), oldEntry: deleted},
		{name: "no delete time, stamped replacement of an unstamped entry", live: stampedEntry("x", 300, 5, false), oldEntry: stampedEntry("x", 0, 10, false), wantKept: true},
		{name: "no delete time, unstamped entry with an older mtime", live: stampedEntry("x", 0, 5, false), oldEntry: stampedEntry("x", 0, 10, false)},
		{name: "unstamped source, replacement written after the delete", live: stampedEntry("x", 0, 30, false), oldEntry: stampedEntry("x", 0, 10, false), tsNs: 20e9, wantKept: true},
		{name: "unstamped source, entry written before the delete", live: stampedEntry("x", 0, 15, false), oldEntry: stampedEntry("x", 0, 10, false), tsNs: 20e9},
		{name: "nothing stamped, newer mtime", live: stampedEntry("x", 0, 20, false), oldEntry: stampedEntry("x", 0, 10, false), wantKept: true},
		{name: "nothing stamped, same mtime", live: stampedEntry("x", 0, 10, false), oldEntry: stampedEntry("x", 0, 10, false)},
		{name: "source lookup fails", lookup: status.Error(codes.Unavailable, "down"), oldEntry: deleted, tsNs: 200, wantKept: true, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			sourceFiler := &liveSourceFiler{live: tt.live, err: tt.lookup}
			localSink := &LocalSink{}
			localSink.initialize(dir, false)
			localSink.SetSourceFiler(startLiveSourceFiler(t, sourceFiler))

			key := filepath.Join(dir, "sub", "x")
			if err := os.MkdirAll(filepath.Dir(key), 0755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(key, []byte("replacement"), 0644); err != nil {
				t.Fatal(err)
			}

			err := localSink.DeleteEntryVersion(key, tt.oldEntry, tt.tsNs, true, nil)
			if (err != nil) != tt.wantErr {
				t.Fatalf("DeleteEntryVersion err = %v, want error %v", err, tt.wantErr)
			}
			if got := sourceFiler.asked.Load(); got != "/src/sub/x" {
				t.Fatalf("looked up %v, want /src/sub/x", got)
			}
			data, readErr := os.ReadFile(key)
			if tt.wantKept {
				if readErr != nil || string(data) != "replacement" {
					t.Fatalf("destination lost: %q %v", data, readErr)
				}
			} else if !os.IsNotExist(readErr) {
				t.Fatalf("destination kept after an ordered delete: %q %v", data, readErr)
			}
		})
	}
}

func TestDeleteEntryVersionSkipsLookupWhenDestinationIsGone(t *testing.T) {
	dir := t.TempDir()
	sourceFiler := &liveSourceFiler{err: status.Error(codes.Unavailable, "down")}
	localSink := &LocalSink{}
	localSink.initialize(dir, false)
	localSink.SetSourceFiler(startLiveSourceFiler(t, sourceFiler))

	if err := localSink.DeleteEntryVersion(filepath.Join(dir, "x"), stampedEntry("x", 100, 10, false), 200, true, nil); err != nil {
		t.Fatalf("duplicate delete: %v", err)
	}
	if n := sourceFiler.lookups.Load(); n != 0 {
		t.Fatalf("duplicate delete looked up the source %d times", n)
	}
}

func TestDeleteEntryVersionLocalErrors(t *testing.T) {
	dir := t.TempDir()
	blocker := filepath.Join(dir, "file")
	if err := os.WriteFile(blocker, nil, 0600); err != nil {
		t.Fatal(err)
	}
	deleted := stampedEntry("x", 100, 10, false)
	// A regular file in place of the root prevents OpenRoot even as root.
	sink := &LocalSink{Dir: blocker}
	key := filepath.Join(blocker, "x")
	if err := sink.DeleteEntryVersion(key, deleted, 200, true, nil); err == nil {
		t.Fatal("acknowledged delete after failing to open the sink root")
	}
	// Unix reports ENOTDIR for a file in place of a parent. Windows
	// may report a missing path, which is an idempotent delete.
	if runtime.GOOS != "windows" {
		sink.Dir = dir
		if err := sink.DeleteEntryVersion(key, deleted, 200, true, nil); err == nil {
			t.Fatal("acknowledged delete after failing to remove a file")
		}
	}
	if err := localDeleteError(key, deleted, os.ErrPermission); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("permission failure not preserved: %v", err)
	}
	missing := &LocalSink{Dir: filepath.Join(dir, "missing")}
	if err := missing.DeleteEntryVersion(filepath.Join(missing.Dir, "x"), deleted, 200, true, nil); err != nil {
		t.Fatalf("delete under absent root: %v", err)
	}
}

func TestDeleteEntryVersionKeepsNonEmptyDirectory(t *testing.T) {
	sink := &LocalSink{Dir: t.TempDir()}
	dir := filepath.Join(sink.Dir, "sub")
	if err := os.Mkdir(dir, 0755); err != nil {
		t.Fatal(err)
	}
	child := filepath.Join(dir, "child")
	if err := os.WriteFile(child, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := sink.DeleteEntryVersion(dir, stampedEntry("sub", 100, 10, true), 200, true, nil); err != nil {
		t.Fatalf("non-empty directory would block replay: %v", err)
	}
	if _, err := os.Stat(child); err != nil {
		t.Fatal(err)
	}
}

func TestDeleteEntryVersionOfAFolderKeepsAFileInItsPlace(t *testing.T) {
	sink := &LocalSink{Dir: t.TempDir()}
	file := filepath.Join(sink.Dir, "d")
	if err := os.WriteFile(file, []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := sink.DeleteEntryVersion(file, stampedEntry("d", 100, 10, true), 200, true, nil); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(file); err != nil || string(got) != "x" {
		t.Fatalf("d = %q, %v, want the file kept", got, err)
	}
}

func TestRedeliveredRenamePreservesNewerLocalFile(t *testing.T) {
	renamed := stampedEntry("new", 100, 10, false)
	renamed.Content = []byte("old")
	renamed.Attributes.FileSize = uint64(len(renamed.Content))
	for _, tc := range []struct {
		name   string
		live   *filer_pb.Entry
		lookup error
		want   string
	}{
		{"newer commit with preserved mtime", stampedEntry("new", 200, 10, false), nil, "newer"},
		{"same version", renamed, nil, "old"},
		{"source behind", stampedEntry("new", 50, 10, false), nil, "old"},
		{"lookup failed", nil, status.Error(codes.Unavailable, "down"), "newer"},
		{"newer link", stampedEntry("new", 200, 10, false), nil, "newer"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := &liveSourceFiler{live: tc.live, err: tc.lookup}
			dst := &LocalSink{Dir: t.TempDir()}
			dst.SetSourceFiler(startLiveSourceFiler(t, src))
			key := filepath.Join(dst.Dir, "new")
			if err := os.WriteFile(key, []byte("newer"), 0600); err != nil {
				t.Fatal(err)
			}
			if tc.name == "newer link" {
				// reads the same through a link
				if err := os.Rename(key, key+".target"); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink("new.target", key); err != nil {
					t.Skipf("symlink: %v", err)
				}
			}
			err := sink.CreateRenameTarget(dst, key, "/src/new", renamed, nil)
			if (err != nil) != (tc.lookup != nil) {
				t.Fatalf("create rename target: %v", err)
			}
			if got, err := os.ReadFile(key); err != nil || string(got) != tc.want {
				t.Fatalf("target = %q, %v, want %q", got, err, tc.want)
			}
		})
	}
}

func TestIncrementalRenameWritesDatedVersion(t *testing.T) {
	// Tomorrow's live file belongs to a different directory. Today's
	// rename must still replace today's earlier copy.
	src := &liveSourceFiler{live: stampedEntry("new", 200, 86410, false)}
	dst := &LocalSink{Dir: t.TempDir(), isIncremental: true}
	dst.SetSourceFiler(startLiveSourceFiler(t, src))
	key := filepath.Join(dst.Dir, "1970-01-01", "new")
	if err := os.MkdirAll(filepath.Dir(key), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(key, []byte("v0"), 0600); err != nil {
		t.Fatal(err)
	}
	renamed := stampedEntry("new", 100, 10, false)
	renamed.Content = []byte("v1")
	renamed.Attributes.FileSize = uint64(len(renamed.Content))
	if err := sink.CreateRenameTarget(dst, key, "/src/new", renamed, nil); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(key); err != nil || string(got) != "v1" {
		t.Fatalf("dated target = %q, %v, want v1", got, err)
	}
	if n := src.lookups.Load(); n != 0 {
		t.Fatalf("incremental rename made %d live lookups", n)
	}
}

func TestDeleteEntryVersionRemovesShortenedLongName(t *testing.T) {
	dst := &LocalSink{Dir: t.TempDir()}
	entry := stampedEntry(strings.Repeat("n", 300)+".txt", 100, 10, false)
	entry.Content = []byte("data")
	entry.Attributes.FileSize = uint64(len(entry.Content))
	key := filepath.Join(dst.Dir, "sub", entry.Name)
	if err := dst.CreateEntry(key, entry, nil); err != nil {
		t.Fatal(err)
	}
	if err := dst.DeleteEntryVersion(key, entry, 200, true, nil); err != nil {
		t.Fatalf("delete long name: %v", err)
	}
	if names, err := os.ReadDir(filepath.Join(dst.Dir, "sub")); err != nil || len(names) != 0 {
		t.Fatalf("left %v, %v", names, err)
	}
}

// after a file took a folder's place, events from before that are delivered again
func TestReplayedEventsBelowAFile(t *testing.T) {
	file := stampedEntry("d", 100, 10, false)
	file.Content = []byte("x")
	file.Attributes.FileSize = 1
	for _, tc := range []struct {
		name    string
		live    *filer_pb.Entry
		wantErr bool
	}{
		{name: "source has nothing below the file"},
		{name: "source still has the path", live: stampedEntry("a", 300, 30, false), wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dst := &LocalSink{Dir: t.TempDir()}
			src := &liveSourceFiler{live: tc.live}
			dst.SetSourceFiler(startLiveSourceFiler(t, src))
			if err := dst.CreateEntry(filepath.Join(dst.Dir, "d"), file, nil); err != nil {
				t.Fatal(err)
			}
			below := filepath.Join(dst.Dir, "d", "a")
			if err := dst.CreateEntry(below, file, nil); (err != nil) != tc.wantErr {
				t.Fatalf("create below the file: %v, want error %v", err, tc.wantErr)
			}
			if asked := src.asked.Load(); asked != "/src/d/a" {
				t.Fatalf("asked the source for %v, want /src/d/a", asked)
			}
			// a latest version resolved elsewhere at the source is never outdated
			if err := sink.CreateEntryLatest(dst, below, file, nil); err == nil {
				t.Fatal("reported a latest version below a file as written")
			}
			if err := dst.DeleteEntryVersion(below, file, 200, false, nil); err != nil {
				t.Fatalf("delete below the file: %v", err)
			}
			if got, err := os.ReadFile(filepath.Join(dst.Dir, "d")); err != nil || string(got) != "x" {
				t.Fatalf("d = %q, %v, want it kept", got, err)
			}
		})
	}
}

// The source can have an older null object at the path of a key whose latest
// version is a delete marker.
func TestDeleteEntryLatestDoesNotAskTheSource(t *testing.T) {
	dir := t.TempDir()
	localSink := &LocalSink{}
	localSink.initialize(dir, false)
	localSink.SetSourceFiler(startLiveSourceFiler(t, &liveSourceFiler{live: stampedEntry("x", 300, 30, false)}))
	key := filepath.Join(dir, "x")
	if err := os.WriteFile(key, []byte("version"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := localSink.DeleteEntryLatest(key, 200, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(key); !os.IsNotExist(err) {
		t.Fatalf("destination kept: %v", err)
	}
}
