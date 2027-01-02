package shell

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type stubMetaLoadClient struct {
	filer_pb.SeaweedFilerClient
	createEntry func(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error)
}

func (s *stubMetaLoadClient) CreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest, opts ...grpc.CallOption) (*filer_pb.CreateEntryResponse, error) {
	return s.createEntry(ctx, req)
}

func writeMetaEntry(t *testing.T, buf *bytes.Buffer, dir, name string, isDir bool) {
	t.Helper()
	data, err := proto.Marshal(&filer_pb.FullEntry{
		Dir:   dir,
		Entry: &filer_pb.Entry{Name: name, IsDirectory: isDir},
	})
	if err != nil {
		t.Fatalf("marshal entry %s/%s: %v", dir, name, err)
	}
	sizeBuf := make([]byte, 4)
	util.Uint32toBytes(sizeBuf, uint32(len(data)))
	buf.Write(sizeBuf)
	buf.Write(data)
}

func runLoadEntries(c *commandFsMetaLoad, buf *bytes.Buffer, client filer_pb.SeaweedFilerClient) (dirCount, fileCount uint64, err error) {
	return c.loadEntries(buf, client, "", 4, false, nil, io.Discard)
}

func TestFsMetaLoadCreatesAllEntries(t *testing.T) {
	var buf bytes.Buffer
	writeMetaEntry(t, &buf, "/dir", "sub", true)
	writeMetaEntry(t, &buf, "/dir", "file1", false)
	writeMetaEntry(t, &buf, "/dir", "file2", false)

	var mu sync.Mutex
	var created []string
	client := &stubMetaLoadClient{createEntry: func(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		mu.Lock()
		created = append(created, req.Directory+"/"+req.Entry.Name)
		mu.Unlock()
		return &filer_pb.CreateEntryResponse{}, nil
	}}

	c := &commandFsMetaLoad{}
	dirCount, fileCount, err := runLoadEntries(c, &buf, client)
	if err != nil {
		t.Fatalf("loadEntries: %v", err)
	}
	if dirCount != 1 || fileCount != 2 {
		t.Fatalf("got %d dirs %d files, want 1 dir 2 files", dirCount, fileCount)
	}
	if len(created) != 3 {
		t.Fatalf("got %d CreateEntry calls, want 3", len(created))
	}
}

// Directories are made at the same time too: a saved tree can have more of them than files.
func TestFsMetaLoadMakesDirectoriesAtOnce(t *testing.T) {
	var buf bytes.Buffer
	for i := range 12 {
		writeMetaEntry(t, &buf, "/dir", fmt.Sprint(i), true)
	}
	var mu sync.Mutex
	running, most := 0, 0
	allRunning := make(chan struct{})
	client := &stubMetaLoadClient{createEntry: func(context.Context, *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		mu.Lock()
		if running++; running > most {
			if most = running; most == 4 {
				close(allRunning)
			}
		}
		mu.Unlock()
		select {
		case <-allRunning:
			time.Sleep(10 * time.Millisecond) // for one too many
		case <-time.After(10 * time.Second):
		}
		mu.Lock()
		running--
		mu.Unlock()
		return &filer_pb.CreateEntryResponse{}, nil
	}}
	dirCount, _, err := runLoadEntries(&commandFsMetaLoad{}, &buf, client)
	if err != nil || dirCount != 12 {
		t.Fatalf("loaded %d directories: %v", dirCount, err)
	}
	if most != 4 {
		t.Errorf("made %d directories at the same time, want 4", most)
	}
}

// The filer makes a missing directory itself, with other attributes than the saved ones.
func TestFsMetaLoadWaitsForTheDirectoryAbove(t *testing.T) {
	var buf bytes.Buffer
	inFile := map[util.FullPath]bool{}
	add := func(path util.FullPath, isDir bool) {
		dir, name := path.DirAndName()
		writeMetaEntry(t, &buf, dir, name, isDir)
		inFile[path] = true
	}
	for i := range 20 {
		top := util.FullPath(fmt.Sprintf("/%d", i))
		add(top, true)
		add(top+"/a", true)
		add(top+"/a/b", true)
		add(top+"/a/b/f", false)
		add(top+"/a/without/an/entry", false)
		add(top+"/a/b", true) // again
	}
	var mu sync.Mutex
	times, done := map[util.FullPath]int{}, map[util.FullPath]int{}
	client := &stubMetaLoadClient{createEntry: func(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		path := util.NewFullPath(req.Directory, req.Entry.Name)
		mu.Lock()
		if times[path] != done[path] {
			t.Errorf("%s is loaded twice at the same time", path)
		}
		times[path]++
		for p := util.FullPath(req.Directory); p != "/"; {
			if inFile[p] && done[p] == 0 {
				t.Errorf("%s is loaded before %s is there", path, p)
			}
			dir, _ := p.DirAndName()
			p = util.FullPath(dir)
		}
		mu.Unlock()
		time.Sleep(time.Duration(rand.IntN(3)) * time.Millisecond)
		mu.Lock()
		done[path]++
		mu.Unlock()
		return &filer_pb.CreateEntryResponse{}, nil
	}}
	dirCount, fileCount, err := runLoadEntries(&commandFsMetaLoad{}, &buf, client)
	if err != nil || dirCount != 80 || fileCount != 40 {
		t.Fatalf("loaded %d directories and %d files: %v", dirCount, fileCount, err)
	}
}

// A concurrency below 1 loads one file at a time.
func TestFsMetaLoadConcurrencyBelowOne(t *testing.T) {
	client := &stubMetaLoadClient{createEntry: func(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		return &filer_pb.CreateEntryResponse{}, nil
	}}
	for _, concurrency := range []int{0, -1} {
		var buf bytes.Buffer
		writeMetaEntry(t, &buf, "/dir", "file1", false)
		writeMetaEntry(t, &buf, "/dir", "file2", false)
		done := make(chan uint64, 1)
		go func() {
			_, fileCount, err := (&commandFsMetaLoad{}).loadEntries(&buf, client, "", concurrency, false, nil, io.Discard)
			if err != nil {
				t.Errorf("concurrency %d: %v", concurrency, err)
			}
			done <- fileCount
		}()
		select {
		case fileCount := <-done:
			if fileCount != 2 {
				t.Errorf("concurrency %d: loaded %d files, want 2", concurrency, fileCount)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("concurrency %d: loadEntries hangs", concurrency)
		}
	}
}

func TestFsMetaLoadWaitsForInflightCreateAtEOF(t *testing.T) {
	var buf bytes.Buffer
	writeMetaEntry(t, &buf, "/dir", "file1", false)

	started := make(chan struct{})
	release := make(chan struct{})
	client := &stubMetaLoadClient{createEntry: func(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		close(started)
		<-release
		return &filer_pb.CreateEntryResponse{}, nil
	}}

	c := &commandFsMetaLoad{}
	done := make(chan error, 1)
	go func() {
		_, _, err := runLoadEntries(c, &buf, client)
		done <- err
	}()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("CreateEntry was not called")
	}

	select {
	case err := <-done:
		t.Fatalf("loadEntries returned %v while CreateEntry was still in flight", err)
	case <-time.After(100 * time.Millisecond):
	}

	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("loadEntries: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("loadEntries did not return after CreateEntry completed")
	}
}

func TestFsMetaLoadWaitsForInflightCreateOnCorruptData(t *testing.T) {
	var buf bytes.Buffer
	writeMetaEntry(t, &buf, "/dir", "file1", false)
	writeCorruptTail(&buf)

	started := make(chan struct{})
	release := make(chan struct{})
	client := &stubMetaLoadClient{createEntry: func(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		close(started)
		<-release
		return &filer_pb.CreateEntryResponse{}, nil
	}}

	c := &commandFsMetaLoad{}
	done := make(chan error, 1)
	go func() {
		_, _, err := runLoadEntries(c, &buf, client)
		done <- err
	}()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("CreateEntry was not called")
	}

	select {
	case err := <-done:
		t.Fatalf("loadEntries returned %v while CreateEntry was still in flight", err)
	case <-time.After(100 * time.Millisecond):
	}

	close(release)
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("loadEntries returned nil on truncated input")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("loadEntries did not return after CreateEntry completed")
	}
}

func TestFsMetaLoadReturnsWorkerError(t *testing.T) {
	var buf bytes.Buffer
	writeMetaEntry(t, &buf, "/dir", "file1", false)

	workerErr := errors.New("create entry rejected")
	client := &stubMetaLoadClient{createEntry: func(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		return nil, workerErr
	}}

	c := &commandFsMetaLoad{}
	_, _, err := runLoadEntries(c, &buf, client)
	if !errors.Is(err, workerErr) {
		t.Fatalf("got %v, want wrapped %v", err, workerErr)
	}
}

func TestFsMetaLoadPrefersWorkerErrorOverReadError(t *testing.T) {
	var buf bytes.Buffer
	writeMetaEntry(t, &buf, "/dir", "file1", false)
	writeCorruptTail(&buf)

	workerErr := errors.New("create entry rejected")
	started := make(chan struct{})
	release := make(chan struct{})
	client := &stubMetaLoadClient{createEntry: func(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		close(started)
		<-release
		return nil, workerErr
	}}

	c := &commandFsMetaLoad{}
	done := make(chan error, 1)
	go func() {
		_, _, err := runLoadEntries(c, &buf, client)
		done <- err
	}()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("CreateEntry was not called")
	}
	close(release)

	select {
	case err := <-done:
		if !errors.Is(err, workerErr) {
			t.Fatalf("got %v, want wrapped %v", err, workerErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("loadEntries did not return")
	}
}

func TestFsMetaLoadReturnsErrorOnCorruptData(t *testing.T) {
	client := &stubMetaLoadClient{createEntry: func(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		return &filer_pb.CreateEntryResponse{}, nil
	}}
	c := &commandFsMetaLoad{}

	t.Run("truncated entry data", func(t *testing.T) {
		var buf bytes.Buffer
		writeMetaEntry(t, &buf, "/dir", "file1", false)
		writeCorruptTail(&buf)
		if _, _, err := runLoadEntries(c, &buf, client); err == nil {
			t.Fatal("loadEntries returned nil on truncated input")
		}
	})

	t.Run("malformed proto", func(t *testing.T) {
		var buf bytes.Buffer
		writeMetaEntry(t, &buf, "/dir", "file1", false)
		sizeBuf := make([]byte, 4)
		util.Uint32toBytes(sizeBuf, 4)
		buf.Write(sizeBuf)
		buf.Write([]byte{0xff, 0xff, 0xff, 0xff})
		if _, _, err := runLoadEntries(c, &buf, client); err == nil {
			t.Fatal("loadEntries returned nil on malformed proto")
		}
	})
}

func writeCorruptTail(buf *bytes.Buffer) {
	sizeBuf := make([]byte, 4)
	util.Uint32toBytes(sizeBuf, 100)
	buf.Write(sizeBuf)
	buf.Write([]byte{1, 2, 3})
}

// TestFsMetaLoadRemoteOnly: a file the remote mount holds in full is loaded
// without the chunks of the cluster it was saved from; one written since its
// sync, on no remote, or moved out of the mount keeps the only data it names,
// the dump's /etc/remote cannot unmount or misconfigure the files it dropped,
// and a file this filer holds with chunks is not replaced, which would delete them.
func TestFsMetaLoadRemoteOnly(t *testing.T) {
	const mtime = 1786096669
	chunks := []*filer_pb.FileChunk{{FileId: "5,010a3f62d07a", Size: 9}}
	entry := func(name string, remote *filer_pb.RemoteEntry) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{Mtime: mtime, FileSize: 9}, Chunks: chunks, RemoteEntry: remote}
	}
	synced := &filer_pb.RemoteEntry{RemoteSize: 9, LastLocalSyncTsNs: mtime*1e9 + 1}
	var dump bytes.Buffer
	for _, fe := range []*filer_pb.FullEntry{
		{Dir: "/buckets/b", Entry: entry("synced", synced)},
		{Dir: "/buckets/b", Entry: entry("dirty", &filer_pb.RemoteEntry{RemoteSize: 9, LastLocalSyncTsNs: mtime*1e9 - 1})},
		{Dir: "/buckets/b", Entry: entry("local", nil)},
		{Dir: "/buckets/bb", Entry: entry("moved", synced)},
		{Dir: "/etc/remote", Entry: &filer_pb.Entry{Name: "mount.mapping", Content: []byte("source mounts")}},
		{Dir: "/etc/remote", Entry: &filer_pb.Entry{Name: "s3.conf", Content: []byte("source credentials")}},
		{Dir: "/etc", Entry: &filer_pb.Entry{Name: "remote", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: mtime}}},
		{Dir: "/etc/remote/sub", Entry: &filer_pb.Entry{Name: "nested.conf", Content: []byte("source nested")}},
	} {
		data, err := proto.Marshal(fe)
		if err != nil {
			t.Fatal(err)
		}
		sizeBuf := make([]byte, 4)
		util.Uint32toBytes(sizeBuf, uint32(len(data)))
		dump.Write(sizeBuf)
		dump.Write(data)
	}
	mounts := &remote_pb.RemoteStorageMapping{Mappings: map[string]*remote_pb.RemoteStorageLocation{"/buckets/b": {Name: "s3"}}}
	for _, tc := range []struct {
		mounts *remote_pb.RemoteStorageMapping
		held   bool // this filer holds the files with chunks of its own
		want   map[string]int
		files  uint64
	}{
		{mounts: nil, want: map[string]int{"synced": 1, "dirty": 1, "local": 1, "moved": 1}, files: 7},
		{mounts: mounts, want: map[string]int{"synced": 0, "dirty": 1, "local": 1, "moved": 1}, files: 4},
		{mounts: mounts, held: true, want: map[string]int{}, files: 0},
	} {
		var mu sync.Mutex
		got := map[string]*filer_pb.Entry{}
		client := &stubMetaLoadClient{createEntry: func(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
			if conditional := req.Condition != nil; conditional != (tc.mounts != nil && !req.Entry.IsDirectory) {
				t.Errorf("%s created with condition %v", req.Entry.Name, req.Condition)
			} else if cl := req.Condition.GetClauses(); conditional && (len(cl) != 1 || cl[0].Kind != filer_pb.WriteCondition_IF_CHUNKS_EQUAL || len(cl[0].Fids) != 0) {
				t.Errorf("%s created with condition %v, want one IF_CHUNKS_EQUAL with no fids", req.Entry.Name, req.Condition)
			} else if conditional && tc.held {
				return &filer_pb.CreateEntryResponse{ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}, nil
			}
			mu.Lock()
			got[req.Entry.Name] = req.Entry
			mu.Unlock()
			return &filer_pb.CreateEntryResponse{}, nil
		}}
		c := &commandFsMetaLoad{}
		var out bytes.Buffer
		_, files, err := c.loadEntries(bytes.NewReader(dump.Bytes()), client, "", 1, false, tc.mounts, &out)
		if err != nil {
			t.Fatal(err)
		}
		if files != tc.files {
			t.Errorf("mounts=%v held=%v: counted %d files, want %d", tc.mounts, tc.held, files, tc.files)
		}
		for _, name := range []string{"synced", "dirty", "local", "moved"} {
			if _, loaded := got[name]; tc.held && (loaded || !strings.Contains(out.String(), "/"+name+": it holds chunks on this filer")) {
				t.Errorf("%s held here: loaded=%v, output %q", name, loaded, out.String())
			}
		}
		for name, n := range tc.want {
			if e := got[name]; e == nil || len(e.Chunks) != n {
				t.Errorf("mounts=%v: %s loaded as %v, want %d chunks", tc.mounts, name, e, n)
			}
		}
		if e := got["synced"]; tc.mounts != nil && !tc.held && (e.RemoteEntry.LastLocalSyncTsNs != 0 || e.Attributes.FileSize != 9) {
			t.Errorf("synced loaded as %v, want it remote-only with its size", e)
		}
		for _, name := range []string{"mount.mapping", "s3.conf", "remote", "nested.conf"} {
			if _, loaded := got[name]; loaded != (tc.mounts == nil) {
				t.Errorf("mounts=%v: %s loaded=%v", tc.mounts, name, loaded)
			}
		}
	}
}

// -dirPrefix loads the folders it names with their own entries, which carry
// their attributes, and the files directly in them.
func TestFsMetaLoadDirPrefix(t *testing.T) {
	for dirPrefix, want := range map[string]string{
		"/buckets/important":  "/buckets/important /buckets/important/a /buckets/important/sub /buckets/important/sub/b /buckets/importantlog /buckets/importantlog/c",
		"/buckets/important/": "/buckets/important /buckets/important/a /buckets/important/sub /buckets/important/sub/b",
	} {
		var buf bytes.Buffer
		writeMetaEntry(t, &buf, "/", "buckets", true)
		writeMetaEntry(t, &buf, "/buckets", "important", true)
		writeMetaEntry(t, &buf, "/buckets", "importantlog", true)
		writeMetaEntry(t, &buf, "/buckets", "important.txt", false)
		writeMetaEntry(t, &buf, "/buckets", "other", true)
		writeMetaEntry(t, &buf, "/buckets/important", "a", false)
		writeMetaEntry(t, &buf, "/buckets/important", "sub", true)
		writeMetaEntry(t, &buf, "/buckets/importantlog", "c", false)
		writeMetaEntry(t, &buf, "/buckets/important/sub", "b", false)
		writeMetaEntry(t, &buf, "/buckets/other", "d", false)

		var created []string
		client := &stubMetaLoadClient{createEntry: func(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
			created = append(created, req.Directory+"/"+req.Entry.Name)
			return &filer_pb.CreateEntryResponse{}, nil
		}}
		if _, _, err := (&commandFsMetaLoad{}).loadEntries(&buf, client, dirPrefix, 1, false, nil, io.Discard); err != nil {
			t.Fatal(err)
		}
		slices.Sort(created)
		if got := strings.Join(created, " "); got != want {
			t.Errorf("-dirPrefix=%s loaded %s, want %s", dirPrefix, got, want)
		}
	}
}
