package command

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
)

type snapshotListFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	dirs map[string][]*filer_pb.Entry
}

func (f *snapshotListFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream grpc.ServerStreamingServer[filer_pb.ListEntriesResponse]) error {
	for _, entry := range f.dirs[req.Directory] {
		if req.StartFromFileName != "" && (entry.Name < req.StartFromFileName || entry.Name == req.StartFromFileName && !req.InclusiveStartFrom) {
			continue
		}
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: entry}); err != nil {
			return err
		}
	}
	return nil
}

func TestInitialSnapshotSkipsSyncCursors(t *testing.T) {
	dir := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
	}
	file := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{}}
	}
	fake := &snapshotListFiler{dirs: map[string][]*filer_pb.Entry{
		"/":                 {dir("data"), dir("etc")},
		"/data":             {file("a.txt")},
		"/etc":              {dir("seaweedfs")},
		"/etc/seaweedfs":    {file("filer.conf"), dir("filer_sync")},
		filer.SyncCursorDir: {file("0000000a-0000000000000001.json")},
	}}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, fake)
	go server.Serve(lis)
	defer server.Stop()

	filerSource := &source.FilerSource{}
	if err := filerSource.DoInitialize("localhost:1", lis.Addr().String(), "/", false); err != nil {
		t.Fatal(err)
	}
	sink := &recordSink{created: map[string]*filer_pb.Entry{}}
	if _, err := runInitialSnapshot(lis.Addr().String(), filerSource, "/", "/", nil, nil, nil, nil, sink, false, false, nil); err != nil {
		t.Fatal(err)
	}

	var created []string
	for key := range sink.created {
		created = append(created, key)
	}
	sort.Strings(created)
	want := []string{"/data", "/data/a.txt", "/etc", "/etc/seaweedfs", "/etc/seaweedfs/filer.conf"}
	if strings.Join(created, ",") != strings.Join(want, ",") {
		t.Fatalf("seeded %v, want %v", created, want)
	}
}

func seedLiveTree(t *testing.T, dirs map[string][]*filer_pb.Entry, dataSink sink.ReplicationSink, disableErrorRetry bool) error {
	t.Helper()
	filerAddr, _ := startFiler(t, &snapshotListFiler{dirs: dirs})
	filerSource := &source.FilerSource{}
	if err := filerSource.DoInitialize("localhost:1", filerAddr.ToGrpcAddress(), "/", false); err != nil {
		t.Fatal(err)
	}
	_, err := runInitialSnapshot(filerAddr.ToGrpcAddress(), filerSource, "/", "/", nil, nil, nil, nil, dataSink, false, disableErrorRetry, nil)
	return err
}

func seededKeys(sink *recordSink) string {
	var created []string
	for key := range sink.created {
		created = append(created, key)
	}
	sort.Strings(created)
	return strings.Join(created, ",")
}

func TestInitialSnapshotSkipsMultipartUploadParts(t *testing.T) {
	dirs := map[string][]*filer_pb.Entry{
		"/":                        {{Name: "buckets", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}},
		"/buckets":                 {{Name: "bkt", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}},
		"/buckets/bkt":             {{Name: ".uploads", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}, {Name: "obj", Attributes: &filer_pb.FuseAttributes{}}},
		"/buckets/bkt/.uploads":    {{Name: "u1", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}},
		"/buckets/bkt/.uploads/u1": {{Name: "0001_x.part", Attributes: &filer_pb.FuseAttributes{}}},
	}
	sink := &recordSink{created: map[string]*filer_pb.Entry{}}
	if err := seedLiveTree(t, dirs, sink, false); err != nil {
		t.Fatal(err)
	}
	if got, want := seededKeys(sink), "/buckets,/buckets/bkt,/buckets/bkt/.uploads,/buckets/bkt/obj"; got != want {
		t.Fatalf("seeded %s, want %s", got, want)
	}
}

type failKeySink struct {
	*recordSink
	failKey string
}

func (s *failKeySink) CreateEntry(key string, entry *filer_pb.Entry, signatures []int32) error {
	if key == s.failKey {
		return errors.New("customer key unavailable")
	}
	return s.recordSink.CreateEntry(key, entry, signatures)
}

func TestInitialSnapshotDisableErrorRetrySkipsFailedEntries(t *testing.T) {
	dirs := map[string][]*filer_pb.Entry{
		"/": {{Name: "a.txt", Attributes: &filer_pb.FuseAttributes{}}, {Name: "b.txt", Attributes: &filer_pb.FuseAttributes{}}},
	}

	failing := &failKeySink{recordSink: &recordSink{created: map[string]*filer_pb.Entry{}}, failKey: "/a.txt"}
	if err := seedLiveTree(t, dirs, failing, false); err == nil || !strings.Contains(err.Error(), "customer key unavailable") {
		t.Fatalf("walk error = %v, want the seed failure", err)
	}

	skipping := &failKeySink{recordSink: &recordSink{created: map[string]*filer_pb.Entry{}}, failKey: "/a.txt"}
	if err := seedLiveTree(t, dirs, skipping, true); err != nil {
		t.Fatalf("walk with -disableErrorRetry: %v", err)
	}
	if got := seededKeys(skipping.recordSink); got != "/b.txt" {
		t.Fatalf("seeded %s, want /b.txt", got)
	}
}

type liveTreeKvFiler struct {
	kvFilerServer
	tree   snapshotListFiler
	walked atomic.Int32
	events []*filer_pb.SubscribeMetadataResponse // sent to a subscription, which then ends
}

func (f *liveTreeKvFiler) SubscribeMetadata(_ *filer_pb.SubscribeMetadataRequest, stream grpc.ServerStreamingServer[filer_pb.SubscribeMetadataResponse]) error {
	for _, event := range f.events {
		if err := stream.Send(event); err != nil {
			return err
		}
	}
	return errors.New("end of events")
}

func (f *liveTreeKvFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream grpc.ServerStreamingServer[filer_pb.ListEntriesResponse]) error {
	f.walked.Add(1)
	return f.tree.ListEntries(req, stream)
}

func (f *liveTreeKvFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	resp := &filer_pb.LookupDirectoryEntryResponse{}
	for _, entry := range f.tree.dirs[req.Directory] {
		if entry.Name == req.Name {
			resp.Entry = entry
		}
	}
	return resp, nil
}

func startLiveTreeBackup(t *testing.T) (*liveTreeKvFiler, pb.ServerAddress, grpc.DialOption, string, FilerBackupOptions) {
	fake := &liveTreeKvFiler{
		kvFilerServer: kvFilerServer{kv: map[string][]byte{}},
		tree: snapshotListFiler{dirs: map[string][]*filer_pb.Entry{
			"/":     {{Name: "live", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: 0755}}},
			"/live": {{Name: "a.txt", Attributes: &filer_pb.FuseAttributes{FileMode: 0644}}},
		}},
	}
	filerAddr, dial := startFiler(t, fake)

	destination := t.TempDir()
	config := util.GetViper()
	config.Set("sink.local.enabled", true)
	config.Set("sink.local.directory", destination)
	t.Cleanup(func() {
		config.Set("sink.local.enabled", false)
		config.Set("sink.local.directory", "")
	})

	options := filerBackupOptions
	address := string(filerAddr)
	options.filer = &address
	initialSnapshot := false
	options.initialSnapshot = &initialSnapshot
	return fake, filerAddr, dial, destination, options
}

func TestFilerBackup_FreshSyncSeedsLiveTree(t *testing.T) {
	fake, filerAddr, dial, destination, options := startLiveTreeBackup(t)

	before := time.Now().Add(-2 * time.Minute).UnixNano()
	if _, err := doFilerBackup(dial, &options, nil, nil, nil, 1, 1, 0); err == nil {
		t.Fatal("doFilerBackup returned nil, want the subscription failure")
	}
	if fake.walked.Load() == 0 {
		t.Fatal("fresh sync did not walk the live tree")
	}
	if _, err := os.Stat(filepath.Join(destination, "live", "a.txt")); err != nil {
		t.Fatalf("live file not seeded: %v", err)
	}

	sinkId, legacySinkId := backupCheckpointIds("/", findSink(util.GetViper()), false)
	checkpoint, err := getOffsetWithFallback(dial, filerAddr, nil, BackupKeyPrefix, sinkId, BackupKeyPrefix, legacySinkId)
	if err != nil || checkpoint < before {
		t.Fatalf("checkpoint = (%d, %v), want the walk-start time", checkpoint, err)
	}
}

func TestFilerBackup_CheckpointSkipsWalk(t *testing.T) {
	fake, filerAddr, dial, destination, options := startLiveTreeBackup(t)

	sinkId, _ := backupCheckpointIds("/", findSink(util.GetViper()), false)
	const checkpoint = int64(12345)
	if err := setOffset(dial, filerAddr, nil, BackupKeyPrefix, sinkId, checkpoint); err != nil {
		t.Fatalf("seed checkpoint: %v", err)
	}

	resumeTsNs, err := doFilerBackup(dial, &options, nil, nil, nil, 1, 1, 0)
	if err == nil {
		t.Fatal("doFilerBackup returned nil, want the subscription failure")
	}
	if resumeTsNs != checkpoint {
		t.Fatalf("resume position = %d, want the checkpoint %d", resumeTsNs, checkpoint)
	}
	if walked := fake.walked.Load(); walked != 0 {
		t.Fatalf("resumed backup walked the tree %d times", walked)
	}
	if _, err := os.Stat(filepath.Join(destination, "live")); !os.IsNotExist(err) {
		t.Fatalf("resumed backup seeded the destination: %v", err)
	}
}

// Only the client holds the key of an SSE-C object, so it is skipped and the
// backup goes on.
func TestFilerBackup_SkipsSSECObjects(t *testing.T) {
	encrypted := &filer_pb.Entry{Name: "secret", Content: []byte("ciphertext"),
		Extended:   map[string][]byte{s3_constants.SeaweedFSSSEIV: []byte("0123456789abcdef")},
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 10}}
	plain := &filer_pb.Entry{Name: "z.txt", Content: []byte("plain"),
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5}}
	for _, inWalk := range []bool{true, false} {
		t.Run(fmt.Sprintf("in the first walk=%t", inWalk), func(t *testing.T) {
			fake, _, dial, destination, options := startLiveTreeBackup(t)
			lastTsNs := time.Now().UnixNano()
			if inWalk {
				fake.tree.dirs["/live"] = []*filer_pb.Entry{encrypted, plain}
			} else {
				fake.tree.dirs["/live"] = nil
				for _, entry := range []*filer_pb.Entry{encrypted, plain} {
					lastTsNs++
					fake.events = append(fake.events, &filer_pb.SubscribeMetadataResponse{Directory: "/live", TsNs: lastTsNs,
						EventNotification: &filer_pb.EventNotification{NewEntry: entry, NewParentPath: "/live"}})
				}
			}

			resumeTsNs, err := doFilerBackup(dial, &options, nil, nil, nil, 1, 1, 0)
			if err == nil || !strings.Contains(err.Error(), "end of events") {
				t.Fatalf("doFilerBackup = %v, want it to reach the end of the events", err)
			}
			if _, err := os.Stat(filepath.Join(destination, "live", "z.txt")); err != nil {
				t.Errorf("the file after the SSE-C object is not backed up: %v", err)
			}
			if _, err := os.Stat(filepath.Join(destination, "live", "secret")); !os.IsNotExist(err) {
				t.Errorf("the SSE-C object was written: %v", err)
			}
			// the newest event is replayed after a restart
			if !inWalk && resumeTsNs < lastTsNs-1 {
				t.Errorf("resume position %d is held before the last event %d", resumeTsNs, lastTsNs)
			}
		})
	}
}

// What no later try can store is left out, and the backup goes on.
func TestFilerBackup_LeavesOutWhatCannotBeStored(t *testing.T) {
	file := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Content: []byte("plain"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5}}
	}
	folder := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)}}
	}
	link := file("link")
	link.Attributes.FileMode, link.Attributes.SymlinkTarget = uint32(os.ModeSymlink|0777), strings.Repeat("a/", 5000)
	for name, tc := range map[string]struct {
		dir   string
		entry *filer_pb.Entry
		tree  []*filer_pb.Entry // of /live
	}{
		"link with a long target": {"/live", link, []*filer_pb.Entry{link}},
		"file in the way":         {"/live/kept", file("b"), []*filer_pb.Entry{folder("kept")}},
		"folder in the way":       {"/live", file("folder"), []*filer_pb.Entry{file("folder")}},
	} {
		for _, inWalk := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, in the first walk=%t", name, inWalk), func(t *testing.T) {
				fake, _, dial, destination, options := startLiveTreeBackup(t)
				kept := []string{filepath.Join(destination, "live", "kept"), filepath.Join(destination, "live", "folder", "kept")}
				if err := os.MkdirAll(filepath.Dir(kept[1]), 0755); err != nil {
					t.Fatal(err)
				}
				for _, path := range kept {
					if err := os.WriteFile(path, []byte("kept"), 0644); err != nil {
						t.Fatal(err)
					}
				}
				fake.tree.dirs["/live"] = append(slices.Clone(tc.tree), file("z.txt"))
				if tc.dir != "/live" {
					fake.tree.dirs[tc.dir] = []*filer_pb.Entry{tc.entry}
				}
				var timeAgo time.Duration
				lastTsNs := time.Now().UnixNano()
				if !inWalk {
					timeAgo = time.Minute
					for _, created := range []*filer_pb.SubscribeMetadataResponse{event(tc.dir, tc.dir, nil, tc.entry), event("/live", "/live", nil, file("z.txt"))} {
						lastTsNs++
						created.TsNs = lastTsNs
						fake.events = append(fake.events, created)
					}
				}
				options.timeAgo = &timeAgo

				before := notBackedUp.Load()
				resumeTsNs, err := doFilerBackup(dial, &options, nil, nil, nil, 1, 1, 0)
				if err == nil || !strings.Contains(err.Error(), "end of events") {
					t.Fatalf("doFilerBackup = %v, want it to reach the end of the events", err)
				}
				if _, err := os.Stat(filepath.Join(destination, "live", "z.txt")); err != nil {
					t.Errorf("the next file is not backed up: %v", err)
				}
				for _, path := range kept {
					if content, err := os.ReadFile(path); string(content) != "kept" {
						t.Errorf("%s in the backup is %q, %v", path, content, err)
					}
				}
				if left := notBackedUp.Load() - before; left != 1 {
					t.Errorf("%d entries were counted as left out, want 1", left)
				}
				if !inWalk && resumeTsNs < lastTsNs-1 {
					t.Errorf("resume position %d is held before the last event %d", resumeTsNs, lastTsNs)
				}
			})
		}
	}
}

// A file in the way can go with an event that is still being applied.
func TestEntryInTheWayIsFinalOnlyForTheOldestEvent(t *testing.T) {
	clash := fmt.Errorf("mkdir: %w", filer_pb.ErrParentIsFile)
	release, started := make(chan struct{}), make(chan struct{})
	processor := NewMetadataProcessor(func(resp *filer_pb.SubscribeMetadataResponse) error {
		close(started)
		<-release
		return nil
	}, 4, 0)
	older := event("/live", "", &filer_pb.Entry{Name: "a"}, nil)
	older.TsNs = 1
	processor.AddSyncJob(older)
	<-started
	if skipForGood("/live/a/b", clash, processor.isOldest(2)) {
		t.Error("skipped while an older event is applied")
	}
	close(release)
	processor.Drain()
	if !skipForGood("/live/a/b", clash, processor.isOldest(2)) {
		t.Error("not skipped with nothing older left")
	}
	if skipForGood("/live/a/b", syscall.ENOSPC, true) {
		t.Error("skipped for a full disk")
	}
}
