package iceberg

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// fsyncFiler records whether each CreateEntry asked for fsync.
type fsyncFiler struct {
	*fakeFilerServer
	mu    sync.Mutex
	fsync map[string]bool
}

func (f *fsyncFiler) CreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.mu.Lock()
	f.fsync[path.Join(req.Directory, req.Entry.Name)] = req.Fsync
	f.mu.Unlock()
	return f.fakeFilerServer.CreateEntry(ctx, req)
}

func (f *fsyncFiler) created(dir string) map[string]bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string]bool{}
	for p, fsync := range f.fsync {
		if path.Dir(p) == dir {
			out[path.Base(p)] = fsync
		}
	}
	return out
}

func startFsyncFiler(t *testing.T) (*fsyncFiler, filer_pb.SeaweedFilerClient) {
	t.Helper()
	srv := &fsyncFiler{fakeFilerServer: newFakeFilerServer(), fsync: map[string]bool{}}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, srv)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.GracefulStop)
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return srv, filer_pb.NewSeaweedFilerClient(conn)
}

type appendFixture struct {
	fs     *fsyncFiler
	client filer_pb.SeaweedFilerClient
	setup  tableSetup
}

func newAppendFixture(t *testing.T) *appendFixture {
	t.Helper()
	fs, client := startFsyncFiler(t)
	schema, err := topictable.Schema(nil)
	if err != nil {
		t.Fatal(err)
	}
	spec, err := topictable.PartitionSpec(schema)
	if err != nil {
		t.Fatal(err)
	}
	setup := tableSetup{BucketName: "lake", Namespace: "ns", TableName: "rows", Schema: schema, Spec: &spec}
	populateTable(t, fs.fakeFilerServer, setup)
	return &appendFixture{fs: fs, client: client, setup: setup}
}

func (f *appendFixture) dir(elem ...string) string {
	return path.Join(append([]string{s3tables.TablesPath, f.setup.BucketName, f.setup.dataPath()}, elem...)...)
}

func (f *appendFixture) state(t *testing.T) *tableState {
	t.Helper()
	state, err := loadCurrentMetadata(context.Background(), f.client, f.setup.BucketName, f.setup.tablePath())
	if err != nil {
		t.Fatal(err)
	}
	return state
}

func (f *appendFixture) dataFiles(t *testing.T) []iceberg.DataFile {
	return (&topicTableFixture{client: f.client, setup: f.setup}).dataFiles(t)
}

func (f *appendFixture) writer(t *testing.T) *tableAppendWriter {
	meta := f.state(t).Metadata
	return &tableAppendWriter{h: &Handler{}, client: f.client, bucket: f.setup.BucketName, dataPath: f.setup.dataPath(),
		schema: meta.CurrentSchema(), spec: meta.PartitionSpec(), manifestPrefix: "test"}
}

var appendDay = time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)

// write feeds rows of group, the value of its _partition column, through a
// tableFileRows cutting files at fileBytes.
func (f *appendFixture) write(t *testing.T, w *tableAppendWriter, group string, fileBytes int64, rowsOf ...*filer_pb.LogEntry) {
	t.Helper()
	rows, err := topictable.NewRows(w.schema, true)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Release()
	n := 0
	files := &tableFileRows[*filer_pb.LogEntry]{
		w: w, rows: rows, group: group, dir: path.Join("data", group), fileBytes: fileBytes,
		partition: func(entry *filer_pb.LogEntry) (map[int]any, string, error) {
			return topicTablePartition(&w.spec, w.schema, group, entry)
		},
		append: func(entry *filer_pb.LogEntry) error { return rows.Append(group, entry) },
		name: func() string {
			n++
			return fmt.Sprintf("%s-%d.parquet", group, n)
		},
	}
	for _, entry := range rowsOf {
		if added, err := files.add(context.Background(), entry); err != nil || !added {
			t.Fatalf("add offset %d: %v, added %v", entry.Offset, err, added)
		}
	}
	if err := files.flush(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestTableAppendWriterCommitsTwoPartitions(t *testing.T) {
	f := newAppendFixture(t)
	w := f.writer(t)
	// a's rows fill a file each; b's two days are two partition values
	f.write(t, w, "a", 1, entries(0, 3, appendDay)...)
	f.write(t, w, "b", 1<<20, rawEntry(0, appendDay, "v0"), rawEntry(1, appendDay.Add(24*time.Hour), "v1"))
	if len(w.files) != 5 {
		t.Fatalf("wrote %d files, want 5", len(w.files))
	}

	state := f.state(t)
	checks := 0
	committed, kept, err := w.commit(context.Background(), f.setup.tablePath(), state.MetadataFileName,
		func(table.Metadata) error { checks++; return nil },
		func(table.Metadata) (*tableAppend, error) {
			return &tableAppend{properties: map[string]string{"test.range": "0-5"}}, nil
		})
	if err != nil || !committed || len(kept) != 5 {
		t.Fatalf("commit: %v, committed %v, kept %d", err, committed, len(kept))
	}
	if checks != 2 {
		t.Fatalf("check ran %d times, want before the plan and before the update", checks)
	}

	snapshot := f.state(t).Metadata.CurrentSnapshot()
	if snapshot == nil || snapshot.Summary.Operation != table.OpAppend {
		t.Fatalf("snapshot %+v, want an append", snapshot)
	}
	if got := snapshot.Summary.Properties["test.range"]; got != "0-5" {
		t.Fatalf("summary property %q", got)
	}
	if got := snapshot.Summary.Properties[summaryAddedRecords]; got != "5" {
		t.Fatalf("added records %q", got)
	}
	days := map[string]map[any]int{}
	for _, df := range f.dataFiles(t) {
		group := df.Partition()[iceberg.PartitionDataIDStart].(string)
		if days[group] == nil {
			days[group] = map[any]int{}
		}
		days[group][df.Partition()[iceberg.PartitionDataIDStart+1]] += int(df.Count())
		if df.ColumnSizes() == nil || df.LowerBoundValues() == nil {
			t.Fatalf("%s has no column statistics", df.FilePath())
		}
	}
	if len(days["a"]) != 1 || len(days["b"]) != 2 {
		t.Fatalf("partition values %v", days)
	}

	// every file the snapshot reaches was written with fsync
	for _, dir := range []string{f.dir("data", "a"), f.dir("data", "b"), f.dir("metadata")} {
		created := f.fs.created(dir)
		if len(created) == 0 {
			t.Fatalf("nothing written in %s", dir)
		}
		for name, fsync := range created {
			if !fsync {
				t.Errorf("%s/%s written without fsync", dir, name)
			}
		}
	}
	var metadataJSON, lists int
	for name := range f.fs.created(f.dir("metadata")) {
		switch {
		case strings.HasSuffix(name, ".metadata.json"):
			metadataJSON++
		case strings.HasPrefix(name, "snap-"):
			lists++
		}
	}
	if metadataJSON != 1 || lists != 1 {
		t.Fatalf("%d metadata files and %d manifest lists, want one each", metadataJSON, lists)
	}
}

func TestTableAppendWriterKeepsWhatThePlanKeeps(t *testing.T) {
	f := newAppendFixture(t)
	w := f.writer(t)
	f.write(t, w, "a", 1<<20, entries(0, 2, appendDay)...)
	f.write(t, w, "b", 1<<20, entries(0, 3, appendDay)...)
	committed, kept, err := w.commit(context.Background(), f.setup.tablePath(), f.state(t).MetadataFileName,
		func(table.Metadata) error { return nil },
		func(table.Metadata) (*tableAppend, error) {
			return &tableAppend{keep: func(file tableAppendFile) bool { return file.group == "b" }}, nil
		})
	if err != nil || !committed || len(kept) != 1 || kept[0].group != "b" {
		t.Fatalf("commit: %v, committed %v, kept %+v", err, committed, kept)
	}
	if got := len(f.fs.listDir(f.dir("data", "a"))); got != 0 {
		t.Fatalf("%d files of the dropped group left", got)
	}
	if files := f.dataFiles(t); len(files) != 1 || files[0].Count() != 3 {
		t.Fatalf("table holds %v", files)
	}
}

func TestTableAppendWriterCheckFailureRemovesStagedFiles(t *testing.T) {
	f := newAppendFixture(t)
	w := f.writer(t)
	f.write(t, w, "a", 1<<20, entries(0, 2, appendDay)...)
	metadataBefore := len(f.fs.listDir(f.dir("metadata")))
	state := f.state(t)

	lost := errors.New("lost the lock")
	checks := 0
	committed, _, err := w.commit(context.Background(), f.setup.tablePath(), state.MetadataFileName,
		func(table.Metadata) error {
			// the look right before the update fails, after the manifests are staged
			if checks++; checks == 2 {
				return lost
			}
			return nil
		},
		func(table.Metadata) (*tableAppend, error) { return &tableAppend{}, nil })
	if !errors.Is(err, lost) || committed {
		t.Fatalf("commit: %v, committed %v, want %v", err, committed, lost)
	}
	if got := len(f.fs.listDir(f.dir("data", "a"))); got != 0 {
		t.Fatalf("%d data files left", got)
	}
	if got := len(f.fs.listDir(f.dir("metadata"))); got != metadataBefore {
		t.Fatalf("%d metadata files, want the %d from before", got, metadataBefore)
	}
	if f.state(t).Metadata.CurrentSnapshot() != nil {
		t.Fatal("the table took a snapshot")
	}
}

func TestTableAppendWriterUnknownOutcome(t *testing.T) {
	commit := func(t *testing.T, f *appendFixture) (*tableAppendWriter, bool, error) {
		w := f.writer(t)
		f.write(t, w, "a", 1<<20, entries(0, 2, appendDay)...)
		committed, _, err := w.commit(context.Background(), f.setup.tablePath(), f.state(t).MetadataFileName,
			func(table.Metadata) error { return nil },
			func(table.Metadata) (*tableAppend, error) { return &tableAppend{}, nil })
		return w, committed, err
	}

	t.Run("landed", func(t *testing.T) {
		f := newAppendFixture(t)
		f.fs.loseUpdateReply = true
		_, committed, err := commit(t, f)
		if err != nil || !committed {
			t.Fatalf("commit: %v, committed %v, want the lineage to show it landed", err, committed)
		}
		if files := f.dataFiles(t); len(files) != 1 || files[0].Count() != 2 {
			t.Fatalf("table holds %v", files)
		}
		if got := len(f.fs.listDir(f.dir("data", "a"))); got != 1 {
			t.Fatalf("%d data files, want the committed one", got)
		}
	})

	t.Run("not visible", func(t *testing.T) {
		f := newAppendFixture(t)
		f.fs.beforeUpdate = func(*fakeFilerServer, *filer_pb.UpdateEntryRequest) error {
			return status.Error(codes.Unavailable, "connection reset")
		}
		metadataBefore := len(f.fs.listDir(f.dir("metadata")))
		w, committed, err := commit(t, f)
		if !errors.Is(err, errCommitOutcomeUnknown) || committed {
			t.Fatalf("commit: %v, committed %v, want an unknown outcome", err, committed)
		}
		// a late update could still land, so the files stay for orphan removal
		for _, file := range w.files {
			if f.fs.getEntry(file.dir, file.name) == nil {
				t.Fatalf("%s/%s was removed", file.dir, file.name)
			}
		}
		// as do the manifest, the manifest list and the metadata file it would point at
		if got := len(f.fs.listDir(f.dir("metadata"))); got != metadataBefore+3 {
			t.Fatalf("%d metadata files, want %d", got, metadataBefore+3)
		}
	})
}

// fsyncVolume serves uploads through a fake volume server and records the
// fsync query of each.
type fsyncVolume struct {
	mu    sync.Mutex
	fsync []string
	host  string
}

func startFsyncVolume(t *testing.T) *fsyncVolume {
	t.Helper()
	volume := startFakeVolumeServer(t)
	v := &fsyncVolume{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost || r.Method == http.MethodPut {
			v.mu.Lock()
			v.fsync = append(v.fsync, r.URL.Query().Get("fsync"))
			v.mu.Unlock()
		}
		volume.server.Config.Handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	u, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	v.host = u.Host
	return v
}

func TestSaveFilerFileDurable(t *testing.T) {
	for _, durable := range []bool{false, true} {
		t.Run(fmt.Sprintf("durable=%v", durable), func(t *testing.T) {
			fs, client := startFsyncFiler(t)
			volume := startFsyncVolume(t)
			fs.enableAssign(volume.host)
			dir := "/buckets/lake/ns/tbl/data"
			for _, size := range []int{16, 3 * filerFileChunkSize / 2} {
				name := fmt.Sprintf("f%d", size)
				if err := saveFilerFileWith(context.Background(), client, dir, name, make([]byte, size), saveOptions{durable: durable}); err != nil {
					t.Fatal(err)
				}
				if got := fs.created(dir)[name]; got != durable {
					t.Errorf("%s: CreateEntry fsync %v", name, got)
				}
			}
			volume.mu.Lock()
			defer volume.mu.Unlock()
			if len(volume.fsync) != 2 {
				t.Fatalf("%d chunk uploads, want 2", len(volume.fsync))
			}
			for _, got := range volume.fsync {
				if (got == "true") != durable {
					t.Errorf("chunk upload fsync=%q", got)
				}
			}
		})
	}
}
