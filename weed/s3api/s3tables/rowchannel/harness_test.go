package rowchannel

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowingest"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
)

const (
	testBucket    = "tb"
	testTablePath = "/buckets/tb/ns/t"
	testOwner     = "111122223333"
)

type testFiler struct{ client filer_pb.SeaweedFilerClient }

func (c testFiler) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(c.client)
}
func (testFiler) AdjustedUrl(location *filer_pb.Location) string { return location.Url }
func (testFiler) GetDataCenter() string                          { return "" }

// memBlobs keeps uploaded bytes in memory, by a file ID per upload.
type memBlobs struct {
	mu    sync.Mutex
	files map[string][]byte
	puts  []blobPut
	// uploadBudgets holds the time each put's context had left.
	uploadBudgets []time.Duration
	// onPut runs before each upload; an error fails it.
	onPut func(fullPath string) error
	// onGet may change the bytes a read returns.
	onGet func(fid string, data []byte) []byte
}

type blobPut struct {
	path string
	at   placement
}

func newMemBlobs() *memBlobs { return &memBlobs{files: make(map[string][]byte)} }

func (m *memBlobs) setOnPut(hook func(string) error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onPut = hook
}

func (m *memBlobs) setOnGet(hook func(string, []byte) []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onGet = hook
}

func (m *memBlobs) put(ctx context.Context, fullPath string, at placement, content []byte) ([]*filer_pb.FileChunk, func(), error) {
	m.mu.Lock()
	hook := m.onPut
	if deadline, ok := ctx.Deadline(); ok {
		m.uploadBudgets = append(m.uploadBudgets, time.Until(deadline))
	}
	m.mu.Unlock()
	if hook != nil {
		if err := hook(fullPath); err != nil {
			return nil, nil, err
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.puts = append(m.puts, blobPut{path: fullPath, at: at})
	fid := fmt.Sprintf("%d,%08x", len(m.puts), len(m.puts))
	m.files[fid] = append([]byte(nil), content...)
	discard := func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		delete(m.files, fid)
	}
	return []*filer_pb.FileChunk{{FileId: fid, Size: uint64(len(content))}}, discard, nil
}

func (m *memBlobs) get(_ context.Context, entry *filer_pb.Entry) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var data []byte
	for _, c := range entry.Chunks {
		b, ok := m.files[c.FileId]
		if !ok {
			return nil, fmt.Errorf("chunk %s not found", c.FileId)
		}
		if m.onGet != nil {
			b = m.onGet(c.FileId, b)
		}
		data = append(data, b...)
	}
	return data, nil
}

func (m *memBlobs) putPaths() []blobPut {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]blobPut(nil), m.puts...)
}

// createRecorder records every CreateEntry the filer receives.
type createRecorder struct {
	mu   sync.Mutex
	reqs []*filer_pb.CreateEntryRequest
}

func (r *createRecorder) record(req *filer_pb.CreateEntryRequest) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reqs = append(r.reqs, req)
}

func (r *createRecorder) all() []*filer_pb.CreateEntryRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]*filer_pb.CreateEntryRequest(nil), r.reqs...)
}

func testSchema() *iceberg.Schema {
	return iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String},
	)
}

func testMetadata(t testing.TB) []byte {
	t.Helper()
	meta, err := table.NewMetadata(testSchema(), iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "s3://tb/ns/t", iceberg.Properties{"format-version": "2"})
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// putTable stores an unmarked Iceberg table record at testTablePath.
func putTable(t testing.TB, fs *s3tablestest.MemFiler) {
	t.Helper()
	putTableRecord(t, fs, "metadata", map[string]any{"fullMetadata": json.RawMessage(testMetadata(t))})
}

// putTableRecord stores an unmarked Iceberg table record created now at
// testTablePath, with its metadata under key.
func putTableRecord(t testing.TB, fs *s3tablestest.MemFiler, key string, metadata any) {
	t.Helper()
	record, err := json.Marshal(map[string]any{
		"name":            "t",
		"namespace":       "ns",
		"format":          s3tables.FormatIceberg,
		"ownerAccountId":  testOwner,
		"metadataVersion": 1,
		"createdAt":       time.Now(),
		key:               metadata,
	})
	if err != nil {
		t.Fatal(err)
	}
	fs.Put(path.Dir(testTablePath), path.Base(testTablePath), map[string][]byte{
		s3tables.ExtendedKeyMetadata:  record,
		s3tables.ExtendedKeyEntryType: []byte(s3tables.EntryTypeTable),
	})
}

type harness struct {
	fs      *s3tablestest.MemFiler
	in      *Ingester
	blobs   *memBlobs
	table   Table
	creates *createRecorder

	clockMu sync.Mutex
	clock   time.Time
}

func (h *harness) now() time.Time {
	h.clockMu.Lock()
	defer h.clockMu.Unlock()
	return h.clock
}

func (h *harness) advance(d time.Duration) {
	h.clockMu.Lock()
	defer h.clockMu.Unlock()
	h.clock = h.clock.Add(d)
}

func newHarness(t *testing.T, limits Limits) *harness {
	t.Helper()
	fs := s3tablestest.Start(t)
	putTable(t, fs)
	h := &harness{fs: fs, blobs: newMemBlobs(), creates: &createRecorder{}, clock: time.Unix(1_700_000_000, 0)}
	fs.OnCreate(func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		h.creates.record(req)
		return nil, nil
	})
	tbl, err := Enable(context.Background(), fs.Client, testTablePath, EnableOptions{Replication: "001", Limits: limits})
	if err != nil {
		t.Fatalf("enable: %v", err)
	}
	h.table = tbl
	h.in = NewIngester(testFiler{fs.Client})
	h.in.blobs = h.blobs
	h.in.now = h.now
	return h
}

func (h *harness) state(t *testing.T) *State {
	t.Helper()
	s, _, err := h.in.Read(context.Background(), h.table)
	if err != nil {
		t.Fatalf("read channel: %v", err)
	}
	return s
}

// batch validates rows ids as JSON rows of the test schema.
func (h *harness) batch(t *testing.T, ids ...int) Batch {
	t.Helper()
	v, err := rowingest.NewValidator(testSchema())
	if err != nil {
		t.Fatal(err)
	}
	var payload strings.Builder
	for _, id := range ids {
		fmt.Fprintf(&payload, "{\"id\":%d,\"name\":\"row-%d\"}\n", id, id)
	}
	b, err := v.Decode(rowingest.FormatJSON, []byte(payload.String()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Release)
	return Batch{Schema: testSchema(), Spec: *iceberg.UnpartitionedSpec, Record: b.Record, PayloadBytes: b.Bytes}
}

func (h *harness) admit(t *testing.T, ids ...int) BatchRef {
	t.Helper()
	ref, err := h.in.Admit(context.Background(), h.table, h.state(t).Generation, h.batch(t, ids...))
	if err != nil {
		t.Fatalf("admit %v: %v", ids, err)
	}
	return ref
}

// ids reads a published batch back and returns its id column.
func (h *harness) ids(t *testing.T, ref BatchRef) []int64 {
	t.Helper()
	_, rec, err := h.in.ReadBatch(context.Background(), h.table, ref)
	if err != nil {
		t.Fatalf("read batch %d: %v", ref.Sequence, err)
	}
	defer rec.Release()
	col := rec.Column(0)
	field := rec.Schema().Field(0)
	if id, ok := field.Metadata.GetValue("PARQUET:field_id"); !ok || id != "1" {
		t.Fatalf("batch field %s carries field id %q", field.Name, id)
	}
	var out []int64
	for i := 0; i < col.Len(); i++ {
		out = append(out, col.(interface{ Value(int) int64 }).Value(i))
	}
	return out
}

// files lists the names of the files in dir.
func (h *harness) files(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := h.in.listFiles(context.Background(), dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name)
	}
	return names
}
