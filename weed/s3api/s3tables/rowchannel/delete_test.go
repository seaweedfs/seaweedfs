package rowchannel

import (
	"context"
	"encoding/json"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
)

const (
	catalogBucket    = "rowbkt"
	catalogTablePath = "/buckets/rowbkt/ns/t"
	testVersionToken = "token-1"
)

// catalogHarness is a harness whose table sits in a table bucket and
// namespace with a stored location, so the S3 Tables API can rename and
// delete it, and whose ingestion is disabled again.
type catalogHarness struct {
	*harness
	m *s3tables.Manager
}

func newCatalogHarness(t *testing.T) *catalogHarness {
	t.Helper()
	fs := s3tablestest.Start(t)
	fs.Put(s3tables.TablesPath, catalogBucket, map[string][]byte{
		s3tables.ExtendedKeyTableBucket: []byte("{}"),
		s3tables.ExtendedKeyMetadata:    mustJSON(t, map[string]any{"name": catalogBucket, "ownerAccountId": testOwner}),
	})
	fs.Put(s3tables.GetTableBucketPath(catalogBucket), "ns", map[string][]byte{
		s3tables.ExtendedKeyMetadata: mustJSON(t, map[string]any{"namespace": []string{"ns"}, "ownerAccountId": testOwner, "createdAt": time.Now()}),
	})
	fs.Put(path.Dir(catalogTablePath), path.Base(catalogTablePath), map[string][]byte{
		s3tables.ExtendedKeyEntryType: []byte(s3tables.EntryTypeTable),
		s3tables.ExtendedKeyMetadata: mustJSON(t, map[string]any{
			"name":             "t",
			"namespace":        "ns",
			"format":           s3tables.FormatIceberg,
			"ownerAccountId":   testOwner,
			"metadataVersion":  1,
			"metadataLocation": "s3://" + catalogBucket + "/ns/t/metadata/v1.metadata.json",
			"versionToken":     testVersionToken,
			"createdAt":        time.Now(),
			"metadata":         map[string]any{"fullMetadata": json.RawMessage(testMetadata(t))},
		}),
	})
	ctx := context.Background()
	tbl, err := Enable(ctx, fs.Client, catalogTablePath, EnableOptions{Replication: "001"})
	if err != nil {
		t.Fatalf("enable: %v", err)
	}
	if err := Disable(ctx, fs.Client, catalogTablePath, "alice", time.Second); err != nil {
		t.Fatal(err)
	}
	m := s3tables.NewManager()
	m.SetTrusted(true)
	h := &harness{fs: fs, table: tbl, in: NewIngester(testFiler{fs.Client}), blobs: newMemBlobs(), creates: &createRecorder{}}
	h.in.blobs = h.blobs
	return &catalogHarness{harness: h, m: m}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func (h *catalogHarness) execute(t *testing.T, operation string, req any) error {
	t.Helper()
	return h.m.Execute(s3tables.WithCatalogAssignedLocation(context.Background()), s3tables.NewManagerClient(h.fs.Client), operation, req, nil, "")
}

func (h *catalogHarness) bucketARN(t *testing.T) string {
	t.Helper()
	arn, err := s3tables.BuildBucketARN(s3tables.DefaultRegion, testOwner, catalogBucket)
	if err != nil {
		t.Fatal(err)
	}
	return arn
}

func (h *catalogHarness) rename(t *testing.T, from, to string) {
	t.Helper()
	if err := h.execute(t, "RenameTable", &s3tables.RenameTableRequest{
		TableBucketARN:  h.bucketARN(t),
		SourceNamespace: []string{"ns"}, SourceName: from,
		DestNamespace: []string{"ns"}, DestName: to,
	}); err != nil {
		t.Fatalf("rename %s to %s: %v", from, to, err)
	}
}

func (h *catalogHarness) deleteTable(t *testing.T, name string, withToken bool) error {
	t.Helper()
	req := &s3tables.DeleteTableRequest{TableBucketARN: h.bucketARN(t), Namespace: []string{"ns"}, Name: name}
	if withToken {
		req.VersionToken = testVersionToken
	}
	return h.execute(t, "DeleteTable", req)
}

// recordGone reports whether the catalog record at name was removed.
func (h *catalogHarness) recordGone(name string) bool {
	entry := h.fs.Get(path.Dir(catalogTablePath), name)
	_, ok := entry.GetExtended()[s3tables.ExtendedKeyMetadata]
	return !ok
}

// deleteCases are the variants of a table delete: of a table whose data is
// at its name, or of one renamed away from its data, with and without a
// version token.
var deleteCases = []struct {
	name      string
	decoupled bool
	withToken bool
}{
	{"colocated", false, false},
	{"colocated with a token", false, true},
	{"decoupled", true, false},
	{"decoupled with a token", true, true},
}

// A delete of a disabled table that stops once the record is gone, before
// it discards the channel, leaves the channel for the sweep.
func TestSweepFindsTheChannelOfADisabledTableDeleteCutShort(t *testing.T) {
	for _, tc := range deleteCases {
		t.Run(tc.name, func(t *testing.T) {
			h := newCatalogHarness(t)
			name := "t"
			if tc.decoupled {
				name = "t2"
				h.rename(t, "t", name)
			}
			// the process stops once the record is gone: nothing under the
			// ingest root changes after that
			stopped := func(p string) bool {
				return h.recordGone(name) && (p == h.table.Root() || strings.HasPrefix(p, h.table.Root()+"/"))
			}
			h.fs.OnCreate(func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
				if stopped(req.Directory) {
					return &filer_pb.CreateEntryResponse{Error: "the process stopped"}, nil
				}
				return nil, nil
			})
			h.fs.RejectDelete = func(dir, base string) string {
				if stopped(path.Join(dir, base)) {
					return "the process stopped"
				}
				return ""
			}
			if err := h.deleteTable(t, name, tc.withToken); err != nil {
				t.Fatalf("delete: %v", err)
			}
			h.fs.OnCreate(nil)
			h.fs.RejectDelete = nil
			if !h.recordGone(name) {
				t.Fatal("the record is still there")
			}
			if !h.sweepFinds(t) {
				t.Fatal("the sweep did not find the channel of the deleted table")
			}
			if discarded, err := SweepDeleted(context.Background(), h.fs.Client, h.table); !discarded || err != nil {
				t.Fatalf("sweep: %v %v", discarded, err)
			}
			if e := h.fs.Get(path.Dir(h.table.Root()), path.Base(h.table.Root())); e != nil {
				t.Fatalf("ingest root left: %+v", e)
			}
		})
	}
}

// A delete of a disabled table that fails leaves its channel closed and
// unmarked: after a rename moves the table from the path the delete ran
// at, the sweep still leaves the channel, and enabling the table again
// continues it.
func TestFailedDeleteOfADisabledTableKeepsItsChannel(t *testing.T) {
	for _, tc := range deleteCases {
		t.Run(tc.name, func(t *testing.T) {
			h := newCatalogHarness(t)
			name, next := "t", "t3"
			if tc.decoupled {
				name, next = "t2", "t3"
				h.rename(t, "t", name)
			}
			h.fs.RejectDelete = func(dir, base string) string {
				if path.Join(dir, base) == catalogTablePath {
					return "refused"
				}
				return ""
			}
			if err := h.deleteTable(t, name, tc.withToken); err == nil {
				t.Fatal("the delete succeeded")
			}
			h.fs.RejectDelete = nil
			if h.recordGone(name) {
				t.Fatal("the failed delete removed the record")
			}
			h.rename(t, name, next)
			if h.sweepFinds(t) {
				t.Fatal("the sweep found the channel of a live table")
			}
			if discarded, err := SweepDeleted(context.Background(), h.fs.Client, h.table); discarded || err != nil {
				t.Fatalf("sweep: %v %v", discarded, err)
			}
			if s := h.state(t); s.State != StateClosed || s.DeletedFrom != "" {
				t.Fatalf("channel after the failed delete: %s from %q", s.State, s.DeletedFrom)
			}
			if _, err := Enable(context.Background(), h.fs.Client, path.Join(path.Dir(catalogTablePath), next), EnableOptions{Replication: "001"}); err != nil {
				t.Fatalf("enable again: %v", err)
			}
			if s := h.state(t); s.State != StateOpen {
				t.Fatalf("channel after enabling again: %s", s.State)
			}
		})
	}
}
