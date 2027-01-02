package iceberg

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	cleanupTestBucket = "warehouse"
	cleanupTestRoot   = "/buckets/warehouse/finance/orders"
)

// cleanupTestFiler runs onUpdate right after an update, and loses the answer to
// the delete of finance/orders when told to.
type cleanupTestFiler struct {
	*memFiler
	onUpdate   func(p string)
	loseDelete bool
}

func (f *cleanupTestFiler) WithFilerClient(_ bool, fn func(client filer_pb.SeaweedFilerClient) error) error {
	return fn(f)
}

func (f *cleanupTestFiler) UpdateEntry(ctx context.Context, in *filer_pb.UpdateEntryRequest, opts ...grpc.CallOption) (*filer_pb.UpdateEntryResponse, error) {
	resp, err := f.memFiler.UpdateEntry(ctx, in, opts...)
	if err == nil && f.onUpdate != nil {
		f.onUpdate(path.Join(in.Directory, in.Entry.Name))
	}
	return resp, err
}

func (f *cleanupTestFiler) DeleteEntry(ctx context.Context, in *filer_pb.DeleteEntryRequest, opts ...grpc.CallOption) (*filer_pb.DeleteEntryResponse, error) {
	if f.loseDelete && path.Join(in.Directory, in.Name) == cleanupTestRoot {
		return nil, status.Error(codes.Unavailable, "connection lost")
	}
	return f.memFiler.DeleteEntry(ctx, in, opts...)
}

// holders lists the records and stages that have finance/orders.
func (f *cleanupTestFiler) holders(t *testing.T) (found []string) {
	t.Helper()
	roots, err := s3tables.CatalogRecordRoots(t.Context(), f.memFiler, cleanupTestBucket)
	if err != nil {
		t.Fatal(err)
	}
	for holder, held := range roots {
		if s3tables.RootClaimed(map[string][]string{holder: held}, "", cleanupTestRoot) {
			found = append(found, holder)
		}
	}
	return found
}

// startCleanupTest has the files of a dropped entry at finance/orders, where
// registeredLocation is, and a table finance.t with its files at its name.
func startCleanupTest(t *testing.T) (*Server, *cleanupTestFiler) {
	t.Helper()
	t.Setenv("ICEBERG_ENABLE_STAGE_CREATE", "true")
	fc := &cleanupTestFiler{memFiler: newMemFiler()}
	seedNamespace(fc.memFiler, cleanupTestBucket, "finance", "alice")
	fc.seed(cleanupTestRoot, &filer_pb.Entry{Name: "orders", IsDirectory: true})
	seedRegisteredFile(fc.memFiler, []byte(registeredMetadata), false)
	s := NewServer(fc, nil)
	if err := takesOfTheLocation(t, s, fc)["register elsewhere"]("t"); err != nil {
		t.Fatal(err)
	}
	return s, fc
}

// takesOfTheLocation is every way to get finance/orders, or a part of it, for a
// new name.
func takesOfTheLocation(t *testing.T, s *Server, fc *cleanupTestFiler) map[string]func(name string) error {
	answer := func(w *httptest.ResponseRecorder) error {
		if w.Code != http.StatusOK {
			return errors.New(w.Body.String())
		}
		return nil
	}
	create := func(body string) func(string) error {
		return func(name string) error {
			w := httptest.NewRecorder()
			s.handleCreateTable(w, newCreateTableRequest(t, cleanupTestBucket, "finance", `{"name":"`+name+`",`+body+`}`, "alice"))
			return answer(w)
		}
	}
	arn, ns := buildTableBucketARN(cleanupTestBucket), []string{"finance"}
	execute := func(operation string, req any) error {
		return s.tablesManager.Execute(s3tables.WithCatalogAssignedLocation(t.Context()), s3tables.NewManagerClient(fc), operation, req, nil, "alice")
	}
	register := func(location string) func(string) error {
		return func(name string) error {
			return execute("RegisterTable", &s3tables.RegisterTableRequest{TableBucketARN: arn, Namespace: ns, Name: name, MetadataLocation: location})
		}
	}
	return map[string]func(string) error{
		"Iceberg register": func(name string) error {
			w := httptest.NewRecorder()
			s.handleRegisterTable(w, registerRequest(t, `{"name":"`+name+`","metadata-location":"`+registeredLocation+`"}`))
			return answer(w)
		},
		"RegisterTable": register(registeredLocation),
		"table create":  create(`"location":"s3://warehouse/finance/orders/new"`),
		"staged create": create(`"stage-create":true,"location":"s3://warehouse/finance/orders/new"`),
		"view create": func(name string) error {
			return execute("CreateView", &s3tables.CreateViewRequest{TableBucketARN: arn, Namespace: ns, Name: name, MetadataLocation: registeredLocation,
				Metadata: &s3tables.TableMetadata{FullMetadata: json.RawMessage(`{}`)}})
		},
		"Lance declare": func(string) error {
			return execute("CreateTable", &s3tables.CreateTableRequest{TableBucketARN: arn, Namespace: ns, Name: "orders", Format: s3tables.FormatLance})
		},
		"rename onto it": func(string) error {
			return execute("RenameTable", &s3tables.RenameTableRequest{TableBucketARN: arn, SourceNamespace: ns, SourceName: "t", DestNamespace: ns, DestName: "orders"})
		},
		"register elsewhere": register("s3://warehouse/finance/t/metadata/v1.metadata.json"),
	}
}

// A location that a cleanup is about to delete is not given out, and is free
// again after it.
func TestNothingTakesALocationDuringItsCleanup(t *testing.T) {
	for _, name := range []string{"Iceberg register", "RegisterTable", "table create", "staged create", "view create", "Lance declare", "rename onto it"} {
		t.Run(name, func(t *testing.T) {
			s, fc := startCleanupTest(t)
			take := takesOfTheLocation(t, s, fc)[name]
			ran := false
			var takeErr error
			fc.onDelete = func(_ context.Context, in *filer_pb.DeleteEntryRequest) {
				if path.Join(in.Directory, in.Name) == cleanupTestRoot && !ran {
					ran = true
					takeErr = take("taker")
				}
			}
			if err := s.cleanupStaleTableLocation(t.Context(), cleanupTestBucket, "finance/orders", nil); err != nil || !ran {
				t.Fatalf("cleanup: %v, deleted = %v", err, ran)
			}
			if takeErr == nil || !strings.Contains(takeErr.Error(), s3tables.ErrLocationInUse.Error()) {
				t.Errorf("during the cleanup: %v, want %v", takeErr, s3tables.ErrLocationInUse)
			}
			if found := fc.holders(t); len(found) != 0 {
				t.Errorf("still at the location: %v", found)
			}
			if name == "Iceberg register" {
				return // its file is gone
			}
			if err := take("taker"); err != nil {
				t.Errorf("after the cleanup: %v", err)
			}
		})
	}
}

// A cleanup that starts once a record is written leaves the files to it.
func TestACleanupGivesWayToARecordBeingWritten(t *testing.T) {
	s, fc := startCleanupTest(t)
	var cleanupErr error
	fc.onUpdate = func(p string) {
		if p == s3tables.GetTablePath(cleanupTestBucket, "finance", "taker") && fc.entries[p].Extended[s3tables.ExtendedKeyMetadata] != nil {
			fc.onUpdate = nil
			cleanupErr = s.cleanupStaleTableLocation(t.Context(), cleanupTestBucket, "finance/orders", nil)
		}
	}
	if err := takesOfTheLocation(t, s, fc)["Iceberg register"]("taker"); err != nil {
		t.Errorf("register: %v", err)
	}
	if !errors.Is(cleanupErr, s3tables.ErrLocationInUse) {
		t.Errorf("cleanup: %v, want %v", cleanupErr, s3tables.ErrLocationInUse)
	}
	if fc.entries[path.Join(cleanupTestRoot, "metadata", path.Base(registeredLocation))] == nil {
		t.Error("the cleanup deleted the files of the registered table")
	}
}

// Two cleanups of one location do not keep each other from it, and a hold whose
// gateway is gone ends.
func TestACleanupIsNotHeldByAnother(t *testing.T) {
	s, fc := startCleanupTest(t)
	if _, err := s.holdForCleanup(t.Context(), cleanupTestBucket, "finance/orders"); err != nil {
		t.Fatal(err)
	}
	if err := s.cleanupStaleTableLocation(t.Context(), cleanupTestBucket, "finance/orders", nil); err != nil {
		t.Fatalf("cleanup beside another one: %v", err)
	}
	if len(fc.holders(t)) != 1 {
		t.Fatalf("holders = %v, want the other cleanup's alone", fc.holders(t))
	}
	for p, entry := range fc.entries {
		if strings.Contains(p, "/"+cleanupMarkerNamespace+"/") && strings.HasSuffix(p, ".json") {
			var marker stageCreateMarker
			if err := json.Unmarshal(entry.Content, &marker); err != nil {
				t.Fatal(err)
			}
			marker.ExpiresAt = time.Now().Add(-time.Second).UTC().Format(time.RFC3339Nano)
			entry.Content, _ = json.Marshal(marker)
		}
	}
	if err := takesOfTheLocation(t, s, fc)["table create"]("taker"); err != nil {
		t.Errorf("after the hold expired: %v", err)
	}
}

// A delete without an answer may still run, so the location stays held.
func TestAnUnansweredCleanupKeepsItsHold(t *testing.T) {
	s, fc := startCleanupTest(t)
	fc.loseDelete = true
	if err := s.cleanupStaleTableLocation(t.Context(), cleanupTestBucket, "finance/orders", nil); status.Code(err) != codes.Unavailable {
		t.Fatalf("cleanup: %v", err)
	}
	if len(fc.holders(t)) != 1 {
		t.Errorf("holders = %v, want the cleanup", fc.holders(t))
	}
}
