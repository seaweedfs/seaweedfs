package s3api

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"path"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func invertedVersionId(at time.Time) string {
	return fmt.Sprintf("%016x", uint64(math.MaxInt64-at.UnixNano())) + "0000000000000000"
}

func versionPointerEntry(versionId string) *filer_pb.Entry {
	return &filer_pb.Entry{Extended: map[string][]byte{s3_constants.ExtLatestVersionIdKey: []byte(versionId)}}
}

func committedAt(entry *filer_pb.Entry, at time.Time) *filer_pb.Entry {
	entry.CommitTsNs = at.UnixNano()
	return entry
}

func TestVersionPointerGraceLeft(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name     string
		entry    *filer_pb.Entry
		min, max time.Duration
	}{
		{"just minted", versionPointerEntry(generateVersionId(true)), staleVersionPointerGrace - time.Minute, staleVersionPointerGrace},
		{"just minted, old format", versionPointerEntry(generateVersionId(false)), staleVersionPointerGrace - time.Minute, staleVersionPointerGrace},
		{"minted within the grace", versionPointerEntry(invertedVersionId(now.Add(-staleVersionPointerGrace + 2*time.Minute))), time.Minute, 2 * time.Minute},
		{"minted in the future", versionPointerEntry(invertedVersionId(now.Add(time.Hour))), staleVersionPointerGrace, staleVersionPointerGrace},
		{"minted before the grace", versionPointerEntry(invertedVersionId(now.Add(-2 * staleVersionPointerGrace))), 0, 0},
		{"minted before the grace, stored just now", committedAt(versionPointerEntry(invertedVersionId(now.Add(-2*staleVersionPointerGrace))), now), staleVersionPointerGrace - time.Minute, staleVersionPointerGrace},
		{"minted and stored before the grace", committedAt(versionPointerEntry(invertedVersionId(now.Add(-2*staleVersionPointerGrace))), now.Add(-staleVersionPointerGrace)), 0, 0},
		{"null version stored just now", committedAt(versionPointerEntry("null"), now), staleVersionPointerGrace - time.Minute, staleVersionPointerGrace},
		{"null version", versionPointerEntry("null"), 0, 0},
		{"no pointer", &filer_pb.Entry{}, 0, 0},
	} {
		if got := versionPointerGraceLeft(tc.entry); got < tc.min || got > tc.max {
			t.Errorf("%s: versionPointerGraceLeft = %v, want within [%v, %v]", tc.name, got, tc.min, tc.max)
		}
	}
}

func newInFlightPointerServer(t *testing.T, versionId string, withFile bool) *S3ApiServer {
	t.Helper()
	f := &anonymousReadFiler{entries: make(map[string]*filer_pb.Entry)}
	fileName := "v_" + versionId
	f.entries["/buckets/b/k"+s3_constants.VersionsFolder] = &filer_pb.Entry{
		Name:        "k" + s3_constants.VersionsFolder,
		IsDirectory: true,
		Extended: map[string][]byte{
			s3_constants.ExtLatestVersionIdKey:       []byte(versionId),
			s3_constants.ExtLatestVersionFileNameKey: []byte(fileName),
		},
	}
	if withFile {
		f.entries["/buckets/b/k"+s3_constants.VersionsFolder+"/"+fileName] = &filer_pb.Entry{Name: fileName}
	}
	return newPutTestServer(t, startFakeFiler(t, f))
}

func TestHealVersionsPointerInFlight(t *testing.T) {
	for _, tc := range []struct {
		name         string
		withFile     bool
		wantInFlight bool
	}{
		{"recent pointer to a present file is consistent", true, false},
		{"recent pointer to a missing file waits", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a := newInFlightPointerServer(t, generateVersionId(true), tc.withFile)
			err := s3a.healVersionsPointer("b", "k")
			var inFlight versionPointerInFlightError
			if tc.wantInFlight {
				if !errors.As(err, &inFlight) || inFlight.graceLeft <= 0 {
					t.Fatalf("healVersionsPointer = %v, want in flight", err)
				}
			} else if err != nil {
				t.Fatalf("healVersionsPointer = %v, want nil", err)
			}
		})
	}
}

func TestDrainVersionsHealQueueRequeuesInFlightForGraceLeft(t *testing.T) {
	s3a := newInFlightPointerServer(t, invertedVersionId(time.Now().Add(-staleVersionPointerGrace+time.Minute)), false)
	s3a.versionsHealQueue = newVersionsHealQueue()
	s3a.versionsHealQueue.Enqueue("b", "k")
	s3a.drainVersionsHealQueue()

	c := s3a.versionsHealQueue.pending[versionsHealKey("b", "k")]
	if c == nil {
		t.Fatal("in-flight candidate was dropped from the queue")
	}
	if c.attempts != 0 {
		t.Errorf("attempts = %d, want 0", c.attempts)
	}
	if wait := time.Until(c.nextRetry); wait <= 0 || wait > time.Minute {
		t.Errorf("next retry in %v, want within the minute of grace left", wait)
	}
}

type healPointerFiler struct {
	*anonymousReadFiler
	updates []*filer_pb.UpdateEntryRequest
	deletes []*filer_pb.DeleteEntryRequest

	updateErr error
}

func (f *healPointerFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	f.mu.Lock()
	var names []string
	for p := range f.entries {
		if dir, name := path.Split(p); strings.TrimSuffix(dir, "/") == req.Directory && name > req.StartFromFileName {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	var entries []*filer_pb.Entry
	for _, name := range names {
		entries = append(entries, proto.Clone(f.entries[path.Join(req.Directory, name)]).(*filer_pb.Entry))
	}
	f.mu.Unlock()
	for _, entry := range entries {
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: entry}); err != nil {
			return err
		}
	}
	return nil
}

func (f *healPointerFiler) DeleteEntry(_ context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deletes = append(f.deletes, req)
	delete(f.entries, path.Join(req.Directory, req.Name))
	return &filer_pb.DeleteEntryResponse{}, nil
}

func (f *healPointerFiler) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.updateErr != nil {
		return nil, f.updateErr
	}
	f.updates = append(f.updates, req)
	f.entries[path.Join(req.Directory, req.Entry.Name)] = proto.Clone(req.Entry).(*filer_pb.Entry)
	return &filer_pb.UpdateEntryResponse{}, nil
}

func newHealPointerServer(t *testing.T, stored *filer_pb.Entry, presentVersionId string) (*S3ApiServer, *healPointerFiler) {
	t.Helper()
	f := &healPointerFiler{anonymousReadFiler: &anonymousReadFiler{entries: make(map[string]*filer_pb.Entry)}}
	stored.Name = "k" + s3_constants.VersionsFolder
	stored.IsDirectory = true
	f.entries["/buckets/b/"+stored.Name] = stored
	if presentVersionId != "" {
		fileName := "v_" + presentVersionId
		f.entries["/buckets/b/"+stored.Name+"/"+fileName] = &filer_pb.Entry{
			Name:     fileName,
			Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(presentVersionId)},
		}
	}
	return newPutTestServer(t, startFakeFiler(t, f)), f
}

func TestHealPointerlessVersionsEntryIgnoresRecentCommit(t *testing.T) {
	presentId := invertedVersionId(time.Now().Add(-time.Hour))
	stored := committedAt(&filer_pb.Entry{Extended: map[string][]byte{}}, time.Now())
	s3a, f := newHealPointerServer(t, stored, presentId)

	if _, err := s3a.healStaleLatestVersionPointer("b", "k", proto.Clone(stored).(*filer_pb.Entry), ""); err != nil {
		t.Fatalf("healStaleLatestVersionPointer: %v", err)
	}
	if len(f.updates) != 1 {
		t.Fatalf("updates = %d, want the pointer repaired", len(f.updates))
	}
	if got := string(f.updates[0].Entry.Extended[s3_constants.ExtLatestVersionIdKey]); got != presentId {
		t.Errorf("repaired pointer = %q, want %q", got, presentId)
	}
}

func TestHealStalePointerDefersWhenLiveEntryWasJustStored(t *testing.T) {
	old := time.Now().Add(-2 * staleVersionPointerGrace)
	pointerId := invertedVersionId(old)
	stored := committedAt(&filer_pb.Entry{Extended: map[string][]byte{
		s3_constants.ExtLatestVersionIdKey:       []byte(pointerId),
		s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + pointerId),
	}}, old)
	s3a, f := newHealPointerServer(t, stored, invertedVersionId(old.Add(-time.Hour)))
	snapshot := proto.Clone(stored).(*filer_pb.Entry)
	stored.CommitTsNs = time.Now().UnixNano()

	if _, err := s3a.healStaleLatestVersionPointer("b", "k", snapshot, "v_"+pointerId); err != nil {
		t.Fatalf("healStaleLatestVersionPointer: %v", err)
	}
	if len(f.updates) != 0 {
		t.Fatalf("updates = %d, want the repair deferred for the pointer stored again", len(f.updates))
	}
}

func TestHealStalePointerKeepsEmptyDirWhenLiveEntryWasJustStored(t *testing.T) {
	old := time.Now().Add(-2 * staleVersionPointerGrace)
	pointerId := invertedVersionId(old)
	stored := committedAt(&filer_pb.Entry{Extended: map[string][]byte{
		s3_constants.ExtLatestVersionIdKey:       []byte(pointerId),
		s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + pointerId),
	}}, old)
	s3a, f := newHealPointerServer(t, stored, "")
	snapshot := proto.Clone(stored).(*filer_pb.Entry)
	stored.CommitTsNs = time.Now().UnixNano()

	if _, err := s3a.healStaleLatestVersionPointer("b", "k", snapshot, "v_"+pointerId); !errors.Is(err, filer_pb.ErrNotFound) {
		t.Fatalf("healStaleLatestVersionPointer = %v, want not found", err)
	}
	if len(f.deletes) != 0 || len(f.updates) != 0 {
		t.Fatalf("deletes = %d, updates = %d, want the .versions entry left alone", len(f.deletes), len(f.updates))
	}

	stored.CommitTsNs = old.UnixNano()
	if _, err := s3a.healStaleLatestVersionPointer("b", "k", snapshot, "v_"+pointerId); !errors.Is(err, filer_pb.ErrNotFound) {
		t.Fatalf("healStaleLatestVersionPointer = %v, want not found", err)
	}
	if len(f.deletes) != 1 {
		t.Fatalf("deletes = %d, want the expired empty .versions removed", len(f.deletes))
	}
}

// filer.sync can store the .versions directory before its first version file
// and before the pointer: an empty entry without a pointer is not residue yet.
func TestHealPointerlessKeepsEmptyDirWhenJustStored(t *testing.T) {
	stored := committedAt(&filer_pb.Entry{}, time.Now())
	s3a, f := newHealPointerServer(t, stored, "")
	snapshot := proto.Clone(stored).(*filer_pb.Entry)

	if _, err := s3a.healStaleLatestVersionPointer("b", "k", snapshot, ""); !errors.Is(err, filer_pb.ErrNotFound) {
		t.Fatalf("healStaleLatestVersionPointer = %v, want not found", err)
	}
	if len(f.deletes) != 0 || len(f.updates) != 0 {
		t.Fatalf("deletes = %d, updates = %d, want the new .versions entry left alone", len(f.deletes), len(f.updates))
	}

	stored.CommitTsNs = time.Now().Add(-2 * staleVersionPointerGrace).UnixNano()
	if _, err := s3a.healStaleLatestVersionPointer("b", "k", snapshot, ""); !errors.Is(err, filer_pb.ErrNotFound) {
		t.Fatalf("healStaleLatestVersionPointer = %v, want not found", err)
	}
	if len(f.deletes) != 1 {
		t.Fatalf("deletes = %d, want the expired empty .versions removed", len(f.deletes))
	}
}

// nullDeleteFiler counts the deletes of b/k. It can fail every RECOMPUTE_LATEST
// after applying the mutations before it, as the filer does, and let a suspended
// PUT or DELETE of the key land once its null version is gone.
type nullDeleteFiler struct {
	*ambiguousPutFiler
	repointFails   bool
	meanwhile      string // "stored", "marked", "child", "object" or "pointed"
	deletes        atomic.Int32
	mostWithDelete atomic.Int32
}

func (f *nullDeleteFiler) ObjectTransaction(ctx context.Context, req *filer_pb.ObjectTransactionRequest) (*filer_pb.ObjectTransactionResponse, error) {
	if slices.ContainsFunc(req.Mutations, func(m *filer_pb.ObjectMutation) bool {
		return m.Type == filer_pb.ObjectMutation_DELETE && m.Directory == "/buckets/b" && m.Name == "k"
	}) {
		f.deletes.Add(1)
		f.mostWithDelete.Store(max(f.mostWithDelete.Load(), int32(len(req.Mutations))))
		defer f.store()
	}
	i := slices.IndexFunc(req.Mutations, func(m *filer_pb.ObjectMutation) bool {
		return m.Type == filer_pb.ObjectMutation_RECOMPUTE_LATEST
	})
	if i >= 0 && f.meanwhile == "marked" {
		f.mark()
	}
	if i >= 0 && f.meanwhile == "child" { // a key below this one makes it a directory
		f.mu.Lock()
		f.entries["/buckets/b/k"] = &filer_pb.Entry{Name: "k", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
		f.mu.Unlock()
	}
	if i >= 0 && f.meanwhile == "object" { // the directory becomes a prefix object
		f.mu.Lock()
		f.entries["/buckets/b/k"] = &filer_pb.Entry{Name: "k", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{},
			Extended: map[string][]byte{s3_constants.SeaweedFSPrefixObject: []byte("true")}}
		f.mu.Unlock()
	}
	if i >= 0 && f.meanwhile == "pointed" { // a numbered version is made latest
		f.mu.Lock()
		f.entries["/buckets/b/k.versions"] = &filer_pb.Entry{Name: "k.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{},
			Extended: map[string][]byte{s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + nullDeleteOlder)}}
		f.mu.Unlock()
	}
	if i < 0 || !f.repointFails {
		return f.ambiguousPutFiler.ObjectTransaction(ctx, req)
	}
	if i > 0 {
		resp, err := f.ambiguousPutFiler.ObjectTransaction(ctx, &filer_pb.ObjectTransactionRequest{LockKey: req.LockKey, Condition: req.Condition, Mutations: req.Mutations[:i]})
		if err != nil || resp.ErrorCode != filer_pb.FilerError_OK {
			return resp, err
		}
	}
	failed := int32(i)
	return &filer_pb.ObjectTransactionResponse{Error: "store unavailable", FailedMutation: &failed}, nil
}

func (f *nullDeleteFiler) DeleteEntry(ctx context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	if req.Directory == "/buckets/b" && req.Name == "k" {
		f.deletes.Add(1)
		defer f.store()
	}
	return f.ambiguousPutFiler.DeleteEntry(ctx, req)
}

// store is a suspended PUT of the key, once.
func (f *nullDeleteFiler) store() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.meanwhile == "stored" && f.entries["/buckets/b/k"] == nil {
		f.entries["/buckets/b/k"] = &filer_pb.Entry{Name: "k", Attributes: &filer_pb.FuseAttributes{},
			Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")}}
		f.meanwhile = ""
	}
}

// mark is a suspended DELETE of the key.
func (f *nullDeleteFiler) mark() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries["/buckets/b/k.versions/v_null"] = &filer_pb.Entry{Name: "v_null", Attributes: &filer_pb.FuseAttributes{},
		Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null"), s3_constants.ExtDeleteMarkerKey: []byte("true")}}
	f.entries["/buckets/b/k.versions"].Extended[s3_constants.ExtLatestVersionFileNameKey] = []byte("v_null")
}

const (
	nullDeleteOlder  = "67127da8ee8502364d1a8a3dc0e500e4"
	nullDeleteNewest = "67127da000000000000000000000000a"
)

// newNullDeleteServer holds key k with two versions under a current null one.
func newNullDeleteServer(t *testing.T, routed bool) (*S3ApiServer, *nullDeleteFiler) {
	f := &nullDeleteFiler{ambiguousPutFiler: &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
		"/buckets/b/k": {Name: "k", Attributes: &filer_pb.FuseAttributes{},
			Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null"), s3_constants.ExtETagKey: []byte("abc")}},
		"/buckets/b/k.versions": {Name: "k.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{},
			Extended: map[string][]byte{s3_constants.ExtNullVersionIsLatestKey: []byte("true")}},
	}}}
	for _, id := range []string{nullDeleteOlder, nullDeleteNewest} {
		f.entries["/buckets/b/k.versions/v_"+id] = &filer_pb.Entry{Name: "v_" + id, Attributes: &filer_pb.FuseAttributes{},
			Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(id)}}
	}
	addr := startFakeFiler(t, f)
	s3a := newPutTestServer(t, addr)
	s3a.iam = &IdentityAccessManagement{}
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningSuspended})
	s3a.versionsHealQueue = newVersionsHealQueue()
	if routed {
		s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
		s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)
	}
	return s3a, f
}

// The null version is deleted by a mutation of its own, so the filer can recheck
// a hold in the transaction that removes it, and the pointer is written by a
// second request. That one failing neither fails the delete nor sends it again,
// and it leaves what was written meanwhile current.
func TestNullVersionDeleteAndRepointAreSeparate(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		routed, batch, repointFails bool
		ifMatch, meanwhile          string
		status                      int
	}{
		{name: "repoint fails", routed: true, repointFails: true},
		{name: "repoint fails, If-Match", routed: true, repointFails: true, ifMatch: `"abc"`},
		{name: "repoint fails, DeleteObjects", routed: true, repointFails: true, batch: true},
		{name: "stored again", routed: true, meanwhile: "stored"},
		{name: "stored again, repoint fails", routed: true, repointFails: true, meanwhile: "stored"},
		{name: "stored again, no owner", meanwhile: "stored"},
		{name: "marked meanwhile", routed: true, meanwhile: "marked"},
		{name: "marked meanwhile, no owner", meanwhile: "marked"},
		{name: "key below it stored meanwhile", routed: true, meanwhile: "child"},
		{name: "If-Match fails", routed: true, ifMatch: `"other"`, status: http.StatusPreconditionFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a, f := newNullDeleteServer(t, tc.routed)
			f.repointFails, f.meanwhile = tc.repointFails, tc.meanwhile

			if tc.batch {
				require.Empty(t, batchDelete(t, s3a, "k", "null").Errors)
			} else {
				r := httptest.NewRequest(http.MethodDelete, "/b/k?versionId=null", nil)
				if tc.ifMatch != "" {
					r.Header.Set(s3_constants.IfMatch, tc.ifMatch)
				}
				w := httptest.NewRecorder()
				s3a.DeleteObjectHandler(w, mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "k"}))
				require.Equal(t, cmp.Or(tc.status, http.StatusNoContent), w.Code, w.Body.String())
			}

			f.mu.Lock()
			pointer := string(f.entries["/buckets/b/k.versions"].Extended[s3_constants.ExtLatestVersionFileNameKey])
			stored := f.entries["/buckets/b/k"]
			f.mu.Unlock()
			if tc.status != 0 {
				require.Zero(t, f.deletes.Load())
				require.NotNil(t, stored)
				return
			}
			require.EqualValues(t, 1, f.deletes.Load(), "the null version was deleted again")
			require.LessOrEqual(t, f.mostWithDelete.Load(), int32(1), "the delete shares its transaction")
			switch {
			case tc.meanwhile == "stored":
				require.NotNil(t, stored, "the null version stored meanwhile is gone")
				require.Empty(t, pointer)
			case tc.meanwhile == "marked":
				require.Equal(t, "v_null", pointer)
			case tc.meanwhile == "child":
				require.Equal(t, "v_"+nullDeleteNewest, pointer)
			case tc.repointFails:
				require.Nil(t, stored)
				require.Equal(t, 1, s3a.versionsHealQueue.Len(), "the repair is not queued")
			}
		})
	}
}

// The queued repair takes an empty pointer: the newest version becomes latest,
// unless the null version is current.
func TestHealVersionsPointerRepairsAnEmptyPointer(t *testing.T) {
	const newest = "v_" + nullDeleteNewest
	directory := &filer_pb.Entry{Name: "k", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
	for _, tc := range []struct {
		name      string
		at        *filer_pb.Entry // the key
		meanwhile string
		want      string
	}{
		{name: "nothing", want: newest},
		{name: "a directory of other keys", at: directory, want: newest},
		{name: "a null version", at: &filer_pb.Entry{Name: "k", Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")}}},
		// written through a mount or the filer, so it has no version id
		{name: "an empty file", at: &filer_pb.Entry{Name: "k", Attributes: &filer_pb.FuseAttributes{}}},
		{name: "a directory made an object meanwhile", at: directory, meanwhile: "object"},
		{name: "a version made latest meanwhile", meanwhile: "pointed", want: "v_" + nullDeleteOlder},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a, f := newNullDeleteServer(t, true)
			f.meanwhile = tc.meanwhile
			f.entries["/buckets/b/k"] = tc.at
			if tc.at == nil {
				delete(f.entries, "/buckets/b/k")
			}

			require.NoError(t, s3a.healVersionsPointer("b", "k"))

			f.mu.Lock()
			defer f.mu.Unlock()
			require.Equal(t, tc.want, string(f.entries["/buckets/b/k.versions"].Extended[s3_constants.ExtLatestVersionFileNameKey]))
		})
	}
}

// The latest pointer names a file of its own .versions folder. With any other value
// the key has no pointer.
func TestLatestPointerNamesFileOfItsFolder(t *testing.T) {
	old := time.Now().Add(-2 * staleVersionPointerGrace)
	elsewhere := invertedVersionId(old)
	present := invertedVersionId(old.Add(-time.Hour))
	versionEntry := func(id string) *filer_pb.Entry {
		return &filer_pb.Entry{
			Name:       "v_" + id,
			Attributes: &filer_pb.FuseAttributes{Mtime: old.Unix()},
			Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte(id)},
		}
	}
	for _, name := range []string{
		"../../b2/k.versions/v_" + elsewhere,
		"../k2.versions/v_" + elsewhere,
		"v_1/../../k2.versions/v_" + elsewhere,
		"..",
		".",
		"",
	} {
		newServer := func(t *testing.T, presentId string) (*S3ApiServer, *healPointerFiler, *filer_pb.Entry) {
			stored := committedAt(&filer_pb.Entry{Extended: map[string][]byte{
				s3_constants.ExtLatestVersionIdKey:       []byte(strings.TrimPrefix(name, "v_")),
				s3_constants.ExtLatestVersionFileNameKey: []byte(name),
			}}, old)
			s3a, f := newHealPointerServer(t, stored, presentId)
			f.entries["/buckets/b2/k.versions/v_"+elsewhere] = versionEntry(elsewhere)
			f.entries["/buckets/b/k2.versions/v_"+elsewhere] = versionEntry(elsewhere)
			return s3a, f, proto.Clone(stored).(*filer_pb.Entry)
		}
		t.Run(name, func(t *testing.T) {
			s3a, f, stored := newServer(t, "")
			s3a.markVersionNoncurrent("/buckets/b", stored.Name, name, time.Now().UnixNano())
			require.Empty(t, f.updates, "no entry is stamped noncurrent")
			require.Nil(t, s3a.latestDemotion("b", "k", "", time.Now().UnixNano()))
			require.Empty(t, pointerLatestVersion(stored))

			_, err := s3a.getLatestVersionEntryFromDirectoryEntry("b", "k", stored, false)
			require.ErrorIs(t, err, filer_pb.ErrNotFound)
			_, err = s3a.getLatestObjectVersion("b", "k")
			require.ErrorIs(t, err, filer_pb.ErrNotFound)
		})
		t.Run(name+" with a version", func(t *testing.T) {
			s3a, f, stored := newServer(t, present)
			entry, err := s3a.getLatestVersionEntryFromDirectoryEntry("b", "k", stored, false)
			require.NoError(t, err)
			require.Equal(t, present, string(entry.Extended[s3_constants.ExtVersionIdKey]))
			if name != "" {
				latest, err := s3a.isCurrentLatestVersion("b", "k", present)
				require.NoError(t, err)
				require.True(t, latest, "lifecycle")
			}

			entry, err = s3a.getLatestObjectVersion("b", "k")
			require.NoError(t, err)
			require.Equal(t, "v_"+present, entry.Name)
			require.Equal(t, "v_"+present, string(f.entries["/buckets/b/k.versions"].Extended[s3_constants.ExtLatestVersionFileNameKey]), "the pointer is repaired")
		})
		for _, tc := range []struct {
			name      string
			version   bool
			nullMtime time.Time
			want      string
		}{
			{"with a null version", false, old, "k"},
			{"with an older null version", true, old.Add(-time.Hour), "v_" + present},
			{"with a newer null version", true, old.Add(time.Hour), "k"},
		} {
			if name == "" {
				continue // no pointer at all
			}
			t.Run(name+" "+tc.name, func(t *testing.T) {
				s3a, f, _ := newServer(t, "")
				if tc.version {
					f.entries["/buckets/b/k.versions/v_"+present] = versionEntry(present)
				}
				f.entries["/buckets/b/k"] = &filer_pb.Entry{Name: "k", Attributes: &filer_pb.FuseAttributes{Mtime: tc.nullMtime.Unix()}}
				// What is cached beside the name does not count either.
				stored := f.entries["/buckets/b/k.versions"]
				stored.Extended[s3_constants.ExtLatestVersionIsDeleteMarker] = []byte("true")
				stored.Extended[s3_constants.ExtLatestVersionSizeKey] = []byte("7")
				stored.Extended[s3_constants.ExtLatestVersionMtimeKey] = []byte("7")
				stored.Extended[s3_constants.ExtLatestVersionETagKey] = []byte(`"e"`)
				stored = proto.Clone(stored).(*filer_pb.Entry)
				wantId := "null"
				if tc.want != "k" {
					wantId = present
				}

				entry, err := s3a.getLatestVersionEntryFromDirectoryEntry("b", "k", stored, true)
				require.NoError(t, err)
				require.Equal(t, wantId, versionIdOrNull(entry), "listing")
				latest, err := s3a.isCurrentLatestVersion("b", "k", wantId)
				require.NoError(t, err)
				require.True(t, latest, "lifecycle")
				entry, err = s3a.getLatestObjectVersion("b", "k")
				require.NoError(t, err)
				require.Equal(t, tc.want, entry.Name, "read")

				// For "dir/" it is as a lost pointer: the marker wins if there is one.
				require.True(t, directoryKeyHoldsVersion(&filer_pb.Entry{IsDirectory: true}, stored))
				marker := &filer_pb.Entry{IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: s3_constants.FolderMimeType}}
				require.False(t, directoryKeyHoldsVersion(marker, stored))
			})
		}
	}
}

// The reconciler repairs a pointer that names no file of its folder as a read does:
// a newer null delete marker stays the latest, and the key stays deleted.
func TestHealVersionsPointerKeepsANewerNullDeleteMarker(t *testing.T) {
	old := time.Now().Add(-2 * staleVersionPointerGrace)
	for format, id := range map[string]string{
		"inverted": invertedVersionId(old),
		"legacy":   fmt.Sprintf("%016x%016x", old.UnixNano(), 1),
	} {
		for _, tc := range []struct {
			name        string
			markerMtime time.Time
			want        string
		}{
			{"newer", old.Add(time.Hour), "v_null"},
			{"older", old.Add(-time.Hour), "v_" + id},
		} {
			t.Run(format+" "+tc.name, func(t *testing.T) {
				stored := committedAt(&filer_pb.Entry{Extended: map[string][]byte{
					s3_constants.ExtLatestVersionIdKey:       []byte(id),
					s3_constants.ExtLatestVersionFileNameKey: []byte("../k2.versions/v_" + id),
				}}, old)
				s3a, f := newHealPointerServer(t, stored, id)
				f.entries["/buckets/b/k.versions/v_"+id].Attributes = &filer_pb.FuseAttributes{Mtime: old.Unix()}
				f.entries["/buckets/b/k.versions/v_null"] = &filer_pb.Entry{
					Name:       "v_null",
					Attributes: &filer_pb.FuseAttributes{Mtime: tc.markerMtime.Unix()},
					Extended: map[string][]byte{
						s3_constants.ExtVersionIdKey:    []byte("null"),
						s3_constants.ExtDeleteMarkerKey: []byte("true"),
					},
				}
				require.NoError(t, s3a.healVersionsPointer("b", "k"))
				require.Equal(t, tc.want, string(f.entries["/buckets/b/k.versions"].Extended[s3_constants.ExtLatestVersionFileNameKey]))
			})
		}
	}
}

// A repair that could not be stored stays queued. With a current null object there is
// nothing to store.
func TestHealVersionsPointerRetriesAFailedRepair(t *testing.T) {
	old := time.Now().Add(-2 * staleVersionPointerGrace)
	id := invertedVersionId(old)
	stored := committedAt(&filer_pb.Entry{Extended: map[string][]byte{
		s3_constants.ExtLatestVersionIdKey:       []byte(id),
		s3_constants.ExtLatestVersionFileNameKey: []byte("../k2.versions/v_" + id),
	}}, old)
	s3a, f := newHealPointerServer(t, stored, id)
	f.entries["/buckets/b/k.versions/v_"+id].Attributes = &filer_pb.FuseAttributes{Mtime: old.Unix()}
	f.updateErr = status.Error(codes.Internal, "store is down")
	require.Error(t, s3a.healVersionsPointer("b", "k"))

	f.entries["/buckets/b/k"] = &filer_pb.Entry{Name: "k", Attributes: &filer_pb.FuseAttributes{Mtime: old.Add(time.Hour).Unix()}}
	require.NoError(t, s3a.healVersionsPointer("b", "k"), "the null object is current")
	delete(f.entries, "/buckets/b/k")

	f.updateErr = nil
	require.NoError(t, s3a.healVersionsPointer("b", "k"))
	require.Equal(t, "v_"+id, string(f.entries["/buckets/b/k.versions"].Extended[s3_constants.ExtLatestVersionFileNameKey]))
}

// The null delete marker of the key "v_null" has the name of the key, and is no null object.
func TestHealVersionsPointerRetriesAFailedRepairOfAKeyNamedLikeItsMarker(t *testing.T) {
	old := time.Now().Add(-2 * staleVersionPointerGrace)
	s3a, f := newHealPointerServer(t, &filer_pb.Entry{}, "")
	stored := committedAt(&filer_pb.Entry{Name: "v_null.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
		s3_constants.ExtLatestVersionIdKey:       []byte("null"),
		s3_constants.ExtLatestVersionFileNameKey: []byte("../k2.versions/v_null"),
	}}, old)
	f.entries["/buckets/b/v_null.versions"] = stored
	f.entries["/buckets/b/v_null.versions/v_null"] = &filer_pb.Entry{
		Name:       "v_null",
		Attributes: &filer_pb.FuseAttributes{Mtime: old.Unix()},
		Extended: map[string][]byte{
			s3_constants.ExtVersionIdKey:    []byte("null"),
			s3_constants.ExtDeleteMarkerKey: []byte("true"),
		},
	}
	f.updateErr = status.Error(codes.Internal, "store is down")
	require.Error(t, s3a.healVersionsPointer("b", "v_null"))
	f.updateErr = nil
	require.NoError(t, s3a.healVersionsPointer("b", "v_null"))
	require.Equal(t, "v_null", string(f.entries["/buckets/b/v_null.versions"].Extended[s3_constants.ExtLatestVersionFileNameKey]))
}
