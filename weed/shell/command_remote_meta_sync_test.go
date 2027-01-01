package shell

import (
	"context"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type exclusiveCreateFiler struct {
	filer_pb.SeaweedFilerClient
	resp *filer_pb.CreateEntryResponse
	req  *filer_pb.CreateEntryRequest
}

func (s *exclusiveCreateFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest, _ ...grpc.CallOption) (*filer_pb.CreateEntryResponse, error) {
	s.req = req
	return s.resp, nil
}

// meta.sync updates entries from a directory listing taken once per
// directory; a file written locally after that listing must not be reset to
// the remote pointer.
func TestDoSaveRemoteEntryIsConditionedOnTheListedEntry(t *testing.T) {
	listed := &filer_pb.Entry{
		Name:        "f",
		Attributes:  &filer_pb.FuseAttributes{FileSize: 3, Mtime: 10, MtimeNs: 5e8},
		Chunks:      []*filer_pb.FileChunk{{Fid: &filer_pb.FileId{VolumeId: 3, FileKey: 1, Cookie: 7}}},
		RemoteEntry: &filer_pb.RemoteEntry{StorageName: "r", RemoteETag: "old", RemoteSize: 3, RemoteMtime: 10},
	}
	remote := &filer_pb.RemoteEntry{StorageName: "r", RemoteETag: "new", RemoteSize: 5, RemoteMtime: 20}

	for _, tc := range []struct {
		name  string
		err   error
		stale bool
	}{
		{"unchanged", nil, false},
		{"written since listed", status.Error(codes.FailedPrecondition, "precondition failed"), true},
		{"deleted since listed", status.Error(codes.NotFound, "not found"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &conditionalUpdateFiler{err: tc.err}
			stale, err := doSaveRemoteEntry(fake, "/buckets/b", proto.Clone(listed).(*filer_pb.Entry), remote)
			if stale != tc.stale || (err != nil) != (tc.err != nil) {
				t.Fatalf("stale=%v err=%v, want stale=%v err=%v", stale, err, tc.stale, tc.err)
			}
			clauses := fake.req.GetCondition().GetClauses()
			if len(clauses) != 1 || clauses[0].Kind != filer_pb.WriteCondition_IF_ENTRY_EQUAL || !proto.Equal(clauses[0].ExpectedEntry, listed) {
				t.Fatalf("condition %v must expect the listed entry", fake.req.GetCondition())
			}
			written := fake.req.Entry
			if len(written.Chunks) != 0 || !proto.Equal(written.RemoteEntry, remote) || written.Attributes.FileSize != 5 ||
				written.Attributes.Mtime != 20 || written.Attributes.MtimeNs != 0 {
				t.Fatalf("written entry %v must point at the new remote copy", written)
			}
		})
	}
}

// A name missing from the listing may be created locally before meta.sync
// gets to it; the remote-only entry must not replace it.
func TestCreateRemoteEntryKeepsAnEntryCreatedSinceListed(t *testing.T) {
	child := &remoteChild{remoteEntry: &filer_pb.RemoteEntry{StorageName: "r", RemoteSize: 5, RemoteMtime: 20}}

	for _, tc := range []struct {
		name   string
		resp   *filer_pb.CreateEntryResponse
		output string
		err    bool
	}{
		{"absent", &filer_pb.CreateEntryResponse{}, "/buckets/b/f (create)", false},
		{"created since listed", &filer_pb.CreateEntryResponse{Error: "exists", ErrorCode: filer_pb.FilerError_ENTRY_ALREADY_EXISTS}, "/buckets/b/f (skip, created since listed)", false},
		{"refused", &filer_pb.CreateEntryResponse{Error: "read only", ErrorCode: filer_pb.FilerError_READ_ONLY}, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &exclusiveCreateFiler{resp: tc.resp}
			var out strings.Builder
			taken, err := createRemoteEntry(context.Background(), fake, &out, util.FullPath("/buckets/b"), "f", child, "r")
			if (err != nil) != tc.err || taken != (tc.resp.ErrorCode == filer_pb.FilerError_ENTRY_ALREADY_EXISTS) {
				t.Fatalf("taken=%v err=%v, want error %v", taken, err, tc.err)
			}
			if !fake.req.OExcl {
				t.Fatalf("create of %s must be exclusive", fake.req.Entry.Name)
			}
			if got := strings.TrimSpace(out.String()); got != tc.output {
				t.Fatalf("output %q, want %q", got, tc.output)
			}
		})
	}
}

// The age filters of remote.cache and remote.uncache go by the creation time,
// which for an imported file is its modification time on the remote.
func TestCreateRemoteEntrySetsTheCreationTime(t *testing.T) {
	child := &remoteChild{remoteEntry: &filer_pb.RemoteEntry{StorageName: "r", RemoteSize: 5, RemoteMtime: 20}}
	fake := &exclusiveCreateFiler{resp: &filer_pb.CreateEntryResponse{}}
	var out strings.Builder
	if _, err := createRemoteEntry(context.Background(), fake, &out, util.FullPath("/buckets/b"), "f", child, "r"); err != nil {
		t.Fatal(err)
	}
	if attributes := fake.req.Entry.Attributes; attributes.Crtime != 20 || attributes.Mtime != 20 {
		t.Fatalf("crtime %d mtime %d, want 20 for both", attributes.Crtime, attributes.Mtime)
	}
}

type takenNameFiler struct {
	stubFilerSvc
	creates []string
}

func (s *takenNameFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest, _ ...grpc.CallOption) (*filer_pb.CreateEntryResponse, error) {
	s.creates = append(s.creates, string(util.FullPath(req.Directory).Child(req.Entry.Name)))
	return &filer_pb.CreateEntryResponse{Error: "exists", ErrorCode: filer_pb.FilerError_ENTRY_ALREADY_EXISTS}, nil
}

type listingRemote struct {
	remote_storage.RemoteStorageClient
	dirs map[string]map[string]bool
}

func (r *listingRemote) ListDirectory(_ context.Context, loc *remote_pb.RemoteStorageLocation, visitFn remote_storage.VisitFunc) error {
	for name, isDirectory := range r.dirs[loc.Path] {
		if err := visitFn(loc.Path, name, isDirectory, &filer_pb.RemoteEntry{StorageName: "r", RemoteSize: 1, RemoteMtime: 1}); err != nil {
			return err
		}
	}
	return nil
}

// A remote directory whose name is taken locally after the listing is only
// descended into when the name now holds a directory: creating remote
// children under a local file would turn that file into a directory.
func TestPullMetadataDirectoryDescendsOnlyIntoATakenDirectory(t *testing.T) {
	remote := &listingRemote{dirs: map[string]map[string]bool{
		"/":     {"docs": true},
		"/docs": {"a.txt": false},
	}}
	for _, tc := range []struct {
		name    string
		isDir   bool
		creates []string
	}{
		{"taken by a file", false, []string{"/buckets/b/docs"}},
		{"taken by a directory", true, []string{"/buckets/b/docs", "/buckets/b/docs/a.txt"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &takenNameFiler{stubFilerSvc: stubFilerSvc{lookupResp: &filer_pb.LookupDirectoryEntryResponse{
				Entry: &filer_pb.Entry{Name: "docs", IsDirectory: tc.isDir},
			}}}
			var out strings.Builder
			loc := &remote_pb.RemoteStorageLocation{Name: "r", Bucket: "rb", Path: "/"}
			if err := pullMetadataDirectory(context.Background(), fake, &out, remote, util.FullPath("/buckets/b"), loc, false, false); err != nil {
				t.Fatalf("sync: %v", err)
			}
			if strings.Join(fake.creates, ",") != strings.Join(tc.creates, ",") {
				t.Fatalf("creates %v, want %v", fake.creates, tc.creates)
			}
		})
	}
}

type deleteRecordingFiler struct {
	takenNameFiler
	listing map[string][]*filer_pb.Entry
}

func (s *deleteRecordingFiler) ListEntries(_ context.Context, req *filer_pb.ListEntriesRequest, _ ...grpc.CallOption) (filer_pb.SeaweedFiler_ListEntriesClient, error) {
	return &stubListStream{entries: s.listing[req.Directory]}, nil
}

// A remote-backed entry that meta.sync drops may be replaced locally after the
// directory listing; the delete must only remove the listed version. A listing of
// a directory can stamp it, so that one is looked up again.
func TestPullMetadataDirectoryDeletesOnlyTheListedEntry(t *testing.T) {
	file := func(mtime int64) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{Mtime: mtime, MtimeNs: 5, FileSize: 1}, RemoteEntry: &filer_pb.RemoteEntry{StorageName: "r", RemoteSize: 1, RemoteMtime: mtime}}
	}
	directory := func(mtime int64, extended map[string][]byte) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "f", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: mtime}, Extended: extended, RemoteEntry: &filer_pb.RemoteEntry{StorageName: "r"}}
	}
	stamp := map[string][]byte{"remote.listing.synced_at": []byte("30")}

	for _, tc := range []struct {
		name        string
		listed      *filer_pb.Entry
		now         *filer_pb.Entry // what a lookup finds before the delete, if anything
		remote      map[string]bool
		deleteStale bool
		want        *filer_pb.Entry // the entry to delete, if any
	}{
		{"remote turned the file into a directory", file(10), nil, map[string]bool{"f": true}, false, file(10)},
		{"file gone from the remote", file(10), nil, map[string]bool{}, true, file(10)},
		{"empty directory gone from the remote", directory(20, nil), directory(20, nil), map[string]bool{}, true, directory(20, nil)},
		{"empty directory stamped since", directory(20, nil), directory(20, stamp), map[string]bool{}, true, directory(20, stamp)},
		{"empty directory made anew since", directory(20, nil), directory(21, nil), map[string]bool{}, true, nil},
		{"empty directory replaced by an older file", directory(20, nil), file(10), map[string]bool{}, true, nil},
		{"empty directory deleted since", directory(20, nil), nil, map[string]bool{}, true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := stubFilerSvc{txnResp: &filer_pb.ObjectTransactionResponse{}}
			if tc.now != nil {
				stub.lookupResp = &filer_pb.LookupDirectoryEntryResponse{Entry: tc.now}
			} else {
				stub.lookupErr = filer_pb.ErrNotFound
			}
			fake := &deleteRecordingFiler{
				takenNameFiler: takenNameFiler{stubFilerSvc: stub},
				listing:        map[string][]*filer_pb.Entry{"/buckets/b": {tc.listed}},
			}
			remote := &listingRemote{dirs: map[string]map[string]bool{"/": tc.remote}}
			var out strings.Builder
			loc := &remote_pb.RemoteStorageLocation{Name: "r", Bucket: "rb", Path: "/"}
			if err := pullMetadataDirectory(context.Background(), fake, &out, remote, util.FullPath("/buckets/b"), loc, tc.deleteStale, false); err != nil {
				t.Fatalf("sync: %v", err)
			}
			if tc.want == nil {
				if len(fake.txnReqs) != 0 {
					t.Fatalf("requests %v, want none", fake.txnReqs)
				}
				return
			}
			want := &filer_pb.ObjectTransactionRequest{
				LockKey:  "/buckets/b/f",
				RouteKey: "s3.object.write:/buckets/b/f",
				Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
					Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: tc.want,
				}}},
				Mutations: []*filer_pb.ObjectMutation{{
					Type: filer_pb.ObjectMutation_DELETE, Directory: "/buckets/b", Name: "f", IsDeleteData: true, KeepRemoteObject: true,
				}},
			}
			if len(fake.txnReqs) != 1 || !proto.Equal(fake.txnReqs[0], want) {
				t.Fatalf("requests %v, want the delete of what was listed: %v", fake.txnReqs, want)
			}
		})
	}
}

// What takes the place of a listed entry is kept and reported, and nothing is
// created in its place.
func TestPullMetadataDirectoryReportsAKeptEntry(t *testing.T) {
	file := &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{Mtime: 10, FileSize: 1}, RemoteEntry: &filer_pb.RemoteEntry{StorageName: "r", RemoteSize: 1, RemoteMtime: 10}}
	directory := &filer_pb.Entry{Name: "f", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: 10}, RemoteEntry: &filer_pb.RemoteEntry{StorageName: "r"}}
	deleted := &filer_pb.ObjectTransactionResponse{}
	changed := &filer_pb.ObjectTransactionResponse{Error: "precondition failed", ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}
	notEmpty := &filer_pb.ObjectTransactionResponse{Error: "mutation 0: " + filer.MsgFailDelNonEmptyFolder + ": /buckets/b/f"}
	for _, tc := range []struct {
		name        string
		listed      *filer_pb.Entry
		remote      map[string]bool
		deleteStale bool
		answer      *filer_pb.ObjectTransactionResponse
		want        string
		creates     int
	}{
		{"stale file kept", file, map[string]bool{}, true, changed, "/buckets/b/f (skip, changed since listed)\n", 0},
		{"stale file deleted", file, map[string]bool{}, true, deleted, "/buckets/b/f (delete)\n", 0},
		{"file replaced by a remote directory kept", file, map[string]bool{"f": true}, false, changed, "/buckets/b/f (skip, changed since listed)\n", 0},
		{"file replaced by a remote directory deleted", file, map[string]bool{"f": true}, false, deleted, "/buckets/b/f (delete)\n/buckets/b/f (skip, created since listed)\n", 1},
		{"stale directory that got an entry", directory, map[string]bool{}, true, notEmpty, "/buckets/b/f (skip, changed since listed)\n", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := stubFilerSvc{lookupErr: filer_pb.ErrNotFound, txnResp: tc.answer}
			if tc.listed.IsDirectory {
				stub.lookupErr, stub.lookupResp = nil, &filer_pb.LookupDirectoryEntryResponse{Entry: tc.listed}
			}
			fake := &deleteRecordingFiler{
				takenNameFiler: takenNameFiler{stubFilerSvc: stub},
				listing:        map[string][]*filer_pb.Entry{"/buckets/b": {tc.listed}},
			}
			remote := &listingRemote{dirs: map[string]map[string]bool{"/": tc.remote}}
			var out strings.Builder
			loc := &remote_pb.RemoteStorageLocation{Name: "r", Bucket: "rb", Path: "/"}
			if err := pullMetadataDirectory(context.Background(), fake, &out, remote, util.FullPath("/buckets/b"), loc, tc.deleteStale, false); err != nil {
				t.Fatalf("sync: %v", err)
			}
			if out.String() != tc.want || len(fake.creates) != tc.creates {
				t.Fatalf("output %q with %d creates, want %q with %d", out.String(), len(fake.creates), tc.want, tc.creates)
			}
		})
	}
}

// quotelessRemote lists one file, without the quotes of its ETag as Azure does.
type quotelessRemote struct {
	remote_storage.RemoteStorageClient
	etag string
}

func (r *quotelessRemote) ListDirectory(_ context.Context, loc *remote_pb.RemoteStorageLocation, visitFn remote_storage.VisitFunc) error {
	return visitFn(loc.Path, "f", false, &filer_pb.RemoteEntry{StorageName: "r", RemoteETag: r.etag, RemoteSize: 1, RemoteMtime: 10})
}

type listedUpdateFiler struct {
	conditionalUpdateFiler
	listing []*filer_pb.Entry
}

func (s *listedUpdateFiler) ListEntries(context.Context, *filer_pb.ListEntriesRequest, ...grpc.CallOption) (filer_pb.SeaweedFiler_ListEntriesClient, error) {
	return &stubListStream{entries: s.listing}, nil
}

// The stamp of a file that was uploaded has the ETag with its quotes.
func TestPullMetadataDirectoryKeepsTheCopyOfAnUploadedFile(t *testing.T) {
	for etag, wantUpdate := range map[string]bool{"e1": false, "e2": true} {
		fake := &listedUpdateFiler{listing: []*filer_pb.Entry{{
			Name:        "f",
			Attributes:  &filer_pb.FuseAttributes{Mtime: 10, FileSize: 1},
			Chunks:      []*filer_pb.FileChunk{{FileId: "1,01", Size: 1}},
			RemoteEntry: &filer_pb.RemoteEntry{StorageName: "r", RemoteETag: `"e1"`, RemoteSize: 1, RemoteMtime: 10, LastLocalSyncTsNs: 11e9},
		}}}
		var out strings.Builder
		loc := &remote_pb.RemoteStorageLocation{Name: "r", Bucket: "rb", Path: "/"}
		if err := pullMetadataDirectory(context.Background(), fake, &out, &quotelessRemote{etag: etag}, util.FullPath("/buckets/b"), loc, true, false); err != nil {
			t.Fatalf("sync: %v", err)
		}
		if updated := fake.req != nil; updated != wantUpdate {
			t.Errorf("listed with ETag %s: updated %v, want %v: %s", etag, updated, wantUpdate, out.String())
		}
	}
}

// A directory can also be the object that the remote lists under its name: it is not
// made anew, which would take its tags and its owner.
func TestPullMetadataDirectoryKeepsAnObjectWithKeysBelowIt(t *testing.T) {
	object := func(stamp *filer_pb.RemoteEntry) *filer_pb.Entry {
		entry := &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{Mtime: 1, FileSize: 1}, RemoteEntry: stamp,
			Chunks: []*filer_pb.FileChunk{{FileId: "1,01", Size: 1}}}
		entry.MarkPrefixObject()
		return entry
	}
	synced := object(&filer_pb.RemoteEntry{StorageName: "r", RemoteSize: 1, RemoteMtime: 1, LastLocalSyncTsNs: 2e9})
	moved := object(&filer_pb.RemoteEntry{StorageName: "r", RemoteSize: 1, RemoteMtime: 1})
	for name, tt := range map[string]struct {
		listed  *filer_pb.Entry
		remote  map[string]bool
		deletes int
	}{
		"listed":                 {synced, map[string]bool{"f": false}, 0},
		"gone from the remote":   {synced, map[string]bool{}, 1},
		"not on the remote, yet": {moved, map[string]bool{}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			fake := &deleteRecordingFiler{
				takenNameFiler: takenNameFiler{stubFilerSvc: stubFilerSvc{
					lookupResp: &filer_pb.LookupDirectoryEntryResponse{Entry: tt.listed}, txnResp: &filer_pb.ObjectTransactionResponse{}}},
				listing: map[string][]*filer_pb.Entry{"/buckets/b": {tt.listed}},
			}
			remote := &listingRemote{dirs: map[string]map[string]bool{"/": tt.remote}}
			var out strings.Builder
			loc := &remote_pb.RemoteStorageLocation{Name: "r", Bucket: "rb", Path: "/"}
			if err := pullMetadataDirectory(context.Background(), fake, &out, remote, util.FullPath("/buckets/b"), loc, true, false); err != nil {
				t.Fatalf("sync: %v", err)
			}
			if len(fake.txnReqs) != tt.deletes || len(fake.creates) != 0 {
				t.Fatalf("%d deletes and creates %v, want %d deletes: %s", len(fake.txnReqs), fake.creates, tt.deletes, out.String())
			}
		})
	}
}
