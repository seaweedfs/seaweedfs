package shell

import (
	"context"
	"io"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	s3_constants "github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// The heal clears the pointer only while the directory still names the file
// the audit found missing; a version written since then has moved it.
func TestHealStrandedPointerIsConditional(t *testing.T) {
	fake := &conditionalUpdateFiler{}
	entry := &filer_pb.Entry{Name: "obj.versions", IsDirectory: true, Extended: map[string][]byte{
		s3_constants.ExtLatestVersionIdKey:       []byte("v1"),
		s3_constants.ExtLatestVersionFileNameKey: []byte("v_v1"),
		"keep":                                   []byte("x"),
	}}
	if err := healStrandedPointer(context.Background(), fake, "/buckets/b", entry); err != nil {
		t.Fatalf("heal: %v", err)
	}

	clauses := fake.req.GetCondition().GetClauses()
	if len(clauses) != 1 || clauses[0].Kind != filer_pb.WriteCondition_IF_ENTRY_EQUAL {
		t.Fatalf("heal must be conditioned on the audited entry, got %v", fake.req.GetCondition())
	}
	if string(clauses[0].ExpectedEntry.Extended[s3_constants.ExtLatestVersionIdKey]) != "v1" {
		t.Fatalf("expected entry must hold the pointer the audit saw, got %v", clauses[0].ExpectedEntry.Extended)
	}
	written := fake.req.Entry.Extended
	_, idKept := written[s3_constants.ExtLatestVersionIdKey]
	_, nameKept := written[s3_constants.ExtLatestVersionFileNameKey]
	if idKept || nameKept || string(written["keep"]) != "x" {
		t.Fatalf("written entry must clear only the pointer, got %v", written)
	}
}

// The heal removes a folder only while it is as listed.
func TestRemoveEmptyVersionsDirIsConditional(t *testing.T) {
	entry := &filer_pb.Entry{Name: "obj.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
	fake := &stubFilerSvc{txnResp: &filer_pb.ObjectTransactionResponse{}}
	if err := removeEmptyVersionsDir(context.Background(), fake, "/buckets/b", entry); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if len(fake.deleteReqs) != 0 || len(fake.txnReqs) != 1 {
		t.Fatalf("want one transaction and no plain delete, got %d and %d", len(fake.txnReqs), len(fake.deleteReqs))
	}
	req := fake.txnReqs[0]
	clauses := req.GetCondition().GetClauses()
	if len(clauses) != 1 || clauses[0].Kind != filer_pb.WriteCondition_IF_ENTRY_EQUAL || !proto.Equal(clauses[0].ExpectedEntry, entry) {
		t.Fatalf("the removal must be conditioned on the listed entry, got %v", req.GetCondition())
	}
	if req.LockKey != "/buckets/b/obj.versions" || req.RouteKey != objectRouteKey("/buckets/b/obj") {
		t.Fatalf("lock %q route %q", req.LockKey, req.RouteKey)
	}

	fake.txnResp = &filer_pb.ObjectTransactionResponse{Error: "precondition failed", ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}
	if err := removeEmptyVersionsDir(context.Background(), fake, "/buckets/b", entry); err == nil {
		t.Fatal("a refused removal must be reported")
	}
}

type versionsAuditFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	entry    *filer_pb.Entry
	removals atomic.Int32
}

func (f *versionsAuditFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	if req.Directory != "/buckets/b" || req.StartFromFileName != "" {
		return nil
	}
	return stream.Send(&filer_pb.ListEntriesResponse{Entry: f.entry})
}

func (f *versionsAuditFiler) ObjectTransaction(context.Context, *filer_pb.ObjectTransactionRequest) (*filer_pb.ObjectTransactionResponse, error) {
	f.removals.Add(1)
	return &filer_pb.ObjectTransactionResponse{}, nil
}

// Nothing tells an empty marker of an old release from a versions folder, so the audit
// leaves it.
func TestVersionsAuditHealKeepsAMarker(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mime    string
		removed bool
	}{
		{"folder", "", true},
		{"marker without metadata", s3_constants.FolderMimeType, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filer := &versionsAuditFiler{entry: &filer_pb.Entry{Name: "obj.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: tc.mime}}}
			commandEnv, cleanup := newFsTestCommandEnv(t, filer)
			defer cleanup()
			if err := (&commandS3VersionsAudit{}).Do([]string{"-prefix", "/buckets/b", "-heal"}, commandEnv, io.Discard); err != nil {
				t.Fatal(err)
			}
			if got := filer.removals.Load() == 1; got != tc.removed {
				t.Errorf("removed = %v, want %v", got, tc.removed)
			}
		})
	}
}

// failingAuditFiler fails the first listing of unreadable.versions, and does not remove
// refused.versions.
type failingAuditFiler struct {
	*fsDuTestFilerServer
	listings, removals atomic.Int32
}

func (f *failingAuditFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	if req.Directory == "/buckets/b/unreadable.versions" && f.listings.Add(1) == 1 {
		return status.Error(codes.Unavailable, "store is away")
	}
	return f.fsDuTestFilerServer.ListEntries(req, stream)
}

func (f *failingAuditFiler) ObjectTransaction(_ context.Context, req *filer_pb.ObjectTransactionRequest) (*filer_pb.ObjectTransactionResponse, error) {
	if req.LockKey == "/buckets/b/refused.versions" {
		return nil, status.Error(codes.Unavailable, "store is away")
	}
	f.removals.Add(1)
	return &filer_pb.ObjectTransactionResponse{}, nil
}

// What could not be looked at or healed is an error, once the other folders are done.
func TestVersionsAuditFailsWhenAFolderIsLeftOut(t *testing.T) {
	filer := &failingAuditFiler{fsDuTestFilerServer: newFsDuTestFilerServer()}
	for _, name := range []string{"refused", "unreadable", "z"} {
		filer.addDir("/buckets/b/" + name + ".versions")
	}
	commandEnv, cleanup := newFsTestCommandEnv(t, filer)
	defer cleanup()
	err := (&commandS3VersionsAudit{}).Do([]string{"-prefix", "/buckets/b", "-heal"}, commandEnv, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "failed to list 1 and to heal 1") {
		t.Errorf("error = %v, want both folders counted", err)
	}
	if got := filer.removals.Load(); got != 1 {
		t.Errorf("removed %d folders, want the third", got)
	}
}
