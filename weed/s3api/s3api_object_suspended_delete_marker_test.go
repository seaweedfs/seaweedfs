package s3api

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// In a suspended bucket too, deleting "p" leaves the marker of "p/", which is
// stored at the same path, and records the delete of "p".
func TestSuspendedDeleteLeavesTheDirectoryMarkerBesideIt(t *testing.T) {
	for _, routed := range []bool{false, true} {
		for _, batch := range []bool{false, true} {
			for _, body := range []string{"", "hello"} {
				for _, nested := range []bool{false, true} {
					t.Run(fmt.Sprintf("routed=%v/batch=%v/body=%q/nested=%v", routed, batch, body, nested), func(t *testing.T) {
						s3a, filer := newDeleteKeyPServer(t, routed)
						s3a.iam = &IdentityAccessManagement{}
						s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningSuspended})
						written := putMarkerP(t, s3a, filer, body, map[string]string{"Content-Type": "application/x-directory", "X-Amz-Meta-V": "k5"}).String()
						filer.mu.Lock()
						filer.entries["/buckets/b/p.versions"] = &filer_pb.Entry{Name: "p.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
						if nested {
							filer.entries["/buckets/b/p/c"] = childOfP()
						}
						filer.mu.Unlock()

						if batch {
							require.Empty(t, batchDelete(t, s3a, "p", "").Errors)
						} else {
							deleteKeyP(t, s3a)
						}

						filer.mu.Lock()
						defer filer.mu.Unlock()
						stored := filer.entries["/buckets/b/p"]
						require.NotNil(t, stored, "deleting p removed the marker p/")
						require.Equal(t, written, stored.String())
						require.Equal(t, nested, filer.entries["/buckets/b/p/c"] != nil)
						require.NotNil(t, filer.entries["/buckets/b/p.versions/v_null"])
						require.Equal(t, "v_null", string(filer.entries["/buckets/b/p.versions"].Extended[s3_constants.ExtLatestVersionFileNameKey]))
					})
				}
			}
		}
	}
}

// What is at the path when the delete commits decides, not what was read before.
func TestSuspendedDeleteCommitsOnTheEntryAsRead(t *testing.T) {
	file := &filer_pb.Entry{Name: "k", Attributes: &filer_pb.FuseAttributes{FileSize: 1}}
	rewritten := &filer_pb.Entry{Name: "k", Attributes: &filer_pb.FuseAttributes{FileSize: 2}}
	marker := &filer_pb.Entry{Name: "k", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: s3_constants.FolderMimeType}}
	object := &filer_pb.Entry{Name: "k", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: s3_constants.FolderMimeType, FileSize: 1},
		Extended: map[string][]byte{s3_constants.SeaweedFSPrefixObject: []byte("true")}}
	for _, tc := range []struct {
		name       string
		read, held *filer_pb.Entry
		ifMatch    string
		wantCode   int
		wantKept   bool
	}{
		{name: "marker written meanwhile", read: file, held: marker, wantCode: http.StatusNoContent, wantKept: true},
		{name: "marker written where nothing was", held: marker, wantCode: http.StatusNoContent, wantKept: true},
		{name: "object stored on the marker meanwhile", read: marker, held: object, wantCode: http.StatusNoContent},
		{name: "object written again", read: file, held: rewritten, wantCode: http.StatusNoContent},
		{name: "object deleted meanwhile", read: file, wantCode: http.StatusNoContent},
		{name: "marker written meanwhile, If-Match", read: file, held: marker, ifMatch: "*", wantCode: http.StatusPreconditionFailed, wantKept: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a, atOwner, _ := suspendedDeleteServer(t)
			s3a.iam = &IdentityAccessManagement{}
			for path := range atOwner.entries {
				if path != "/buckets/b" {
					delete(atOwner.entries, path)
				}
			}
			put := func(entry *filer_pb.Entry) {
				delete(atOwner.entries, "/buckets/b/k")
				if entry != nil {
					atOwner.entries["/buckets/b/k"] = proto.Clone(entry).(*filer_pb.Entry)
				}
			}
			put(tc.read)
			atOwner.txnCheck = func(*filer_pb.ObjectTransactionRequest) {
				if atOwner.txnCount == 1 {
					put(tc.held)
				}
			}

			r := httptest.NewRequest(http.MethodDelete, "/b/k", nil)
			if tc.ifMatch != "" {
				r.Header.Set(s3_constants.IfMatch, tc.ifMatch)
			}
			w := httptest.NewRecorder()
			s3a.DeleteObjectHandler(w, mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "k"}))
			require.Equal(t, tc.wantCode, w.Code, w.Body.String())

			atOwner.mu.Lock()
			defer atOwner.mu.Unlock()
			if tc.wantKept {
				require.True(t, proto.Equal(tc.held, atOwner.entries["/buckets/b/k"]))
			} else {
				require.NotContains(t, atOwner.entries, "/buckets/b/k")
			}
			require.Equal(t, tc.wantCode == http.StatusNoContent, atOwner.entries["/buckets/b/k.versions/v_null"] != nil)
		})
	}
}

// A filer behind the unreachable owner may answer the read with the object the
// marker has replaced.
func TestSuspendedDeleteLeavesTheMarkerAStaleFilerMisses(t *testing.T) {
	s3a, atOwner, atDefault := suspendedDeleteServer(t)
	s3a.iam = &IdentityAccessManagement{}
	marker := &filer_pb.Entry{Name: "k", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: s3_constants.FolderMimeType}}
	atOwner.entries["/buckets/b/k"] = proto.Clone(marker).(*filer_pb.Entry)
	atDefault.txnCheck = func(req *filer_pb.ObjectTransactionRequest) {
		atDefault.txnResp, _ = atOwner.ObjectTransaction(context.Background(), req)
	}
	s3a.option.UnreachableOwnerTTL = time.Minute
	s3a.markOwnerUnreachable(s3a.objectWriteOwner("b", "k"))

	r := httptest.NewRequest(http.MethodDelete, "/b/k", nil)
	w := httptest.NewRecorder()
	s3a.DeleteObjectHandler(w, mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "k"}))
	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())

	atOwner.mu.Lock()
	defer atOwner.mu.Unlock()
	require.True(t, proto.Equal(marker, atOwner.entries["/buckets/b/k"]))
	require.NotNil(t, atOwner.entries["/buckets/b/k.versions/v_null"])
}

// A hold put on the object after the delete read it refuses the delete.
func TestSuspendedDeleteRefusesAHoldPutMeanwhile(t *testing.T) {
	s3a, atOwner, _ := suspendedDeleteServer(t)
	atOwner.txnCheck = func(*filer_pb.ObjectTransactionRequest) {
		atOwner.entries["/buckets/b/k"].Extended[s3_constants.ExtLegalHoldKey] = []byte(s3_constants.LegalHoldOn)
	}
	_, code, settled := s3a.routedSuspendedDelete(context.Background(), s3a.objectWriteOwner("b", "k"), "b", "k", true, false, nil)
	require.True(t, settled)
	require.Equal(t, s3err.ErrAccessDenied, code)
	require.Contains(t, atOwner.entries, "/buckets/b/k")
	require.NotContains(t, atOwner.entries, "/buckets/b/k.versions/v_null")
}

// A key that keeps changing fails the delete in the end, with nothing deleted.
func TestSuspendedDeleteGivesUpOnABusyKey(t *testing.T) {
	defer func(timeout time.Duration) { busyKeyDeleteTimeout = timeout }(busyKeyDeleteTimeout)
	busyKeyDeleteTimeout = 50 * time.Millisecond
	s3a, atOwner, atDefault := suspendedDeleteServer(t)
	atOwner.txnCheck = func(*filer_pb.ObjectTransactionRequest) {
		atOwner.entries["/buckets/b/k"].Attributes.FileSize++
	}
	r := httptest.NewRequest(http.MethodDelete, "/b/k", nil)
	_, code := s3a.deleteVersionedObject(r, "b", "k", "", s3_constants.VersioningSuspended, nil)
	require.Equal(t, s3err.ErrInternalError, code)
	require.Contains(t, atOwner.entries, "/buckets/b/k")
	require.Contains(t, atDefault.entries, "/buckets/b/k")
}
