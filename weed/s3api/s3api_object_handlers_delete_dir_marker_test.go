package s3api

import (
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/xml"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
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

// The ways an unversioned bucket deletes the key "p": DeleteObject under the
// object write lock, DeleteObject routed to the key's write owner, and
// DeleteObjects.
var deleteKeyPPaths = []struct {
	name   string
	routed bool
	delete func(t *testing.T, s3a *S3ApiServer)
}{
	{name: "DeleteObject", delete: deleteKeyP},
	{name: "DeleteObject routed to the owner", routed: true, delete: deleteKeyP},
	{name: "DeleteObjects", delete: func(t *testing.T, s3a *S3ApiServer) {
		body := `<Delete><Object><Key>p</Key></Object></Delete>`
		r := httptest.NewRequest(http.MethodPost, "/b?delete", strings.NewReader(body))
		sum := md5.Sum([]byte(body))
		r.Header.Set("Content-Md5", base64.StdEncoding.EncodeToString(sum[:]))
		w := httptest.NewRecorder()
		s3a.DeleteMultipleObjectsHandler(w, mux.SetURLVars(r, map[string]string{"bucket": "b"}))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var result DeleteObjectsResponse
		require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &result))
		require.Empty(t, result.Errors)
		require.Equal(t, []ObjectIdentifier{{Key: "p"}}, result.DeletedObjects)
	}},
}

func deleteKeyP(t *testing.T, s3a *S3ApiServer) {
	rr := deleteInBucketB(s3a, "p")
	require.Equal(t, http.StatusNoContent, rr.Code, rr.Body.String())
}

// newDeleteKeyPServer is a gateway over one filer, which with routed is also the
// write owner of every key.
func newDeleteKeyPServer(t *testing.T, routed bool) (*S3ApiServer, *ambiguousPutFiler) {
	s3a, filer, _ := newHeaderTestServer(t, "")
	if routed {
		owner := s3a.filerClient.GetCurrentFiler()
		s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, owner)
		s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{owner}, 1)
		_, ok := s3a.routedObjectOwner("b", "p")
		require.True(t, ok, "the delete of p is not routed")
	}
	return s3a, filer
}

// putMarkerP writes the key "p/" as a client does, and returns the entry it is
// stored as: the directory p.
func putMarkerP(t *testing.T, s3a *S3ApiServer, filer *ambiguousPutFiler, body string, headers map[string]string) *filer_pb.Entry {
	req := httptest.NewRequest(http.MethodPut, "/b/p/", strings.NewReader(body))
	req.ContentLength = int64(len(body))
	for name, value := range headers {
		req.Header.Set(name, value)
	}
	rr := httptest.NewRecorder()
	s3a.PutObjectHandler(rr, mux.SetURLVars(req, map[string]string{"bucket": "b", "object": "p/"}))
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	filer.mu.Lock()
	defer filer.mu.Unlock()
	marker := filer.entries["/buckets/b/p"]
	require.True(t, isDirectoryMarkerEntry(marker) && marker.IsDirectoryKeyObject(), "p/ is not stored as a marker: %v", marker)
	return marker
}

// "p" and "p/" are two keys, and the marker of "p/" is stored as the directory
// p, where a delete of "p" by path found it: deleting the key "p", which does
// not exist, removed the marker with its content and metadata, or stripped them
// off when other keys were nested under it. The marker now stays as it was
// written, and the delete still answers as for any key that does not exist.
func TestDeleteObjectLeavesTheDirectoryMarkerBesideIt(t *testing.T) {
	for _, marker := range []struct {
		name    string
		body    string
		headers map[string]string
		nested  bool
	}{
		{name: "empty marker"},
		{name: "marker with content", body: "hello", headers: map[string]string{"Content-Type": "text/plain"}},
		{name: "marker with user metadata", headers: map[string]string{"X-Amz-Meta-V": "k5"}},
		{name: "marker with a key under it", nested: true},
		{name: "marker with content and a key under it", body: "hello", nested: true},
	} {
		for _, path := range deleteKeyPPaths {
			t.Run(marker.name+"/"+path.name, func(t *testing.T) {
				s3a, filer := newDeleteKeyPServer(t, path.routed)
				written := putMarkerP(t, s3a, filer, marker.body, marker.headers).String()
				if marker.nested {
					filer.mu.Lock()
					filer.entries["/buckets/b/p/c"] = childOfP()
					filer.mu.Unlock()
				}

				path.delete(t, s3a)

				filer.mu.Lock()
				defer filer.mu.Unlock()
				stored := filer.entries["/buckets/b/p"]
				require.NotNil(t, stored, "deleting p removed the marker p/")
				require.Equal(t, written, stored.String(), "deleting p changed the marker p/")
				require.Equal(t, marker.body, string(stored.Content))
				if marker.nested {
					require.Equal(t, childOfP().String(), filer.entries["/buckets/b/p/c"].String())
				}
			})
		}
	}
}

// The delete reads the entry at p before it removes it, and a routed write does
// not wait for the object write lock: the object read may be gone and the marker
// "p/" written in its place by the time the delete commits. The removal commits
// only on the entry as read, so the marker written meanwhile stays.
func TestDeleteObjectLeavesADirectoryMarkerWrittenMeanwhile(t *testing.T) {
	for _, path := range deleteKeyPPaths {
		t.Run(path.name, func(t *testing.T) {
			s3a, filer := newDeleteKeyPServer(t, path.routed)
			marker := markerM()
			marker.Name = "p"
			filer.mu.Lock()
			filer.entries["/buckets/b/p"] = &filer_pb.Entry{Name: "p", Content: []byte("object p"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 8}}
			landed := false
			land := func() {
				if !landed {
					landed = true
					filer.entries["/buckets/b/p"] = marker
				}
			}
			filer.beforeDelete = land
			filer.txnCheck = func(*filer_pb.ObjectTransactionRequest) { land() }
			filer.mu.Unlock()

			path.delete(t, s3a)

			filer.mu.Lock()
			defer filer.mu.Unlock()
			require.True(t, landed, "the marker was not written before the delete committed")
			require.NotNil(t, filer.entries["/buckets/b/p"], "deleting p removed the marker p/ written meanwhile")
			require.Equal(t, marker.String(), filer.entries["/buckets/b/p"].String())
		})
	}
}

// What else the entry at p can be is deleted as before: the object p, as a file
// or stored on the directory other keys are nested under, which stays without
// it, and a directory that holds neither key.
func TestDeleteObjectBesideADirectoryMarkerStillDeletesTheObject(t *testing.T) {
	plainDirectory := func() *filer_pb.Entry {
		return &filer_pb.Entry{Name: "p", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)},
			Extended: map[string][]byte{"xattr-user.note": []byte("kept")}}
	}
	for _, shape := range []struct {
		name   string
		entry  func() *filer_pb.Entry
		nested bool
		want   string // of the entry at p: "deleted", "stripped" of the object p, or "unchanged"
	}{
		{name: "file", want: "deleted", entry: func() *filer_pb.Entry {
			return &filer_pb.Entry{Name: "p", Content: []byte("object p"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 8}}
		}},
		{name: "file with chunks", want: "deleted", entry: func() *filer_pb.Entry {
			return &filer_pb.Entry{Name: "p", Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 11},
				Chunks: []*filer_pb.FileChunk{{FileId: "1,0123456789", Size: 11}}}
		}},
		{name: "object on an empty directory", want: "deleted", entry: prefixObjectEntry},
		{name: "object on a directory with keys under it", nested: true, want: "stripped", entry: prefixObjectEntry},
		{name: "file promoted to a directory", nested: true, want: "stripped", entry: promotedFileEntry},
		{name: "empty directory without a marker", want: "deleted", entry: plainDirectory},
		{name: "directory without a marker", nested: true, want: "unchanged", entry: plainDirectory},
	} {
		for _, path := range deleteKeyPPaths {
			t.Run(shape.name+"/"+path.name, func(t *testing.T) {
				s3a, filer := newDeleteKeyPServer(t, path.routed)
				filer.mu.Lock()
				filer.entries["/buckets/b/p"] = shape.entry()
				if shape.nested {
					filer.entries["/buckets/b/p/c"] = childOfP()
				}
				filer.mu.Unlock()

				path.delete(t, s3a)

				filer.mu.Lock()
				defer filer.mu.Unlock()
				stored := filer.entries["/buckets/b/p"]
				switch shape.want {
				case "deleted":
					require.Nil(t, stored, "p was not deleted")
				case "stripped":
					require.NotNil(t, stored, "the directory other keys are nested under is gone")
					require.True(t, stored.IsDirectory)
					require.False(t, stored.IsDirectoryKeyObject(), "the object p is still stored: %v", stored)
					require.False(t, stored.IsPrefixObject())
				case "unchanged":
					require.Equal(t, shape.entry().String(), stored.String())
				}
				if shape.nested {
					require.Equal(t, childOfP().String(), filer.entries["/buckets/b/p/c"].String())
				}
			})
		}
	}
}

// The lookup may be answered by a filer other than the owner, which can still
// hold the marker p/ when the owner already holds the object p. The marker is
// kept only once the owner confirms it, so the object is deleted, not left
// behind a 204.
func TestDeleteObjectKeepsOnlyADirectoryMarkerTheOwnerHolds(t *testing.T) {
	for _, path := range deleteKeyPPaths {
		t.Run(path.name, func(t *testing.T) {
			s3a, filer := newDeleteKeyPServer(t, path.routed)
			marker := markerM()
			marker.Name = "p"
			object := &filer_pb.Entry{Name: "p", Content: []byte("object p"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 8}}
			filer.mu.Lock()
			filer.entries["/buckets/b/p"] = object
			stale := true
			filer.beforeLookup = func(key string) {
				if stale && key == "/buckets/b/p" {
					filer.entries[key] = marker
				}
			}
			filer.txnCheck = func(*filer_pb.ObjectTransactionRequest) {
				if stale {
					stale = false
					filer.entries["/buckets/b/p"] = object
				}
			}
			filer.mu.Unlock()

			path.delete(t, s3a)

			filer.mu.Lock()
			defer filer.mu.Unlock()
			require.False(t, stale, "the marker was kept without asking the owner")
			require.Nil(t, filer.entries["/buckets/b/p"], "the object p the owner holds was not deleted")
		})
	}
}

// A filer without ObjectTransaction commits every write under the object write
// lock, so the routed delete leaves the plain delete to the locked path.
func TestRoutedDeleteTakesTheWriteLockOnAFilerWithoutTransactions(t *testing.T) {
	s3a, filer := newDeleteKeyPServer(t, true)
	locked, unlockedDelete := false, false
	s3a.newObjectWriteLock = func(bucket, object string) (objectWriteLock, error) {
		filer.mu.Lock()
		locked = true
		filer.mu.Unlock()
		return noopObjectWriteLock{}, nil
	}
	filer.mu.Lock()
	filer.entries["/buckets/b/p"] = &filer_pb.Entry{Name: "p", Content: []byte("object p"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 8}}
	filer.txnNoApply = true
	filer.txnErr = status.Error(codes.Unimplemented, "ObjectTransaction")
	filer.beforeDelete = func() { unlockedDelete = unlockedDelete || !locked }
	filer.mu.Unlock()

	deleteKeyP(t, s3a)

	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.False(t, unlockedDelete, "the plain delete ran without the object write lock")
	require.Nil(t, filer.entries["/buckets/b/p"], "p was not deleted")
}

// The locked DeleteObject and DeleteObjects check the ETag before they read the
// entry, and a routed write does not take their lock, so the condition rides
// the commit too.
func TestLockedDeleteCommitsUnderIfMatch(t *testing.T) {
	for _, tc := range []struct {
		name   string
		delete func(t *testing.T, s3a *S3ApiServer)
	}{
		{name: "DeleteObject", delete: func(t *testing.T, s3a *S3ApiServer) {
			r := httptest.NewRequest(http.MethodDelete, "/b/p", nil)
			r.Header.Set(s3_constants.IfMatch, `"abc123"`)
			w := httptest.NewRecorder()
			s3a.DeleteObjectHandler(w, mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "p"}))
			require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
		}},
		{name: "DeleteObjects", delete: func(t *testing.T, s3a *S3ApiServer) {
			body := `<Delete><Object><Key>p</Key><ETag>"abc123"</ETag></Object></Delete>`
			r := httptest.NewRequest(http.MethodPost, "/b?delete", strings.NewReader(body))
			sum := md5.Sum([]byte(body))
			r.Header.Set("Content-Md5", base64.StdEncoding.EncodeToString(sum[:]))
			w := httptest.NewRecorder()
			s3a.DeleteMultipleObjectsHandler(w, mux.SetURLVars(r, map[string]string{"bucket": "b"}))
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			var result DeleteObjectsResponse
			require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &result))
			require.Empty(t, result.Errors)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a, filer := newDeleteKeyPServer(t, false)
			filer.mu.Lock()
			filer.entries["/buckets/b/p"] = &filer_pb.Entry{Name: "p", Content: []byte("object p"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 8},
				Extended: map[string][]byte{s3_constants.ExtETagKey: []byte(`"abc123"`)}}
			var deletes []*filer_pb.ObjectTransactionRequest
			filer.txnCheck = func(req *filer_pb.ObjectTransactionRequest) {
				if len(req.Mutations) == 1 && req.Mutations[0].Type == filer_pb.ObjectMutation_DELETE {
					deletes = append(deletes, req)
				}
			}
			filer.mu.Unlock()

			tc.delete(t, s3a)

			filer.mu.Lock()
			defer filer.mu.Unlock()
			require.Len(t, deletes, 1)
			var kinds []filer_pb.WriteCondition_Kind
			var etags []string
			for _, clause := range deletes[0].GetCondition().GetClauses() {
				kinds = append(kinds, clause.GetKind())
				if clause.GetKind() == filer_pb.WriteCondition_IF_ETAG_MATCH {
					etags = append(etags, clause.GetEtags()...)
				}
			}
			require.ElementsMatch(t, []filer_pb.WriteCondition_Kind{filer_pb.WriteCondition_IF_ETAG_MATCH, filer_pb.WriteCondition_IF_ENTRY_EQUAL}, kinds)
			require.Equal(t, []string{`"abc123"`}, etags)
			require.Nil(t, filer.entries["/buckets/b/p"])
		})
	}
}

// Naming the null version of "p/" does not reach the object "p", nor the other
// way round, whichever way the delete goes.
func TestDeleteNullVersionLeavesTheOtherKeysEntry(t *testing.T) {
	for _, versioning := range []string{"", s3_constants.VersioningEnabled, s3_constants.VersioningSuspended} {
		for _, routed := range []bool{false, true} {
			for _, batch := range []bool{false, true} {
				for _, tc := range []struct {
					key     string
					marker  bool
					deleted bool
				}{
					{key: "p/"},
					{key: "p", marker: true},
					{key: "p", deleted: true},
					{key: "p/", marker: true, deleted: true},
				} {
					t.Run(fmt.Sprintf("versioning=%s/routed=%v/batch=%v/key=%s/marker=%v", versioning, routed, batch, tc.key, tc.marker), func(t *testing.T) {
						s3a, filer := newDeleteKeyPServer(t, routed)
						s3a.iam = &IdentityAccessManagement{}
						if tc.marker {
							putMarkerP(t, s3a, filer, "", nil)
						} else {
							filer.mu.Lock()
							filer.entries["/buckets/b/p"] = &filer_pb.Entry{Name: "p", Content: []byte("x"), Attributes: &filer_pb.FuseAttributes{FileSize: 1}}
							filer.mu.Unlock()
						}
						s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: versioning})

						if batch {
							require.Empty(t, batchDelete(t, s3a, tc.key, "null").Errors)
						} else {
							r := httptest.NewRequest(http.MethodDelete, "/b/"+tc.key+"?versionId=null", nil)
							w := httptest.NewRecorder()
							s3a.DeleteObjectHandler(w, mux.SetURLVars(r, map[string]string{"bucket": "b", "object": tc.key}))
							require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
						}

						filer.mu.Lock()
						defer filer.mu.Unlock()
						if tc.deleted {
							require.Nil(t, filer.entries["/buckets/b/p"])
						} else {
							require.NotNil(t, filer.entries["/buckets/b/p"])
						}
					})
				}
			}
		}
	}
}

// While reads skip the key's owner, a filer behind it answers them. What is
// deleted is still decided by the owner's entry.
func TestDeleteNullVersionAsksTheOwner(t *testing.T) {
	file := &filer_pb.Entry{Name: "k", Attributes: &filer_pb.FuseAttributes{FileSize: 1}}
	marker := &filer_pb.Entry{Name: "k", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: s3_constants.FolderMimeType}}
	unavailable := status.Error(codes.Unavailable, "filer down")
	for _, tc := range []struct {
		name, key            string
		atOwner              *filer_pb.Entry
		defaultErr, ownerErr error
		txnErr               error
		wantCode             int
		wantDeleted          bool
	}{
		{name: "object", key: "k", atOwner: file, wantCode: http.StatusNoContent, wantDeleted: true},
		{name: "marker", key: "k/", atOwner: marker, wantCode: http.StatusNoContent, wantDeleted: true},
		{name: "object by the slash key", key: "k/", atOwner: file, wantCode: http.StatusNoContent},
		{name: "marker by the bare key", key: "k", atOwner: marker, wantCode: http.StatusNoContent},
		{name: "no filer can be read", key: "k/", atOwner: file, defaultErr: unavailable, ownerErr: unavailable, wantCode: http.StatusInternalServerError},
		{name: "the owner cannot commit", key: "k", atOwner: file, txnErr: unavailable, wantCode: http.StatusInternalServerError},
		{name: "only the owner cannot be read", key: "k", atOwner: file, ownerErr: unavailable, wantCode: http.StatusInternalServerError},
	} {
		for _, batch := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/batch=%v", tc.name, batch), func(t *testing.T) {
				s3a, atOwner, atDefault := suspendedDeleteServer(t)
				s3a.iam = &IdentityAccessManagement{}
				atOwner.entries["/buckets/b/k"] = proto.Clone(tc.atOwner).(*filer_pb.Entry)
				atOwner.lookupErr, atOwner.lookupFailKey = tc.ownerErr, "/buckets/b/k"
				delete(atDefault.entries, "/buckets/b/k")
				atDefault.lookupErr, atDefault.lookupFailKey = tc.defaultErr, "/buckets/b/k"
				// A filer forwards a routed transaction to the key's owner.
				atDefault.txnCheck = func(req *filer_pb.ObjectTransactionRequest) {
					atDefault.txnResp, atDefault.txnErr = nil, tc.txnErr
					atDefault.txnNoApply = tc.txnErr != nil
					if tc.txnErr == nil {
						atDefault.txnResp, _ = atOwner.ObjectTransaction(context.Background(), req)
					}
				}
				s3a.option.UnreachableOwnerTTL = time.Minute
				s3a.markOwnerUnreachable(s3a.objectWriteOwner("b", "k"))

				if batch {
					errs := batchDelete(t, s3a, tc.key, "null").Errors
					require.Equal(t, tc.wantCode != http.StatusNoContent, len(errs) == 1, "%+v", errs)
				} else {
					r := httptest.NewRequest(http.MethodDelete, "/b/"+tc.key+"?versionId=null", nil)
					w := httptest.NewRecorder()
					s3a.DeleteObjectHandler(w, mux.SetURLVars(r, map[string]string{"bucket": "b", "object": tc.key}))
					require.Equal(t, tc.wantCode, w.Code, w.Body.String())
				}

				atOwner.mu.Lock()
				defer atOwner.mu.Unlock()
				if tc.wantDeleted {
					require.NotContains(t, atOwner.entries, "/buckets/b/k")
				} else {
					require.Contains(t, atOwner.entries, "/buckets/b/k")
				}
			})
		}
	}
}

// The owner answers reads but not the delete: a default filer without the null
// version does not make the delete a success while the owner may still hold it.
func TestDeleteNullVersionTheOwnerDidNotCommit(t *testing.T) {
	marker := &filer_pb.Entry{Name: "k", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: s3_constants.FolderMimeType}}
	file := &filer_pb.Entry{Name: "k", Attributes: &filer_pb.FuseAttributes{FileSize: 1}}
	unavailable := status.Error(codes.Unavailable, "filer down")
	for _, tc := range []struct {
		name      string
		atDefault *filer_pb.Entry
		lookupErr error
		committed bool
		wantCode  int
	}{
		{name: "missing on the default filer", wantCode: http.StatusInternalServerError},
		{name: "other key's entry on the default filer", atDefault: marker, wantCode: http.StatusInternalServerError},
		{name: "null version on the default filer", atDefault: file, wantCode: http.StatusNoContent},
		{name: "only the answer is lost", committed: true, wantCode: http.StatusNoContent},
		{name: "missing after a failed lookup", lookupErr: unavailable, wantCode: http.StatusInternalServerError},
		{name: "only the answer is lost before a failed lookup", lookupErr: unavailable, committed: true, wantCode: http.StatusNoContent},
	} {
		for _, batch := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/batch=%v", tc.name, batch), func(t *testing.T) {
				s3a, atOwner, atDefault := suspendedDeleteServer(t)
				s3a.iam = &IdentityAccessManagement{}
				atOwner.txnErr, atOwner.txnNoApply = unavailable, !tc.committed
				// Only the first lookup after the owner's failure fails.
				atOwner.txnCheck = func(*filer_pb.ObjectTransactionRequest) {
					atDefault.mu.Lock()
					defer atDefault.mu.Unlock()
					atDefault.lookupErr, atDefault.lookupFailKey = tc.lookupErr, "/buckets/b/k"
				}
				failed := false
				atDefault.beforeLookup = func(key string) {
					if key == "/buckets/b/k" && atDefault.lookupErr != nil {
						if failed {
							atDefault.lookupErr = nil
						}
						failed = true
					}
				}
				delete(atDefault.entries, "/buckets/b/k")
				if tc.atDefault != nil {
					atDefault.entries["/buckets/b/k"] = proto.Clone(tc.atDefault).(*filer_pb.Entry)
				}

				if batch {
					errs := batchDelete(t, s3a, "k", "null").Errors
					require.Equal(t, tc.wantCode != http.StatusNoContent, len(errs) == 1, "%+v", errs)
				} else {
					r := httptest.NewRequest(http.MethodDelete, "/b/k?versionId=null", nil)
					w := httptest.NewRecorder()
					s3a.DeleteObjectHandler(w, mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "k"}))
					require.Equal(t, tc.wantCode, w.Code, w.Body.String())
				}

				atDefault.mu.Lock()
				defer atDefault.mu.Unlock()
				require.Equal(t, tc.lookupErr != nil, failed)
				if tc.atDefault == marker {
					require.Contains(t, atDefault.entries, "/buckets/b/k")
				} else {
					require.NotContains(t, atDefault.entries, "/buckets/b/k")
				}
			})
		}
	}
}

// DeleteObjects deletes the null version where it was found, on the key's
// owner, whatever the default filer has at the path.
func TestBatchDeleteNullVersionOnTheOwner(t *testing.T) {
	for name, stale := range map[string]*filer_pb.Entry{
		"nothing": nil,
		"marker":  {Name: "k", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: s3_constants.FolderMimeType}},
	} {
		t.Run(name, func(t *testing.T) {
			s3a, atOwner, atDefault := suspendedDeleteServer(t)
			s3a.iam = &IdentityAccessManagement{}
			delete(atDefault.entries, "/buckets/b/k")
			if stale != nil {
				atDefault.entries["/buckets/b/k"] = stale
			}

			require.Empty(t, batchDelete(t, s3a, "k", "null").Errors)

			atOwner.mu.Lock()
			defer atOwner.mu.Unlock()
			require.NotContains(t, atOwner.entries, "/buckets/b/k")
			atDefault.mu.Lock()
			defer atDefault.mu.Unlock()
			if stale != nil {
				require.Contains(t, atDefault.entries, "/buckets/b/k")
			}
		})
	}
}

// The entry a null version delete found may be the other key's on the owner, as
// the filer that answered is behind it or as the entry changed since. The owner
// deletes only what the key holds.
func TestDeleteNullVersionCommitsOnTheKeysEntry(t *testing.T) {
	file := &filer_pb.Entry{Name: "k", Attributes: &filer_pb.FuseAttributes{FileSize: 1}}
	rewritten := &filer_pb.Entry{Name: "k", Attributes: &filer_pb.FuseAttributes{FileSize: 2}}
	marker := &filer_pb.Entry{Name: "k", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: s3_constants.FolderMimeType}}
	for _, tc := range []struct {
		name, key   string
		read, held  *filer_pb.Entry
		wantDeleted bool
	}{
		{"object by the slash key", "k/", marker, file, false},
		{"marker by the bare key", "k", file, marker, false},
		{"object written again", "k", file, rewritten, true},
	} {
		for _, stale := range []bool{false, true} {
			for _, batch := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/stale=%v/batch=%v", tc.name, stale, batch), func(t *testing.T) {
					s3a, atOwner, atDefault := suspendedDeleteServer(t)
					s3a.iam = &IdentityAccessManagement{}
					atDefault.entries["/buckets/b/k"] = proto.Clone(tc.read).(*filer_pb.Entry)
					if stale {
						atOwner.entries["/buckets/b/k"] = proto.Clone(tc.held).(*filer_pb.Entry)
						atDefault.txnCheck = func(req *filer_pb.ObjectTransactionRequest) {
							atDefault.txnResp, _ = atOwner.ObjectTransaction(context.Background(), req)
						}
						s3a.option.UnreachableOwnerTTL = time.Minute
						s3a.markOwnerUnreachable(s3a.objectWriteOwner("b", "k"))
					} else {
						atOwner.entries["/buckets/b/k"] = proto.Clone(tc.read).(*filer_pb.Entry)
						atOwner.txnCheck = func(*filer_pb.ObjectTransactionRequest) {
							if atOwner.txnCount == 1 {
								atOwner.entries["/buckets/b/k"] = proto.Clone(tc.held).(*filer_pb.Entry)
							}
						}
					}

					if batch {
						require.Empty(t, batchDelete(t, s3a, tc.key, "null").Errors)
					} else {
						r := httptest.NewRequest(http.MethodDelete, "/b/"+tc.key+"?versionId=null", nil)
						w := httptest.NewRecorder()
						s3a.DeleteObjectHandler(w, mux.SetURLVars(r, map[string]string{"bucket": "b", "object": tc.key}))
						require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
					}

					atOwner.mu.Lock()
					defer atOwner.mu.Unlock()
					if tc.wantDeleted {
						require.NotContains(t, atOwner.entries, "/buckets/b/k")
					} else {
						require.True(t, proto.Equal(tc.held, atOwner.entries["/buckets/b/k"]))
					}
				})
			}
		}
	}
}

// If-Match holds for the entry that is deleted, not for the one read before.
func TestDeleteNullVersionIfMatchOnAChangedEntry(t *testing.T) {
	withETag := func(etag string, size uint64) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "k", Attributes: &filer_pb.FuseAttributes{FileSize: size},
			Extended: map[string][]byte{s3_constants.ExtETagKey: []byte(`"` + etag + `"`)}}
	}
	for name, tc := range map[string]struct {
		held     *filer_pb.Entry
		wantCode int
	}{
		"same ETag":  {withETag("abc", 2), http.StatusNoContent},
		"other ETag": {withETag("def", 2), http.StatusPreconditionFailed},
	} {
		t.Run(name, func(t *testing.T) {
			s3a, atOwner, _ := suspendedDeleteServer(t)
			s3a.iam = &IdentityAccessManagement{}
			atOwner.entries["/buckets/b/k"] = withETag("abc", 1)
			atOwner.txnCheck = func(*filer_pb.ObjectTransactionRequest) {
				if atOwner.txnCount == 1 {
					atOwner.entries["/buckets/b/k"] = tc.held
				}
			}
			r := httptest.NewRequest(http.MethodDelete, "/b/k?versionId=null", nil)
			r.Header.Set(s3_constants.IfMatch, `"abc"`)
			w := httptest.NewRecorder()
			s3a.DeleteObjectHandler(w, mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "k"}))
			require.Equal(t, tc.wantCode, w.Code, w.Body.String())
			atOwner.mu.Lock()
			defer atOwner.mu.Unlock()
			require.Equal(t, tc.wantCode != http.StatusNoContent, atOwner.entries["/buckets/b/k"] != nil)
		})
	}
}
