package s3api

import (
	"bytes"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/require"
)

func tagDenyServer(t *testing.T, versioning, action string) (*S3ApiServer, *stampingFiler) {
	t.Helper()
	s3a, filer, _ := routedNotificationServer(t, versioning)
	s3a.iam.isAuthEnabled = true
	s3a.policyEngine = NewBucketPolicyEngine()
	s3a.iam.policyEngine = s3a.policyEngine
	s3a.iam.objectEntryForPolicy = s3a.objectEntryForPolicy
	require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[{
		"Effect":"Deny","Principal":"*","Action":"`+action+`","Resource":"arn:aws:s3:::b/*",
		"Condition":{"StringEquals":{"s3:ExistingObjectTag/protected":"true"}}}]}`))
	return s3a, filer
}

func asTagDenyWriter(r *http.Request) *http.Request {
	r.Header.Set(s3_constants.AmzAccountId, "writer") // as Auth does
	return r.WithContext(s3_constants.SetIdentityInContext(r.Context(), &Identity{
		Name: "writer", Account: &Account{Id: "writer"},
		Actions: []Action{"Read:b", "Write:b", "BypassGovernanceRetention:b", "PutObjectRetention:b"},
	}))
}

// putAsTagDenyWriter returns the version id of the object it stores.
func putAsTagDenyWriter(t *testing.T, s3a *S3ApiServer, object string) string {
	t.Helper()
	w := httptest.NewRecorder()
	s3a.PutObjectHandler(w, asTagDenyWriter(objectRequest(http.MethodPut, object, "", "content")))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	return w.Header().Get("x-amz-version-id")
}

func (f *stampingFiler) setExtended(path string, values map[string]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.entries[path].Extended == nil {
		f.entries[path].Extended = map[string][]byte{}
	}
	for key, value := range values {
		f.entries[path].Extended[key] = []byte(value)
	}
}

func (f *stampingFiler) entry(path string) *filer_pb.Entry {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.entries[path]
}

// A rename replaces what is stored at its destination, as a PUT there does.
func TestRenameDestinationHonorsExistingObjectTagDeny(t *testing.T) {
	s3a, filer := tagDenyServer(t, "", "s3:PutObject")
	for _, key := range []string{"source", "protected", "plain"} {
		putAsTagDenyWriter(t, s3a, key)
	}
	filer.setExtended("/buckets/b/protected", map[string]string{s3_constants.AmzObjectTaggingPrefix + "protected": "true"})
	protected := filer.entry("/buckets/b/protected")

	rename := func(source, destination string) *httptest.ResponseRecorder {
		r := objectRequest(http.MethodPut, destination, "renameObject", "")
		r.Header.Set(s3_constants.AmzRenameSource, source)
		w := httptest.NewRecorder()
		s3a.RenameObjectHandler(w, asTagDenyWriter(r))
		return w
	}
	w := rename("source", "protected")
	require.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
	require.Same(t, protected, filer.entry("/buckets/b/protected"))
	require.NotNil(t, filer.entry("/buckets/b/source"))

	for _, destination := range []string{"plain", "fresh"} {
		w = rename("source", destination)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Nil(t, filer.entry("/buckets/b/source"))
		putAsTagDenyWriter(t, s3a, "source")
	}
}

// A writer that the policy refuses does not learn whether a precondition holds.
func TestExistingObjectTagDenyComesBeforePreconditions(t *testing.T) {
	s3a, filer := tagDenyServer(t, "", "s3:PutObject")
	for _, key := range []string{"protected", "plain"} {
		putAsTagDenyWriter(t, s3a, key)
	}
	filer.setExtended("/buckets/b/protected", map[string]string{s3_constants.AmzObjectTaggingPrefix + "protected": "true"})

	complete := func(key string) *http.Request {
		return objectRequest(http.MethodPost, key, "uploadId="+s3a.generateUploadID(key), "<CompleteMultipartUpload></CompleteMultipartUpload>")
	}
	put := func(key string) *http.Request { return objectRequest(http.MethodPut, key, "", "new") }
	for name, tc := range map[string]struct {
		request func(key string) *http.Request
		handler http.HandlerFunc
	}{"PutObject": {put, s3a.PutObjectHandler}, "CompleteMultipartUpload": {complete, s3a.CompleteMultipartUploadHandler}} {
		for key, want := range map[string]int{"protected": http.StatusForbidden, "plain": http.StatusPreconditionFailed} {
			for header, value := range map[string]string{s3_constants.IfNoneMatch: "*", s3_constants.IfMatch: `"other"`} {
				r := tc.request(key)
				r.Header.Set(header, value)
				w := httptest.NewRecorder()
				tc.handler(w, asTagDenyWriter(r))
				require.Equal(t, want, w.Code, "%s %s %s: %s", name, key, header, w.Body)
			}
		}
	}
}

// Whether a GOVERNANCE retention can be bypassed is decided on the tags of the
// version whose retention it lifts.
func TestGovernanceBypassHonorsExistingObjectTagDeny(t *testing.T) {
	lock := map[string]string{
		s3_constants.ExtObjectLockModeKey:     s3_constants.RetentionModeGovernance,
		s3_constants.ExtRetentionUntilDateKey: strconv.FormatInt(time.Now().Add(24*time.Hour).Unix(), 10),
	}
	protect := map[string]string{s3_constants.AmzObjectTaggingPrefix + "protected": "true"}
	serve := func(handler http.HandlerFunc, r *http.Request) *httptest.ResponseRecorder {
		r.Header.Set(s3_constants.AmzBypassGovernanceRetention, "true")
		w := httptest.NewRecorder()
		handler(w, asTagDenyWriter(r))
		return w
	}
	server := func(t *testing.T) (*S3ApiServer, *stampingFiler) {
		s3a, filer := tagDenyServer(t, s3_constants.VersioningEnabled, "s3:BypassGovernanceRetention")
		s3a.bucketConfigCache.Set("b", &BucketConfig{
			Name:             "b",
			Versioning:       s3_constants.VersioningEnabled,
			ObjectLockConfig: &ObjectLockConfiguration{ObjectLockEnabled: s3_constants.ObjectLockEnabled},
		})
		return s3a, filer
	}
	// uploads go to the owner; what follows is served with or without one
	route := func(s3a *S3ApiServer, routed bool) {
		if !routed {
			s3a.objectWriteLockClient = nil
			s3a.newObjectWriteLock = func(string, string) (objectWriteLock, error) { return noopObjectWriteLock{}, nil }
		}
	}
	deleteBatch := func(s3a *S3ApiServer, versionId string) *httptest.ResponseRecorder {
		body, err := xml.Marshal(DeleteObjectsRequest{Objects: []ObjectIdentifier{{Key: "k", VersionId: versionId}}})
		require.NoError(t, err)
		r := httptest.NewRequest(http.MethodPost, "/b?delete", bytes.NewReader(body))
		return serve(s3a.DeleteMultipleObjectsHandler, mux.SetURLVars(r, map[string]string{"bucket": "b"}))
	}

	// The delete of a null version reads it again if it changed meanwhile.
	for _, batch := range []bool{false, true} {
		t.Run("tagged meanwhile batch="+strconv.FormatBool(batch), func(t *testing.T) {
			s3a, filer := server(t)
			path := "/buckets/b/k"
			filer.mu.Lock()
			filer.entries[path] = &filer_pb.Entry{Name: "k", Content: []byte("null"), Attributes: &filer_pb.FuseAttributes{FileSize: 4}}
			filer.txnCheck = func(*filer_pb.ObjectTransactionRequest) {
				filer.entries[path].Extended[s3_constants.AmzObjectTaggingPrefix+"protected"] = []byte("true")
			}
			filer.mu.Unlock()
			filer.setExtended(path, lock)
			var w *httptest.ResponseRecorder
			if batch {
				w = deleteBatch(s3a, "null")
			} else {
				w = serve(s3a.DeleteObjectHandler, objectRequest(http.MethodDelete, "k", "versionId=null", ""))
			}
			require.Contains(t, w.Body.String(), "AccessDenied")
			require.NotNil(t, filer.entry(path))
			filer.mu.Lock()
			defer filer.mu.Unlock()
			require.Greater(t, filer.txnCount, 1, "the delete did not read the version again")
		})
	}

	for _, routed := range []bool{true, false} {
		for _, batch := range []bool{false, true} {
			t.Run("version routed="+strconv.FormatBool(routed)+" batch="+strconv.FormatBool(batch), func(t *testing.T) {
				s3a, filer := server(t)
				var paths, ids []string
				for range 2 {
					ids = append(ids, putAsTagDenyWriter(t, s3a, "k"))
					paths = append(paths, "/buckets/b/k.versions/v_"+ids[len(ids)-1])
					filer.setExtended(paths[len(paths)-1], lock)
				}
				filer.setExtended(paths[0], protect)
				route(s3a, routed)
				for i, path := range paths {
					var w *httptest.ResponseRecorder
					if batch {
						w = deleteBatch(s3a, ids[i])
					} else {
						w = serve(s3a.DeleteObjectHandler, objectRequest(http.MethodDelete, "k", "versionId="+ids[i], ""))
					}
					if i == 0 {
						require.Contains(t, w.Body.String(), "AccessDenied")
						require.NotNil(t, filer.entry(path))
					} else {
						require.NotContains(t, w.Body.String(), "AccessDenied")
						require.Nil(t, filer.entry(path))
					}
				}
			})
		}

		// Neither of these deletes removes what a lookup of the key finds.
		for _, tc := range []struct {
			name, key, query string
			stored           *filer_pb.Entry
		}{
			{"null version", "k", "versionId=null", &filer_pb.Entry{Name: "k", Content: []byte("null"), Attributes: &filer_pb.FuseAttributes{FileSize: 4}}},
			{"directory marker", "k/", "", &filer_pb.Entry{Name: "k", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: "application/x-directory"}}},
		} {
			for _, protected := range []bool{true, false} {
				t.Run(tc.name+" routed="+strconv.FormatBool(routed)+" protected="+strconv.FormatBool(protected), func(t *testing.T) {
					s3a, filer := server(t)
					putAsTagDenyWriter(t, s3a, "k")
					filer.mu.Lock()
					filer.entries["/buckets/b/k"] = tc.stored
					filer.mu.Unlock()
					filer.setExtended("/buckets/b/k", lock)
					want := http.StatusNoContent
					if protected {
						filer.setExtended("/buckets/b/k", protect)
						want = http.StatusForbidden
					} else {
						delete(filer.entry("/buckets/b/k").Extended, s3_constants.AmzObjectTaggingPrefix+"protected")
					}
					route(s3a, routed)
					w := serve(s3a.DeleteObjectHandler, objectRequest(http.MethodDelete, tc.key, tc.query, ""))
					require.Equal(t, want, w.Code, w.Body.String())
					require.Equal(t, protected, filer.entry("/buckets/b/k") != nil)
				})
			}
		}

		t.Run("administrator routed="+strconv.FormatBool(routed), func(t *testing.T) {
			s3a, filer := server(t)
			id := putAsTagDenyWriter(t, s3a, "k")
			path := "/buckets/b/k.versions/v_" + id
			filer.setExtended(path, lock)
			filer.setExtended(path, protect)
			route(s3a, routed)
			r := objectRequest(http.MethodDelete, "k", "versionId="+id, "")
			r.Header.Set(s3_constants.AmzBypassGovernanceRetention, "true")
			w := httptest.NewRecorder()
			s3a.DeleteObjectHandler(w, r.WithContext(s3_constants.SetIdentityInContext(r.Context(),
				&Identity{Name: "admin", Account: &AccountAdmin, Actions: []Action{s3_constants.ACTION_ADMIN}})))
			require.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
			require.NotNil(t, filer.entry(path))
		})

		t.Run("shorter retention routed="+strconv.FormatBool(routed), func(t *testing.T) {
			s3a, filer := server(t)
			path := "/buckets/b/k.versions/v_" + putAsTagDenyWriter(t, s3a, "k")
			filer.setExtended(path, lock)
			route(s3a, routed)
			shorten := func() int {
				until := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
				return serve(s3a.PutObjectRetentionHandler, objectRequest(http.MethodPut, "k", "retention",
					`<Retention><Mode>GOVERNANCE</Mode><RetainUntilDate>`+until+`</RetainUntilDate></Retention>`)).Code
			}
			filer.setExtended(path, protect)
			require.Equal(t, http.StatusForbidden, shorten())
			require.Equal(t, lock[s3_constants.ExtRetentionUntilDateKey], string(filer.entry(path).Extended[s3_constants.ExtRetentionUntilDateKey]))
			filer.setExtended(path, map[string]string{s3_constants.AmzObjectTaggingPrefix + "protected": "no"})
			require.Equal(t, http.StatusOK, shorten())
		})
	}
}

// An upload ignores a versionId in its query, so the tags of that version must
// not stand in for those of the object it replaces.
func TestUploadDecidedOnTagsOfTheObjectItReplaces(t *testing.T) {
	s3a, filer, _ := routedNotificationServer(t, s3_constants.VersioningEnabled)
	var ids []string
	for range 2 {
		ids = append(ids, putAsTagDenyWriter(t, s3a, "k"))
	}
	tag := s3_constants.AmzObjectTaggingPrefix + "protected"
	filer.setExtended("/buckets/b/k.versions/v_"+ids[1], map[string]string{tag: "true"})
	for _, tc := range []struct {
		method, query string
		want          string
	}{
		{http.MethodPut, "", "true"},
		{http.MethodPut, "versionId=" + ids[0], "true"},
		{http.MethodPut, "tagging&versionId=" + ids[0], ""},
		{http.MethodGet, "versionId=" + ids[0], ""},
		{http.MethodHead, "versionId=" + ids[0], ""},
		{http.MethodDelete, "versionId=" + ids[0], ""},
	} {
		extended, found := s3a.objectEntryForPolicy(objectRequest(tc.method, "k", tc.query, ""), "b", "k")
		require.True(t, found)
		require.Equal(t, tc.want, string(extended[tag]), "%s ?%s", tc.method, tc.query)
	}
}
