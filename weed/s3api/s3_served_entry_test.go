package s3api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The latest version of the object "o" is newVersion, which bob owns by its tag.
const (
	oldVersion = "00000000000000000000000000000001"
	newVersion = "00000000000000000000000000000002"
)

const ownObjectsStatement = `"Effect":"Allow","Resource":"arn:aws:s3:::b/*","Condition":{"StringEquals":{"s3:ExistingObjectTag/owner":"bob"}}}`

func ownerTags(owner string) map[string][]byte {
	return map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "owner": []byte(owner)}
}

func newVersionsOwnedByTagServer(t *testing.T, bucketStatements, bobStatements string) (*S3ApiServer, *memCompleteFiler) {
	t.Helper()
	f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
	f.put("/buckets/b", &filer_pb.Entry{Name: "o.versions", IsDirectory: true, Extended: map[string][]byte{
		s3_constants.ExtLatestVersionIdKey:       []byte(newVersion),
		s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + newVersion),
	}})
	for id, owner := range map[string]string{newVersion: "bob", oldVersion: "alice"} {
		extended := ownerTags(owner)
		extended[s3_constants.ExtVersionIdKey] = []byte(id)
		extended[s3_constants.ExtETagKey] = []byte("d41d8cd98f00b204e9800998ecf8427e")
		f.put("/buckets/b/o.versions", &filer_pb.Entry{Name: "v_" + id, Attributes: &filer_pb.FuseAttributes{}, Extended: extended})
	}
	s3a := newPutTestServer(t, startFakeFiler(t, f))
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled})
	s3a.policyEngine = NewBucketPolicyEngine()
	document := func(statements string) string { return `{"Version":"2012-10-17","Statement":[` + statements + `]}` }
	if bucketStatements != "" {
		require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", document(bucketStatements)))
	}
	bob := revokeIdentity("bob", revokeKeyB, revokeSecretB)
	config := &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{bob}}
	if bobStatements != "" {
		bob.PolicyNames = []string{"bob-policy"}
		config.Policies = []*iam_pb.Policy{{Name: "bob-policy", Content: document(bobStatements)}}
	}
	s3a.iam = newRevokeIAM(t)
	s3a.iam.policyEngine = s3a.policyEngine
	s3a.iam.objectEntryForPolicy = s3a.objectEntryForPolicy
	require.NoError(t, s3a.iam.ReplaceS3ApiConfiguration(config))
	return s3a, f
}

// serveAsBob runs handler behind the auth middleware.
func serveAsBob(t *testing.T, s3a *S3ApiServer, req *http.Request, action Action, handler http.HandlerFunc) *httptest.ResponseRecorder {
	t.Helper()
	require.NoError(t, signRequestV4(req, revokeKeyB, revokeSecretB))
	bucket, object, _ := strings.Cut(strings.TrimPrefix(req.URL.Path, "/"), "/")
	w := httptest.NewRecorder()
	s3a.iam.Auth(handler, action)(w, mux.SetURLVars(req, map[string]string{"bucket": bucket, "object": object}))
	return w
}

// recheckAsBob decides r as revalidateLoop does while its handler runs.
func recheckAsBob(t *testing.T, s3a *S3ApiServer, r *http.Request) s3err.ErrorCode {
	t.Helper()
	req, tracked := r.Context().Value(inFlightRequestKey{}).(*inFlightRequest)
	require.True(t, tracked)
	return s3a.iam.authorizeRequest(req.recheckRequest(), s3a.iam.currentIdentity(req), req.action)
}

// DeleteObjects decides each entry on the tags of the version it is for,
// whatever the entries before it name, and whoever has the Allow.
func TestDeleteObjectsDecidesEachEntryOnItsTags(t *testing.T) {
	const (
		ownDeletes = `{"Action":["s3:DeleteObject","s3:DeleteObjectVersion"],` + ownObjectsStatement
		untagged   = `{"Effect":"Deny","Principal":"*","Action":["s3:DeleteObject","s3:DeleteObjectVersion"],"Resource":"arn:aws:s3:::b/*","Condition":{"Null":{"s3:ExistingObjectTag/owner":"true"}}}`
		otherETag  = `"0123456789abcdef0123456789abcdef"`
	)
	bucketAllow := `{"Principal":"*",` + ownDeletes[1:]
	for policyName, policies := range map[string]struct{ bucket, bob string }{
		"bucket Allow":                  {bucket: bucketAllow},
		"bucket Allow and Deny":         {bucket: bucketAllow + "," + untagged},
		"identity Allow":                {bob: ownDeletes},
		"identity Allow, bucket's Deny": {bucket: untagged, bob: ownDeletes},
	} {
		for name, tc := range map[string]struct {
			objects         []ObjectIdentifier
			deleted, denied int
		}{
			"own version first":        {[]ObjectIdentifier{{VersionId: newVersion}, {VersionId: oldVersion}}, 1, 1},
			"own version last":         {[]ObjectIdentifier{{VersionId: oldVersion}, {VersionId: newVersion}}, 1, 1},
			"own version is kept":      {[]ObjectIdentifier{{VersionId: newVersion, ETag: otherETag}, {VersionId: oldVersion}}, 0, 1},
			"latest, then a version":   {[]ObjectIdentifier{{ETag: otherETag}, {VersionId: oldVersion}}, 0, 1},
			"the latest version moves": {[]ObjectIdentifier{{ETag: otherETag}, {VersionId: newVersion}, {}}, 1, 1},
		} {
			t.Run(policyName+"/"+name, func(t *testing.T) {
				s3a, f := newVersionsOwnedByTagServer(t, policies.bucket, policies.bob)
				request := "<Delete>"
				for _, object := range tc.objects {
					request += "<Object><Key>o</Key>"
					if object.VersionId != "" {
						request += "<VersionId>" + object.VersionId + "</VersionId>"
					}
					if object.ETag != "" {
						request += "<ETag>" + object.ETag + "</ETag>"
					}
					request += "</Object>"
				}
				req := newDeleteChecksumRequest(t, "http://127.0.0.1:9000/b?delete", []byte(request+"</Delete>"))
				w := serveAsBob(t, s3a, req, s3_constants.ACTION_WRITE, s3a.DeleteMultipleObjectsHandler)

				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				assert.Equal(t, tc.denied, strings.Count(w.Body.String(), "<Code>AccessDenied</Code>"), w.Body.String())
				assert.Equal(t, tc.deleted, strings.Count(w.Body.String(), "<Deleted>"), w.Body.String())
				f.mu.Lock()
				defer f.mu.Unlock()
				versions := f.entries["/buckets/b/o.versions"]
				assert.Contains(t, versions, "v_"+oldVersion)
				assert.Len(t, versions, 2-tc.deleted, "no delete marker either")
			})
		}
	}
}

// The check that lets a key in reads the entry it is for, also if the handler
// read the same key before: the latest version can be another one by then.
func TestKeyIsAuthorizedOnTheEntryItNamesNow(t *testing.T) {
	s3a, _ := newVersionsOwnedByTagServer(t, `{"Principal":"*","Action":"s3:DeleteObject",`+ownObjectsStatement, "")
	tags, lookups := "bob", 0
	s3a.iam.objectEntryForPolicy = func(*http.Request, string, string) (map[string][]byte, bool) {
		lookups++
		return ownerTags(tags), true
	}
	req := newDeleteChecksumRequest(t, "http://127.0.0.1:9000/b?delete", nil)
	serveAsBob(t, s3a, req, s3_constants.ACTION_WRITE, func(w http.ResponseWriter, r *http.Request) {
		bob := s3a.iam.lookupByIdentityName("bob")
		require.Equal(t, s3err.ErrNone, s3a.iam.AuthorizeObjectDelete(r, bob, "b", "o", ""))
		assert.Equal(t, 1, lookups)
		require.Equal(t, s3err.ErrNone, s3a.recheckPolicyWithObjectEntry(objectKeyPolicyRequest(r, http.MethodDelete, "b", "o", ""), "b", "o", string(s3_constants.ACTION_WRITE), ownerTags("bob"), "test"))
		tags = "alice"
		assert.Equal(t, s3err.ErrAccessDenied, s3a.iam.AuthorizeObjectDelete(r, bob, "b", "o", ""))
		assert.Equal(t, 2, lookups)
	})
	assert.Equal(t, 2, lookups, "the handler ran")
}

// A request in flight is decided again on the entry it is for, as it was when
// the handler read it, and not on others that the handler decides on.
func TestRecheckDecidesOnTheEntryOfTheRequest(t *testing.T) {
	const own = `{"Principal":"*","Action":["s3:GetObject","s3:DeleteObject","s3:BypassGovernanceRetention"],` + ownObjectsStatement
	s3a, _ := newVersionsOwnedByTagServer(t, own, "")
	recheck := func(r *http.Request, action string, entry map[string][]byte) {
		require.Equal(t, s3err.ErrNone, s3a.recheckPolicyWithObjectEntry(r, "b", "o", action, entry, "test"))
	}

	ran := 0
	serveAsBob(t, s3a, mustNewRequest(http.MethodGet, "http://127.0.0.1:9000/b/o", 0, nil, t), s3_constants.ACTION_READ, func(w http.ResponseWriter, r *http.Request) {
		ran++
		entry := ownerTags("bob")
		recheck(r, s3_constants.ACTION_READ, entry)
		entry[s3_constants.AmzObjectTaggingPrefix+"owner"] = []byte("alice")
		s3a.iam.objectEntryForPolicy = func(*http.Request, string, string) (map[string][]byte, bool) { return ownerTags("alice"), true }
		assert.Equal(t, s3err.ErrNone, recheckAsBob(t, s3a, r))
	})
	s3a.iam.objectEntryForPolicy = s3a.objectEntryForPolicy

	serveAsBob(t, s3a, mustNewRequest(http.MethodDelete, "http://127.0.0.1:9000/b/o", 0, nil, t), s3_constants.ACTION_WRITE, func(w http.ResponseWriter, r *http.Request) {
		ran++
		recheck(r, s3_constants.ACTION_WRITE, ownerTags("bob"))
		s3a.recheckPolicyWithObjectEntry(r, "b", "o", s3_constants.ACTION_BYPASS_GOVERNANCE_RETENTION, ownerTags("alice"), "test")
		assert.Equal(t, s3err.ErrNone, recheckAsBob(t, s3a, r), "a retention is lifted from another entry than the one let in")
	})

	// PutObject takes no versionId, so one in the query of a copy names nothing.
	s3a, _ = newVersionsOwnedByTagServer(t, `{"Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/*","Condition":{"StringNotEquals":{"s3:ExistingObjectTag/owner":"bob"}}}`,
		`{"Effect":"Allow","Action":"s3:*","Resource":"arn:aws:s3:::b/*"}`)
	serveAsBob(t, s3a, mustNewRequest(http.MethodPut, "http://127.0.0.1:9000/b/o?versionId="+oldVersion, 0, nil, t), s3_constants.ACTION_WRITE, func(w http.ResponseWriter, r *http.Request) {
		ran++
		recheck(r, s3_constants.ACTION_WRITE, ownerTags("bob"))
		require.Equal(t, s3err.ErrNone, s3a.recheckCopySourcePolicy(r, "b", "o", oldVersion, ownerTags("alice"), "test"))
		assert.Equal(t, s3err.ErrNone, recheckAsBob(t, s3a, r), "the source of a copy is not its destination")
	})
	assert.Equal(t, 3, ran)
}

// A part is read from the version that its upload became, which is the one to
// decide on again, not the latest version of the key.
func TestRecheckOfGetPartDecidesOnTheVersionOfTheUpload(t *testing.T) {
	const own = `{"Principal":"*","Action":["s3:GetObject","s3:GetObjectVersion"],` + ownObjectsStatement
	s3a, f := newVersionsOwnedByTagServer(t, own, "")
	uploadId := s3a.generateUploadID("o")
	boundaries, err := json.Marshal([]PartBoundaryInfo{{PartNumber: 1, ETag: "d41d8cd98f00b204e9800998ecf8427e"}})
	require.NoError(t, err)
	f.mu.Lock()
	part := f.entries["/buckets/b/o.versions"]["v_"+newVersion]
	part.Extended[s3_constants.SeaweedFSUploadId] = []byte(uploadId)
	part.Extended[s3_constants.SeaweedFSMultipartPartBoundaries] = boundaries
	f.mu.Unlock()

	answered := false
	req := mustNewRequest(http.MethodGet, "http://127.0.0.1:9000/b/o?part&uploadId="+uploadId+"&partNumber=1", 0, nil, t)
	w := serveAsBob(t, s3a, req, s3_constants.ACTION_READ, func(w http.ResponseWriter, r *http.Request) {
		s3a.getCompletedUploadPart(onWriteHeader{w, func() {
			answered = true
			// Another version is the latest one now.
			s3a.iam.objectEntryForPolicy = func(*http.Request, string, string) (map[string][]byte, bool) { return ownerTags("alice"), true }
			assert.Equal(t, s3err.ErrNone, recheckAsBob(t, s3a, r))
		}}, r, "b", "o", uploadId, 1)
	})
	assert.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.True(t, answered)
}

type onWriteHeader struct {
	http.ResponseWriter
	call func()
}

func (w onWriteHeader) WriteHeader(code int) {
	w.call()
	w.ResponseWriter.WriteHeader(code)
}
