package s3api

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util/chunk_cache"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func getPartRequest() *http.Request {
	req := &http.Request{
		Method: http.MethodGet,
		URL:    &url.URL{Path: "/bucket/key", RawQuery: "part&partNumber=1&uploadId=abc"},
	}
	return mux.SetURLVars(req, map[string]string{"bucket": "bucket", "object": "key"})
}

func TestGetPartIncompleteUploadActionIgnoresRequestShape(t *testing.T) {
	assert.Equal(t, s3_constants.S3_ACTION_GET_INCOMPLETE_UPLOAD,
		ResolveS3Action(getPartRequest(), s3_constants.ACTION_GET_INCOMPLETE_UPLOAD, "bucket", "key"))
}

func TestGetPartIsNotAPartsListing(t *testing.T) {
	assert.Equal(t, Action(""), multipartListingAction(getPartRequest(), s3_constants.ACTION_READ))

	withUploads := getPartRequest()
	withUploads.URL.RawQuery = "part&partNumber=1&uploadId=abc&uploads"
	assert.Equal(t, Action(""), multipartListingAction(withUploads, s3_constants.ACTION_READ))

	listing := getPartRequest()
	listing.URL.RawQuery = "uploadId=abc"
	assert.Equal(t, Action(s3_constants.ACTION_LIST_PARTS), multipartListingAction(listing, s3_constants.ACTION_READ))
}

func TestPartRangeWriter(t *testing.T) {
	cases := []struct {
		name         string
		ranged       bool
		wantStatus   int
		wantRangeHdr string
	}{
		{"whole part answers 200", false, http.StatusOK, ""},
		{"ranged read counts within the part", true, http.StatusPartialContent, "bytes 2-5/10"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			w := &partRangeWriter{ResponseWriter: rec, ranged: c.ranged, contentRange: "bytes 2-5/10"}
			w.Header().Set("Content-Range", "bytes 102-105/4096")
			w.WriteHeader(http.StatusPartialContent)
			assert.Equal(t, c.wantStatus, rec.Code)
			assert.Equal(t, c.wantRangeHdr, rec.Header().Get("Content-Range"))
		})
	}

	rec := httptest.NewRecorder()
	(&partRangeWriter{ResponseWriter: rec}).WriteHeader(http.StatusInternalServerError)
	assert.Equal(t, http.StatusInternalServerError, rec.Code)
}

// partReader has an access key and, for a session, a token.
type partReader struct {
	accessKey, secretKey, token string
}

func (p partReader) send(t *testing.T, s3a *S3ApiServer, method, object, query string, action Action, handler http.HandlerFunc) *httptest.ResponseRecorder {
	t.Helper()
	r := mustNewRequest(method, "http://127.0.0.1:9000/b/"+object+"?"+query, 0, nil, t)
	if p.token != "" {
		r.Header.Set("X-Amz-Security-Token", p.token)
	}
	require.NoError(t, signRequestV4(r, p.accessKey, p.secretKey))
	w := httptest.NewRecorder()
	s3a.iam.Auth(handler, action)(w, mux.SetURLVars(r, map[string]string{"bucket": "b", "object": object}))
	return w
}

// reads reports whether GetPart serves the part, which is an access denied otherwise.
func (p partReader) reads(t *testing.T, s3a *S3ApiServer, object, uploadID string) bool {
	t.Helper()
	w := p.send(t, s3a, http.MethodGet, object, "part=&partNumber=1&uploadId="+uploadID, s3_constants.ACTION_READ, s3a.GetPartHandler)
	if w.Code == http.StatusOK {
		require.Equal(t, "the part", w.Body.String())
		return true
	}
	// A name as short as "b" is no valid one, which a denial names first.
	require.Regexp(t, "AccessDenied|InvalidBucketName", w.Body.String())
	return false
}

// tagPolicyServer has one reader, who is subject to statements by way of a policy of
// the bucket, of the reader, or of the reader's session.
func tagPolicyServer(t *testing.T, versioning, policyOf, statements string) (*S3ApiServer, *stampingFiler, partReader) {
	t.Helper()
	s3a, stored, _ := routedNotificationServer(t, versioning)
	s3a.readerCache = filer.NewReaderCache(8, (*chunk_cache.TieredChunkCache)(nil), s3a.filerClient.GetLookupFileIdFunction(), s3a.filerClient)
	document := `{"Version":"2012-10-17","Statement":[` + statements + `]}`
	reader := partReader{accessKey: identityTagAccessKey, secretKey: identityTagSecretKey}
	config := func(identity *iam_pb.Identity, policies ...*iam_pb.Policy) *iam_pb.S3ApiConfiguration {
		identity.Name = "reader"
		identity.Credentials = []*iam_pb.Credential{{AccessKey: reader.accessKey, SecretKey: reader.secretKey}}
		return &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{identity}, Policies: policies}
	}
	switch policyOf {
	case "bucket", "bucket, legacy actions":
		identity := &iam_pb.Identity{}
		if policyOf != "bucket" {
			identity.Actions = []string{"Read:b", "List:b", "GetIncompleteUpload:b"}
		}
		require.NoError(t, s3a.iam.ReplaceS3ApiConfiguration(config(identity)))
		document = strings.ReplaceAll(document, `"Effect"`, `"Principal":"*","Effect"`)
	case "user":
		require.NoError(t, s3a.iam.ReplaceS3ApiConfiguration(config(&iam_pb.Identity{PolicyNames: []string{"p"}}, &iam_pb.Policy{Name: "p", Content: document})))
	case "session":
		manager, iam := newSharedRoleIAM(t)
		s3a.iam = iam
		var all policy.PolicyDocument
		require.NoError(t, json.Unmarshal([]byte(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"arn:aws:s3:::b/*"}]}`), &all))
		require.NoError(t, manager.CreatePolicy(context.Background(), "", "all", &all))
		require.NoError(t, manager.CreateRole(context.Background(), "", "SharedRole", &integration.RoleDefinition{
			RoleName:         "SharedRole",
			AttachedPolicies: []string{"all"},
			TrustPolicy: &policy.PolicyDocument{
				Version:   "2012-10-17",
				Statement: []policy.Statement{{Effect: "Allow", Principal: "*", Action: []string{"sts:AssumeRole"}}},
			},
		}))
		w := postAssumeSharedRole(t, manager, iam, sessionUserAccessKey, sessionUserSecretKey, "", "parts", document)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var resp AssumeRoleResponse
		require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &resp))
		session := resp.Result.Credentials
		reader = partReader{accessKey: session.AccessKeyId, secretKey: session.SecretAccessKey, token: session.SessionToken}
	}
	s3a.iam.isAuthEnabled = true
	s3a.policyEngine = NewBucketPolicyEngine()
	s3a.iam.policyEngine = s3a.policyEngine
	s3a.iam.objectEntryForPolicy = s3a.objectEntryForPolicy
	if strings.HasPrefix(policyOf, "bucket") {
		require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", document))
	}
	return s3a, stored, reader
}

// startTaggedUpload returns the id of an upload with "the part" as its part 1, and the
// ETag of that.
func startTaggedUpload(t *testing.T, s3a *S3ApiServer, stored *stampingFiler, object, class string) (uploadID, etag string) {
	t.Helper()
	r := objectRequest(http.MethodPost, object, "uploads", "")
	if class != "" {
		r.Header.Set(s3_constants.AmzObjectTagging, "class="+class)
	}
	w := httptest.NewRecorder()
	s3a.NewMultipartUploadHandler(w, asTagDenyWriter(r))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var out InitiateMultipartUploadResult
	require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &out))
	w = httptest.NewRecorder()
	s3a.PutObjectPartHandler(w, asTagDenyWriter(objectRequest(http.MethodPut, object, "partNumber=1&uploadId="+*out.UploadId, "the part")))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	stored.mu.Lock()
	defer stored.mu.Unlock()
	stored.volume.mu.Lock()
	defer stored.volume.mu.Unlock()
	for path, entry := range stored.entries {
		if strings.Contains(path, *out.UploadId) {
			for _, chunk := range entry.Chunks {
				stored.volume.stored[chunk.GetFileIdString()] = []byte("the part")
			}
		}
	}
	return *out.UploadId, w.Header()["ETag"][0]
}

func completeTaggedUpload(t *testing.T, s3a *S3ApiServer, object, uploadID, etag string) {
	t.Helper()
	w := httptest.NewRecorder()
	s3a.CompleteMultipartUploadHandler(w, asTagDenyWriter(objectRequest(http.MethodPost, object, "uploadId="+uploadID,
		`<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>`+etag+`</ETag></Part></CompleteMultipartUpload>`)))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
}

const (
	allowBucketReads = `{"Effect":"Allow","Action":["s3:GetObject","s3:GetObjectVersion","s3:GetIncompleteUpload"],"Resource":"arn:aws:s3:::b/*"}`
	classIsSecret    = `"Condition":{"StringEquals":{"s3:ExistingObjectTag/class":"secret"}}`
	classIsPublic    = `"Condition":{"StringEquals":{"s3:ExistingObjectTag/class":"public"}}`
	classIsNotPublic = `"Condition":{"StringNotEquals":{"s3:ExistingObjectTag/class":"public"}}`
)

func tagStatement(effect, action, condition string) string {
	return `{"Effect":"` + effect + `","Action":"` + action + `","Resource":"arn:aws:s3:::b/*",` + condition + `}`
}

// The parts of an open upload have the tags it was created with, which the object
// gets on completion, and not those of the object that is at the key until then.
func TestGetPartOfAnOpenUploadIsDecidedOnItsTags(t *testing.T) {
	for name, tc := range map[string]struct {
		statements string
		untagged   bool // whether the reader may read an upload without tags
	}{
		"Deny GetObject":                {allowBucketReads + `,` + tagStatement("Deny", "s3:GetObject", classIsSecret), true},
		"Deny GetIncompleteUpload":      {allowBucketReads + `,` + tagStatement("Deny", "s3:GetIncompleteUpload", classIsSecret), true},
		"Deny Get*":                     {allowBucketReads + `,` + tagStatement("Deny", "s3:Get*", classIsSecret), true},
		"Deny GetObject unless public":  {allowBucketReads + `,` + tagStatement("Deny", "s3:GetObject", classIsNotPublic), false},
		"Allow GetObject if public":     {tagStatement("Allow", "s3:GetObject", classIsPublic) + `,` + strings.Replace(allowBucketReads, `"s3:GetObject",`, "", 1), false},
		"Allow GetIncomplete if public": {tagStatement("Allow", "s3:GetIncompleteUpload", classIsPublic) + `,` + strings.Replace(allowBucketReads, `,"s3:GetIncompleteUpload"`, "", 1), false},
	} {
		for _, policyOf := range []string{"bucket", "bucket, legacy actions", "user", "session"} {
			if policyOf == "bucket, legacy actions" && strings.HasPrefix(name, "Allow") {
				continue // the actions allow it
			}
			t.Run(name+", policy of the "+policyOf, func(t *testing.T) {
				s3a, filer, reader := tagPolicyServer(t, "", policyOf, tc.statements)
				for _, stored := range []string{"none", "", "secret", "public"} {
					for class, want := range map[string]bool{"secret": false, "public": true, "": tc.untagged} {
						object := "over-" + stored + "-" + class
						if stored != "none" {
							putAsTagDenyWriter(t, s3a, object)
							if stored != "" {
								filer.setExtended("/buckets/b/"+object, map[string]string{s3_constants.AmzObjectTaggingPrefix + "class": stored})
							}
						}
						uploadID, etag := startTaggedUpload(t, s3a, filer, object, class)
						assert.Equal(t, want, reader.reads(t, s3a, object, uploadID), "open, tagged %q, object at the key: %q", class, stored)

						completeTaggedUpload(t, s3a, object, uploadID, etag)
						if !strings.Contains(name, "Incomplete") {
							assert.Equal(t, want, reader.reads(t, s3a, object, uploadID), "completed, tagged %q", class)
						}
					}
				}
			})
		}
	}
}

// A part that is now in a version needs both grants for it: that of the route, and
// that of the version.
func TestGetPartOfAVersionIsDecidedOnItsTags(t *testing.T) {
	for _, action := range []string{"s3:GetObject", "s3:GetObjectVersion"} {
		for _, policyOf := range []string{"bucket", "user", "session"} {
			t.Run(action+", policy of the "+policyOf, func(t *testing.T) {
				s3a, filer, reader := tagPolicyServer(t, s3_constants.VersioningEnabled, policyOf, allowBucketReads+`,`+tagStatement("Deny", action, classIsSecret))
				for class, want := range map[string]bool{"secret": false, "public": true} {
					uploadID, etag := startTaggedUpload(t, s3a, filer, class, class)
					completeTaggedUpload(t, s3a, class, uploadID, etag)
					assert.Equal(t, want, reader.reads(t, s3a, class, uploadID), "latest, tagged %q", class)
					putAsTagDenyWriter(t, s3a, class)
					assert.Equal(t, want, reader.reads(t, s3a, class, uploadID), "not the latest, tagged %q", class)
				}
			})
		}
	}
}

// An object that was completed before the bucket had versioning is the null version
// from then on, and is read as such, whether it is the latest or not.
func TestGetPartOfANullVersionNeedsTheVersionGrant(t *testing.T) {
	for _, versioning := range []string{s3_constants.VersioningEnabled, s3_constants.VersioningSuspended} {
		for _, policyOf := range []string{"bucket", "user", "session"} {
			for _, denied := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s, policy of the %s, denied: %v", versioning, policyOf, denied), func(t *testing.T) {
					statements := allowBucketReads
					if denied {
						statements += `,{"Effect":"Deny","Action":"s3:GetObjectVersion","Resource":"arn:aws:s3:::b/*"}`
					}
					s3a, filer, reader := tagPolicyServer(t, "", policyOf, statements)
					uploadID, etag := startTaggedUpload(t, s3a, filer, "k", "")
					completeTaggedUpload(t, s3a, "k", uploadID, etag)
					assert.True(t, reader.reads(t, s3a, "k", uploadID), "without versioning")

					config, code := s3a.getBucketConfig("b")
					require.Equal(t, s3err.ErrNone, code)
					versioned := *config
					versioned.Versioning = versioning
					s3a.bucketConfigCache.Set("b", &versioned)
					assert.Equal(t, !denied, reader.reads(t, s3a, "k", uploadID), "latest")
					if versioning == s3_constants.VersioningEnabled {
						putAsTagDenyWriter(t, s3a, "k")
						assert.Equal(t, !denied, reader.reads(t, s3a, "k", uploadID), "not the latest")
					}
				})
			}
		}
	}
}

// The object that is at the key by now has no say in whether the version is read.
func TestGetPartOfAReplacedVersionIsAllowedByItsTags(t *testing.T) {
	statements := tagStatement("Allow", "s3:GetObject", classIsPublic) + `,` + strings.Replace(allowBucketReads, `"s3:GetObject",`, "", 1)
	for _, policyOf := range []string{"bucket", "user", "session"} {
		t.Run("policy of the "+policyOf, func(t *testing.T) {
			s3a, filer, reader := tagPolicyServer(t, s3_constants.VersioningEnabled, policyOf, statements)
			upload := func(class string) string {
				uploadID, etag := startTaggedUpload(t, s3a, filer, "k", class)
				completeTaggedUpload(t, s3a, "k", uploadID, etag)
				return uploadID
			}
			first, second, third := upload("public"), upload("secret"), upload("public")
			assert.True(t, reader.reads(t, s3a, "k", first))
			assert.False(t, reader.reads(t, s3a, "k", second))
			assert.True(t, reader.reads(t, s3a, "k", third))
			upload("secret")
			assert.True(t, reader.reads(t, s3a, "k", third), "not the latest any more")
		})
	}
}

// An open upload is no existing object to the requests that write, list or end it.
func TestOpenUploadIsContinuedWhateverItsTags(t *testing.T) {
	for _, policyOf := range []string{"bucket", "user", "session"} {
		s3a, filer, reader := tagPolicyServer(t, "", policyOf,
			`{"Effect":"Allow","Action":"s3:*","Resource":"arn:aws:s3:::b/*"},`+tagStatement("Deny", "s3:*", classIsSecret))
		uploadID, _ := startTaggedUpload(t, s3a, filer, "k", "secret")
		for _, tc := range []struct {
			method, query string
			action        Action
		}{
			{http.MethodPut, "partNumber=2&uploadId=", s3_constants.ACTION_WRITE},
			{http.MethodGet, "uploadId=", s3_constants.ACTION_READ},
			{http.MethodPost, "uploadId=", s3_constants.ACTION_WRITE},
			{http.MethodDelete, "uploadId=", s3_constants.ACTION_WRITE},
		} {
			assert.Equal(t, http.StatusOK, reader.send(t, s3a, tc.method, "k", tc.query+uploadID, tc.action,
				func(http.ResponseWriter, *http.Request) {}).Code, "%s by the policy of the %s", tc.method, policyOf)
		}
		assert.False(t, reader.reads(t, s3a, "k", uploadID))
	}
}
