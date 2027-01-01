package s3api

import (
	"context"
	"crypto/md5"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Read through the real gRPC lookup and HTTP handlers; replacing an entry does
// not mutate an earlier snapshot, just as a filer metadata update would not.
type anonymousReadFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu        sync.Mutex
	entries   map[string]*filer_pb.Entry
	lookupErr error
	onLookup  func()
}

func (f *anonymousReadFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.onLookup != nil {
		f.onLookup()
	}
	if f.lookupErr != nil {
		return nil, f.lookupErr
	}
	entry := f.entries[path.Join(req.Directory, req.Name)]
	if entry == nil {
		return &filer_pb.LookupDirectoryEntryResponse{}, nil
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: proto.Clone(entry).(*filer_pb.Entry)}, nil
}

func newAnonymousReadTestServer(t *testing.T) (*S3ApiServer, *anonymousReadFiler) {
	t.Helper()
	f := &anonymousReadFiler{entries: make(map[string]*filer_pb.Entry)}
	s3a := newPutTestServer(t, startFakeFiler(t, f))
	s3a.iam = &IdentityAccessManagement{isAuthEnabled: true}
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Ownership: s3_constants.OwnershipObjectWriter})
	s3a.policyEngine = NewBucketPolicyEngine()
	s3a.iam.policyEngine = s3a.policyEngine
	return s3a, f
}

func anonymousReadGrant(permission string) []byte {
	grants := []*s3.Grant{{Grantee: &s3.Grantee{Type: aws.String("Group"), URI: aws.String(s3_constants.GranteeGroupAllUsers)}, Permission: aws.String(permission)}}
	data, _ := json.Marshal(grants)
	return data
}

func anonymousReadEntry(acl []byte) *filer_pb.Entry {
	sum := md5.Sum([]byte("hello world"))
	entry := &filer_pb.Entry{Name: "o", Attributes: &filer_pb.FuseAttributes{FileSize: 11, Md5: sum[:], Mtime: 1700000000, Mime: "text/plain"}, Content: []byte("hello world"), Extended: make(map[string][]byte)}
	if acl != nil {
		entry.Extended[s3_constants.ExtAmzAclKey] = acl
	}
	return entry
}

func serveAnonymousRead(s3a *S3ApiServer, method, object, query string, headers map[string]string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, "/b/"+object+"?"+query, nil)
	r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": object})
	for name, value := range headers {
		r.Header.Set(name, value)
	}
	handler := s3a.GetObjectHandler
	if method == http.MethodHead {
		handler = s3a.HeadObjectHandler
	}
	rr := httptest.NewRecorder()
	s3a.AuthWithPublicRead(handler, s3_constants.ACTION_READ)(rr, r)
	return rr
}

func TestAnonymousObjectACLRead(t *testing.T) {
	for _, tc := range []struct {
		name         string
		acl          []byte
		publicBucket bool
		enforced     bool
		want         int
	}{
		{"public read", anonymousReadGrant("READ"), false, false, 200},
		{"public full control", anonymousReadGrant("FULL_CONTROL"), false, false, 200},
		{"write is not read", anonymousReadGrant("WRITE"), false, false, 403},
		{"private", []byte(`[]`), false, false, 403},
		{"missing ACL private bucket", nil, false, false, 403},
		{"legacy public bucket", nil, true, false, 200},
		{"explicit private public bucket", []byte(`[]`), true, false, 403},
		{"malformed public bucket", []byte(`{broken`), true, false, 403},
		{"null grant", []byte(`[null]`), false, false, 403},
		{"as many grants as allowed", storedAcl(maxAclGrants), false, false, 200},
		{"more grants than allowed", storedAcl(maxAclGrants + 1), true, false, 403},
		{"wrong grantee type", []byte(`[{"Grantee":{"Type":"CanonicalUser","URI":"http://acs.amazonaws.com/groups/global/AllUsers"},"Permission":"READ"}]`), false, false, 403},
		{"authenticated users are not anonymous", []byte(`[ {"Grantee":{"Type":"Group","URI":"http://acs.amazonaws.com/groups/global/AuthenticatedUsers"},"Permission":"READ"}]`), false, false, 403},
		{"ACL disabled", anonymousReadGrant("READ"), false, true, 403},
	} {
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			t.Run(tc.name+"/"+method, func(t *testing.T) {
				s3a, f := newAnonymousReadTestServer(t)
				config, _ := s3a.getBucketConfig("b")
				config.IsPublicRead = tc.publicBucket
				if tc.enforced {
					config.Ownership = s3_constants.OwnershipBucketOwnerEnforced
				}
				f.entries["/buckets/b/o"] = anonymousReadEntry(tc.acl)
				rr := serveAnonymousRead(s3a, method, "o", "", nil)
				require.Equal(t, tc.want, rr.Code, rr.Body.String())
				if tc.want == 200 && method == http.MethodGet {
					require.Equal(t, "hello world", rr.Body.String())
				}
				if tc.want == 403 {
					require.NotContains(t, rr.Body.String(), "hello world")
					require.Empty(t, rr.Header().Get("ETag"))
				}
			})
		}
	}
}

// An object ACL without grants is an ACL: the one of the bucket does not apply in its place.
func TestPutObjectAclWithoutGrants(t *testing.T) {
	owner := []byte(AccountAdmin.Id)
	admin := &Identity{Name: "admin", Account: &AccountAdmin, Actions: []Action{s3_constants.ACTION_ADMIN}}
	for stored, acl := range map[string][]byte{
		"private":     []byte(`[{"Grantee":{"ID":"admin","Type":"CanonicalUser"},"Permission":"FULL_CONTROL"}]`),
		"public read": anonymousReadGrant("READ"),
		"no ACL":      nil,
	} {
		for list, xml := range map[string]string{"empty list": `<AccessControlList/>`, "no list": ``} {
			t.Run(stored+"/"+list, func(t *testing.T) {
				filer := newStampingFiler(t)
				filer.entries["/buckets/b"] = &filer_pb.Entry{Name: "b", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
					s3_constants.ExtAmzOwnerKey:  owner,
					s3_constants.ExtOwnershipKey: []byte(s3_constants.OwnershipObjectWriter),
					s3_constants.ExtAmzAclKey:    anonymousReadGrant("READ"),
				}}
				entry := anonymousReadEntry(acl)
				entry.Extended[s3_constants.ExtAmzOwnerKey] = owner
				filer.entries["/buckets/b/o"] = entry

				s3a := newPutTestServer(t, startFakeFiler(t, filer))
				s3a.bucketConfigCache.Remove("b")
				s3a.iam = &IdentityAccessManagement{isAuthEnabled: true}
				s3a.policyEngine = NewBucketPolicyEngine()
				s3a.iam.policyEngine = s3a.policyEngine
				s3a.bucketRegistry = NewBucketRegistry(s3a)

				send := func(handler http.HandlerFunc, method, body string) *httptest.ResponseRecorder {
					r := httptest.NewRequest(method, "/b/o?acl", strings.NewReader(body))
					r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "o"})
					r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), admin))
					r.Header.Set(s3_constants.AmzAccountId, AccountAdmin.Id)
					rr := httptest.NewRecorder()
					handler(rr, r)
					return rr
				}
				rr := send(s3a.PutObjectAclHandler, http.MethodPut, `<AccessControlPolicy><Owner><ID>admin</ID></Owner>`+xml+`</AccessControlPolicy>`)
				require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())

				for _, method := range []string{http.MethodGet, http.MethodHead} {
					rr = serveAnonymousRead(s3a, method, "o", "", nil)
					require.Equal(t, http.StatusForbidden, rr.Code, "%s: %s", method, rr.Body.String())
				}
				rr = send(s3a.GetObjectAclHandler, http.MethodGet, "")
				require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
				require.Contains(t, rr.Body.String(), "FULL_CONTROL")
				require.NotContains(t, rr.Body.String(), "AllUsers")
			})
		}
	}
}

func TestAnonymousObjectACLRangeConditionalAndRevocation(t *testing.T) {
	s3a, f := newAnonymousReadTestServer(t)
	f.entries["/buckets/b/o"] = anonymousReadEntry(anonymousReadGrant("READ"))
	rr := serveAnonymousRead(s3a, http.MethodGet, "o", "", map[string]string{"Range": "bytes=1-4"})
	require.Equal(t, 206, rr.Code, rr.Body.String())
	require.Equal(t, "ello", rr.Body.String())
	require.Equal(t, "bytes 1-4/11", rr.Header().Get("Content-Range"))
	etag := rr.Header().Get("ETag")
	require.NotEmpty(t, etag)
	rr = serveAnonymousRead(s3a, http.MethodGet, "o", "", map[string]string{"If-None-Match": etag})
	require.Equal(t, 304, rr.Code)
	f.mu.Lock()
	f.entries["/buckets/b/o"] = anonymousReadEntry([]byte(`[]`))
	f.mu.Unlock()
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		for _, headers := range []map[string]string{nil, {"Range": "bytes=1-4"}, {"If-None-Match": etag}, {"If-Match": "\"other\""}} {
			rr = serveAnonymousRead(s3a, method, "o", "", headers)
			require.Equal(t, 403, rr.Code, rr.Body.String())
			require.Empty(t, rr.Header().Get("ETag"))
		}
	}
}

func TestAnonymousObjectACLPolicy(t *testing.T) {
	for _, tc := range []struct {
		name, statement string
		acl             []byte
		tag             string
		want            int
	}{
		{"explicit deny", `{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}`, anonymousReadGrant("READ"), "", 403},
		{"unrelated deny", `{"Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/*"}`, anonymousReadGrant("READ"), "", 200},
		{"tag deny matching", `{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*","Condition":{"StringNotEquals":{"s3:ExistingObjectTag/classification":"public"}}}`, anonymousReadGrant("READ"), "private", 403},
		{"tag deny nonmatching", `{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*","Condition":{"StringNotEquals":{"s3:ExistingObjectTag/classification":"public"}}}`, anonymousReadGrant("READ"), "public", 200},
		{"tag allow private ACL", `{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*","Condition":{"StringEquals":{"s3:ExistingObjectTag/classification":"public"}}}`, []byte(`[]`), "public", 200},
		{"tag allow nonmatching", `{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*","Condition":{"StringEquals":{"s3:ExistingObjectTag/classification":"public"}}}`, []byte(`[]`), "private", 403},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a, f := newAnonymousReadTestServer(t)
			entry := anonymousReadEntry(tc.acl)
			entry.Extended[s3_constants.AmzObjectTaggingPrefix+"classification"] = []byte(tc.tag)
			f.entries["/buckets/b/o"] = entry
			require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[`+tc.statement+`]}`))
			for _, method := range []string{http.MethodGet, http.MethodHead} {
				rr := serveAnonymousRead(s3a, method, "o", "", nil)
				require.Equal(t, tc.want, rr.Code, rr.Body.String())
			}
		})
	}
}

func TestAnonymousObjectACLVersionAndDirectory(t *testing.T) {
	s3a, f := newAnonymousReadTestServer(t)
	config, _ := s3a.getBucketConfig("b")
	config.Versioning = "Enabled"
	public := anonymousReadEntry(anonymousReadGrant("READ"))
	public.Extended[s3_constants.ExtVersionIdKey] = []byte("public-version")
	public.Name = "v_public-version"
	private := anonymousReadEntry([]byte(`[]`))
	private.Extended[s3_constants.ExtVersionIdKey] = []byte("private-version")
	f.entries["/buckets/b/o.versions/v_public-version"] = public
	f.entries["/buckets/b/o.versions/v_private-version"] = private
	f.entries["/buckets/b/o"] = anonymousReadEntry([]byte(`[]`))
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		for _, tc := range []struct {
			query string
			want  int
		}{{"versionId=public-version", 200}, {"versionId=private-version", 403}, {"versionId=null", 403}, {"", 403}} {
			rr := serveAnonymousRead(s3a, method, "o", tc.query, nil)
			require.Equal(t, tc.want, rr.Code, rr.Body.String())
			if tc.want == 403 {
				require.Empty(t, rr.Header().Get("x-amz-version-id"))
			}
		}
	}
	require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:GetObjectVersion","Resource":"arn:aws:s3:::b/o"}]}`))
	rr := serveAnonymousRead(s3a, http.MethodGet, "o", "versionId=public-version", nil)
	require.Equal(t, 403, rr.Code)
	// The backing file is not an alternative key for bypassing GetObjectVersion policy.
	rr = serveAnonymousRead(s3a, http.MethodGet, "o.versions/v_public-version", "", nil)
	require.Equal(t, 403, rr.Code)
	// A versioned directory key must not return its public null-version marker.
	dir := anonymousReadEntry(anonymousReadGrant("READ"))
	dir.IsDirectory = true
	f.entries["/buckets/b/folder"] = dir
	f.entries["/buckets/b/folder/.versions/v_private-version"] = private
	rr = serveAnonymousRead(s3a, http.MethodGet, "folder/", "versionId=private-version", nil)
	require.Equal(t, 403, rr.Code)
}

// A signed read is authorized on the entry its conditional headers are checked
// against before it answers 304 or 412, as an anonymous one is.
func TestSignedConditionalReadRechecksObjectTags(t *testing.T) {
	s3a, f := newAnonymousReadTestServer(t)
	require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[{
		"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*",
		"Condition":{"StringEquals":{"s3:ExistingObjectTag/class":"public"}}}]}`))
	identity := &Identity{Name: "reader", Account: &AccountAdmin}
	serve := func(method string, headers map[string]string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, "/b/o", nil)
		r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "o"})
		r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), identity))
		for name, value := range headers {
			r.Header.Set(name, value)
		}
		handler := s3a.GetObjectHandler
		if method == http.MethodHead {
			handler = s3a.HeadObjectHandler
		}
		rr := httptest.NewRecorder()
		handler(rr, r)
		return rr
	}
	tagged := func(class string) *filer_pb.Entry {
		entry := anonymousReadEntry(nil)
		entry.Extended[s3_constants.AmzObjectTaggingPrefix+"class"] = []byte(class)
		return entry
	}
	f.entries["/buckets/b/o"] = tagged("public")
	etag := serve(http.MethodHead, nil).Header().Get("ETag")
	require.NotEmpty(t, etag)
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		f.mu.Lock()
		f.entries["/buckets/b/o"] = tagged("public")
		f.mu.Unlock()
		require.Equal(t, 304, serve(method, map[string]string{"If-None-Match": etag}).Code)
		require.Equal(t, 412, serve(method, map[string]string{"If-Match": "\"other\""}).Code)
		f.mu.Lock()
		f.entries["/buckets/b/o"] = tagged("secret")
		f.mu.Unlock()
		for _, headers := range []map[string]string{{"If-None-Match": etag}, {"If-Match": "\"other\""}} {
			rr := serve(method, headers)
			require.Equal(t, 403, rr.Code, "%s %v", method, headers)
			require.Empty(t, rr.Header().Get("ETag"))
		}
	}
}

// The public ACLs name all users. A caller whose credentials allow it nothing could
// read what is public only without them.
func TestSignedReadOfWhatIsPublic(t *testing.T) {
	const bucket = "shared-bucket"
	const denyRead = `{"Effect":"Deny","Principal":"*","Action":["s3:GetObject","s3:ListBucket"],"Resource":["arn:aws:s3:::shared-bucket","arn:aws:s3:::shared-bucket/*"]}`
	newServer := func(t *testing.T, publicBucket bool) (*S3ApiServer, *Identity, func(method, target string, change func(*http.Request)) *httptest.ResponseRecorder) {
		s3a, f, _ := newHeaderTestServer(t, "")
		s3a.bucketConfigCache.Set(bucket, &BucketConfig{Name: bucket, Ownership: s3_constants.OwnershipObjectWriter, IsPublicRead: publicBucket})
		f.entries["/buckets/"+bucket] = &filer_pb.Entry{Name: bucket, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
		for name, acl := range map[string][]byte{"public": anonymousReadGrant("READ"), "private": []byte(`[]`)} {
			entry := anonymousReadEntry(acl)
			entry.Name = name
			f.entries["/buckets/"+bucket+"/"+name] = entry
		}
		s3a.policyEngine = NewBucketPolicyEngine()
		s3a.iam = setupRoutingTestServer(t).iam
		t.Cleanup(s3a.iam.Shutdown)
		s3a.iam.policyEngine = s3a.policyEngine
		identity := s3a.iam.accessKeyIdent[routingTestAccessKey]
		identity.Actions = []Action{"Read:another-bucket"}
		s3a.cb = &CircuitBreaker{s3a: s3a}
		router := mux.NewRouter()
		s3a.registerRouter(router)
		return s3a, identity, func(method, target string, change func(*http.Request)) *httptest.ResponseRecorder {
			r := httptest.NewRequest(method, "/"+bucket+target, nil)
			signRoutingTestRequest(t, r, "", "s3")
			if change != nil {
				change(r)
			}
			rr := httptest.NewRecorder()
			router.ServeHTTP(rr, r)
			return rr
		}
	}

	t.Run("object", func(t *testing.T) {
		_, identity, send := newServer(t, false)
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			require.Equal(t, 200, send(method, "/public", nil).Code, method)
			require.Equal(t, 403, send(method, "/private", nil).Code, method)
			require.Equal(t, 403, send(method, "/missing", nil).Code, method)
		}
		require.Equal(t, "hello world", send(http.MethodGet, "/public", nil).Body.String())
		require.Equal(t, 403, send(http.MethodGet, "/private?versionId=x", nil).Code)
		identity.Account, identity.Actions = &AccountAdmin, []Action{"Read:" + bucket}
		require.Equal(t, 400, send(http.MethodGet, "/private?versionId=x", nil).Code)
		identity.Actions = []Action{"Read:another-bucket"}
		for _, target := range []string{"/public?acl", "/public?tagging", "/public?attributes", "/", "/?list-type=2"} {
			require.Equal(t, 403, send(http.MethodGet, target, nil).Code, target)
		}
		require.Equal(t, 403, send(http.MethodPut, "/public", nil).Code)
		require.Equal(t, 403, send(http.MethodDelete, "/public", nil).Code)
		// The credentials still have to be right.
		require.Equal(t, 403, send(http.MethodGet, "/public", func(r *http.Request) {
			r.Header.Set("Authorization", r.Header.Get("Authorization")+"0")
		}).Code)
	})
	t.Run("bucket", func(t *testing.T) {
		_, _, send := newServer(t, true)
		require.Equal(t, 200, send(http.MethodHead, "/", nil).Code)
		for _, target := range []string{"/", "/?list-type=2"} {
			rr := send(http.MethodGet, target, nil)
			require.Equal(t, 200, rr.Code, target)
			require.Contains(t, rr.Body.String(), "<Key>private</Key>", target)
		}
		require.Equal(t, 403, send(http.MethodGet, "/private", nil).Code, "the object has an ACL of its own")
		require.Equal(t, 404, send(http.MethodGet, "/missing", nil).Code)
		require.Equal(t, 403, send(http.MethodGet, "/?versions", nil).Code)
		require.Equal(t, 403, send(http.MethodGet, "/?acl", nil).Code)
	})
	t.Run("a denial comes first", func(t *testing.T) {
		requireDenied := func(send func(string, string, func(*http.Request)) *httptest.ResponseRecorder) {
			require.Equal(t, 403, send(http.MethodGet, "/public", nil).Code)
			require.Equal(t, 403, send(http.MethodGet, "/?list-type=2", nil).Code)
		}
		s3a, _, send := newServer(t, true)
		require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy(bucket, `{"Version":"2012-10-17","Statement":[`+denyRead+`]}`))
		requireDenied(send)
		s3a, identity, send := newServer(t, true)
		s3a.iam.iamPolicyEngine = policy_engine.NewPolicyEngine()
		require.NoError(t, s3a.iam.iamPolicyEngine.SetBucketPolicy("no-read", `{"Version":"2012-10-17","Statement":[`+denyRead+`]}`))
		identity.PolicyNames = []string{"no-read"}
		requireDenied(send)
	})
	t.Run("a permission boundary holds", func(t *testing.T) {
		s3a, identity, send := newServer(t, true)
		require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy(bucket, `{"Version":"2012-10-17","Statement":[
			{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::shared-bucket/private"}]}`))
		identity.Account = &AccountAdmin
		identity.permissionBoundary = []Action{s3_constants.ACTION_WRITE}
		for _, target := range []string{"/public", "/private", "/missing", "/", "/?list-type=2"} {
			require.Equal(t, 403, send(http.MethodGet, target, nil).Code, target)
		}
		require.Equal(t, 403, send(http.MethodHead, "/", nil).Code)
		identity.permissionBoundary = []Action{s3_constants.ACTION_READ, s3_constants.ACTION_LIST}
		for _, target := range []string{"/public", "/private", "/", "/?list-type=2"} {
			require.Equal(t, 200, send(http.MethodGet, target, nil).Code, target)
		}
	})
}

func TestSignedReadOfVersionFileKey(t *testing.T) {
	s3a, f := newAnonymousReadTestServer(t)
	config, _ := s3a.getBucketConfig("b")
	config.Versioning = "Enabled"
	version := anonymousReadEntry(nil)
	version.Name = "v_v1"
	version.Extended[s3_constants.ExtVersionIdKey] = []byte("v1")
	f.entries["/buckets/b/o.versions/v_v1"] = version
	f.entries["/buckets/b/u.versions/v_literal"] = anonymousReadEntry(nil)
	identity := &Identity{Name: "reader", Actions: []Action{s3_constants.ACTION_READ}}
	serve := func(method, object, query string, headers map[string]string) int {
		r := httptest.NewRequest(method, "/b/"+object+"?"+query, nil)
		r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": object})
		r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), identity))
		for name, value := range headers {
			r.Header.Set(name, value)
		}
		handler := s3a.GetObjectHandler
		if method == http.MethodHead {
			handler = s3a.HeadObjectHandler
		}
		rr := httptest.NewRecorder()
		handler(rr, r)
		return rr.Code
	}
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		require.Equal(t, 200, serve(method, "o", "versionId=v1", nil))
		require.Equal(t, 403, serve(method, "o.versions/v_v1", "", nil))
		require.NotEqual(t, 200, serve(method, "o.versions/v_v1/", "", nil))
		require.Equal(t, 403, serve(method, "o.versions/v_v1", "", map[string]string{"If-None-Match": "*"}))
		require.Equal(t, 200, serve(method, "u.versions/v_literal", "", nil))
	}
	r := httptest.NewRequest(http.MethodPut, "/b/dst", nil)
	r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), identity))
	require.Equal(t, s3err.ErrAccessDenied, s3a.recheckCopySourcePolicy(r, "b", "o.versions/v_v1", "", version.Extended, "CopyObjectHandler"))
	require.Equal(t, s3err.ErrNone, s3a.recheckCopySourcePolicy(r, "b", "o", "v1", version.Extended, "CopyObjectHandler"))
	for _, action := range []string{s3_constants.ACTION_GET_OBJECT_RETENTION, s3_constants.ACTION_PUT_OBJECT_LEGAL_HOLD, string(s3_constants.ACTION_WRITE)} {
		require.Equal(t, s3err.ErrAccessDenied, s3a.recheckTagConditionedPolicyWithLookup(r, "b", "o.versions/v_v1", "", action, "t"))
		require.Equal(t, s3err.ErrNone, s3a.recheckTagConditionedPolicyWithLookup(r, "b", "o", "v1", action, "t"))
		require.Equal(t, s3err.ErrNone, s3a.recheckTagConditionedPolicyWithLookup(r, "b", "u.versions/v_literal", "", action, "t"))
	}
	require.Equal(t, s3err.ErrAccessDenied, s3a.deleteDirectoryMarker(r, "b", "o.versions/v_v1/", nil, nil))
	require.Contains(t, f.entries, "/buckets/b/o.versions/v_v1")
	chunked := anonymousReadEntry(nil)
	chunked.Name = "v_v2"
	chunked.Content = nil
	chunked.Chunks = []*filer_pb.FileChunk{{FileId: "1,02", Size: 11}}
	chunked.Extended[s3_constants.ExtVersionIdKey] = []byte("v2")
	f.entries["/buckets/b/o.versions/v_v2"] = chunked
	require.Equal(t, s3err.ErrAccessDenied, s3a.deleteDirectoryMarker(r, "b", "o.versions/v_v2/", nil, nil))
}

func TestWriteToVersionFileKey(t *testing.T) {
	for _, state := range []string{"Suspended", "Enabled"} {
		s3a, f := newAnonymousReadTestServer(t)
		config, _ := s3a.getBucketConfig("b")
		config.Versioning = state
		version := anonymousReadEntry(nil)
		version.Name = "v_v1"
		version.Extended[s3_constants.ExtVersionIdKey] = []byte("v1")
		f.entries["/buckets/b/o.versions/v_v1"] = version
		f.entries["/buckets/b/u.versions/v_literal"] = anonymousReadEntry(nil)
		nullVersion := anonymousReadEntry(nil)
		nullVersion.Name = "v_null"
		nullVersion.Extended[s3_constants.ExtVersionIdKey] = []byte("null")
		f.entries["/buckets/b/o.versions/v_null"] = nullVersion
		f.entries["/buckets/b/o.versions/v_null.versions"] = &filer_pb.Entry{Name: "v_null.versions", IsDirectory: true, Extended: map[string][]byte{
			s3_constants.ExtLatestVersionIdKey:       []byte("v9"),
			s3_constants.ExtLatestVersionFileNameKey: []byte("v_v9"),
		}}
		nested := anonymousReadEntry(nil)
		nested.Name = "v_v9"
		nested.Extended[s3_constants.ExtVersionIdKey] = []byte("v9")
		f.entries["/buckets/b/o.versions/v_null.versions/v_v9"] = nested
		require.Equal(t, s3err.ErrAccessDenied, s3a.checkVersionFileWrite("b", "o.versions/v_v1", "t"), state)
		require.Equal(t, s3err.ErrAccessDenied, s3a.checkVersionFileWrite("b", "o.versions/v_null", "t"), state)
		require.Equal(t, s3err.ErrAccessDenied, s3a.checkVersionFileWrite("b", "/o.versions/v_v1/", "t"), state)
		require.Equal(t, s3err.ErrNone, s3a.checkVersionFileWrite("b", "o.versions/v_v2", "t"), state)
		require.Equal(t, s3err.ErrNone, s3a.checkVersionFileWrite("b", "u.versions/v_literal", "t"), state)
		require.Equal(t, s3err.ErrNone, s3a.checkVersionFileWrite("b", "o", "t"), state)

		for _, key := range []string{"o.versions/v_v1/x", "o.versions/v_v1/d/", "o.versions/v_v1/d/x.versions/v_v2", "o.versions/v_null/x", "u.versions/v_null/"} {
			require.Equal(t, s3err.ErrAccessDenied, s3a.checkVersionFileWrite("b", key, "t"), "%s %s", state, key)
			_, code := s3a.deleteVersionedObject(httptest.NewRequest(http.MethodDelete, "/b/"+key, nil), "b", key, "", state, nil)
			require.Equal(t, s3err.ErrAccessDenied, code, "%s %s", state, key)
		}
		for _, key := range []string{"o.versions/v_v2/x", "u.versions/v_literal/x", "o.versions/x/y", "o.versions/v_nullable/x"} {
			require.Equal(t, s3err.ErrNone, s3a.checkVersionFileWrite("b", key, "t"), "%s %s", state, key)
		}
	}
}

func TestMarkNotVersion(t *testing.T) {
	s3a, _ := newAnonymousReadTestServer(t)
	const id = "400000000000000100000000000000ab"
	for _, tc := range []struct{ key, stamped, want string }{
		{"o.versions/v_" + id, "", "null"},
		{"d/.versions/v_" + id, "", "null"},
		{"o.versions/v_" + id, id, id},
		{"o.versions/v_literal", "", ""},
		{"o.versions/v_null", "", ""},
		{"o/v_" + id, "", ""},
		{"o", "", ""},
	} {
		entry := &filer_pb.Entry{}
		if tc.stamped != "" {
			entry.Extended = map[string][]byte{s3_constants.ExtVersionIdKey: []byte(tc.stamped)}
		}
		s3a.markNotVersion(tc.key, entry)
		require.Equal(t, tc.want, string(entry.Extended[s3_constants.ExtVersionIdKey]), tc.key)
	}
}

func TestClearedMarkerKeepsTheLatestVersionPointer(t *testing.T) {
	entry := &filer_pb.Entry{Name: "o.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: "text/plain"}, Extended: map[string][]byte{
		s3_constants.ExtETagKey:                  []byte("etag"),
		s3_constants.ExtVersionIdKey:             []byte("null"),
		s3_constants.ExtLatestVersionIdKey:       []byte("v1"),
		s3_constants.ExtLatestVersionFileNameKey: []byte("v_v1"),
		s3_constants.ExtNullVersionIsLatestKey:   []byte("true"),
	}}
	entry.ClearDirectoryKeyObject()
	require.Equal(t, map[string][]byte{
		s3_constants.ExtLatestVersionIdKey:       []byte("v1"),
		s3_constants.ExtLatestVersionFileNameKey: []byte("v_v1"),
		s3_constants.ExtNullVersionIsLatestKey:   []byte("true"),
	}, entry.Extended)
}

func TestWriteToVersionFileKeyReadsLogicalOwner(t *testing.T) {
	gateway := &anonymousReadFiler{entries: make(map[string]*filer_pb.Entry)}
	owner := &anonymousReadFiler{entries: make(map[string]*filer_pb.Entry)}
	gatewayAddr, ownerAddr := startFakeFiler(t, gateway), startFakeFiler(t, owner)
	s3a := newPutTestServer(t, gatewayAddr)
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningSuspended})
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, gatewayAddr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{gatewayAddr, ownerAddr}, 1)

	object := ""
	for i := 0; i < 1000 && object == ""; i++ {
		candidate := fmt.Sprintf("o%d", i)
		if s3a.routableWriteOwner("b", candidate) == ownerAddr && s3a.routableWriteOwner("b", candidate+".versions/v_v1") == gatewayAddr {
			object = candidate
		}
	}
	require.NotEmpty(t, object)
	version := anonymousReadEntry(nil)
	version.Name = "v_v1"
	version.Extended[s3_constants.ExtVersionIdKey] = []byte("v1")
	owner.entries["/buckets/b/"+object+".versions/v_v1"] = version
	require.Equal(t, s3err.ErrAccessDenied, s3a.checkVersionFileWrite("b", object+".versions/v_v1", "t"))

	s3a.markOwnerUnreachable(ownerAddr)
	require.Equal(t, s3err.ErrAccessDenied, s3a.checkVersionFileWrite("b", object+".versions/v_v1", "t"))
	gateway.mu.Lock()
	gateway.onLookup = func() { s3a.unreachableOwners.Delete(ownerAddr) }
	gateway.mu.Unlock()
	s3a.markOwnerUnreachable(ownerAddr)
	require.Equal(t, s3err.ErrAccessDenied, s3a.checkVersionFileWrite("b", object+".versions/v_v1", "t"))
	gateway.mu.Lock()
	gateway.onLookup = nil
	gateway.mu.Unlock()
	s3a.markOwnerUnreachable(ownerAddr)
	require.Equal(t, s3err.ErrNone, s3a.checkVersionFileWrite("b", object+".versions/v_v2", "t"))
	owner.mu.Lock()
	owner.lookupErr = status.Error(codes.Unavailable, "owner down")
	owner.mu.Unlock()
	s3a.markOwnerUnreachable(ownerAddr)
	require.Equal(t, s3err.ErrInternalError, s3a.checkVersionFileWrite("b", object+".versions/v_v2", "t"))
}

func TestAnonymousObjectACLDoesNotReplaceAuthentication(t *testing.T) {
	s3a, f := newAnonymousReadTestServer(t)
	f.entries["/buckets/b/o"] = anonymousReadEntry(anonymousReadGrant("READ"))
	for _, header := range []string{"", "invalid", "AWS4-HMAC-SHA256 broken", "AWS invalid:signature"} {
		rr := serveAnonymousRead(s3a, http.MethodGet, "o", "", map[string]string{"Authorization": header})
		require.NotEqual(t, 200, rr.Code, rr.Body.String())
	}
	for _, query := range []string{"X-Amz-Credential=unknown", "AWSAccessKeyId=unknown"} {
		rr := serveAnonymousRead(s3a, http.MethodGet, "o", query, nil)
		require.NotEqual(t, 200, rr.Code, rr.Body.String())
	}
	// The metadata ACL must never provide a grant for another API operation.
	for _, query := range []string{"acl", "tagging", "attributes", "uploadId=upload", "uploads", "retention", "legal-hold"} {
		called := false
		r := mux.SetURLVars(httptest.NewRequest(http.MethodGet, "/b/o?"+query, nil), map[string]string{"bucket": "b", "object": "o"})
		rr := httptest.NewRecorder()
		s3a.AuthWithPublicRead(func(http.ResponseWriter, *http.Request) { called = true }, s3_constants.ACTION_READ)(rr, r)
		require.False(t, called, query)
	}
	// Nor does a public-read bucket stand in for the ACL of the object then.
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Ownership: s3_constants.OwnershipObjectWriter, IsPublicRead: true})
	f.entries["/buckets/b/o"] = anonymousReadEntry([]byte(`[]`))
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		for _, query := range []string{"", "uploads", "uploads=%0A", "uploadId=%0A", "tagging=%0A"} {
			rr := serveAnonymousRead(s3a, method, "o", query, nil)
			require.Equal(t, 403, rr.Code, "%s ?%s", method, query)
		}
	}
	// Keep the existing no-auth development mode, including objects without ACLs.
	s3a.iam.isAuthEnabled = false
	f.entries["/buckets/b/o"] = anonymousReadEntry(nil)
	rr := serveAnonymousRead(s3a, http.MethodGet, "o", "", nil)
	require.Equal(t, 200, rr.Code, rr.Body.String())
}

// HEAD has no subresource routes: it is the same read whatever the query names.
func TestAnonymousHeadWithSubresource(t *testing.T) {
	s3a, f := newAnonymousReadTestServer(t)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Ownership: s3_constants.OwnershipObjectWriter, IsPublicRead: true})
	f.entries["/buckets/b/private"] = anonymousReadEntry([]byte(`[]`))
	f.entries["/buckets/b/public"] = anonymousReadEntry(anonymousReadGrant("READ"))
	for _, query := range []string{"", "uploads", "uploadId=u", "acl", "tagging", "attributes", "retention", "legal-hold"} {
		require.Equal(t, 403, serveAnonymousRead(s3a, http.MethodHead, "private", query, nil).Code, query)
		require.Equal(t, 200, serveAnonymousRead(s3a, http.MethodHead, "public", query, nil).Code, query)
	}
}

// A bucket without versioning answers a versionId like any other miss.
func TestAnonymousVersionIdWithoutVersioning(t *testing.T) {
	s3a, _ := newAnonymousReadTestServer(t)
	s3a.bucketConfigCache.Set("public", &BucketConfig{Name: "public", IsPublicRead: true})
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		for bucket, want := range map[string]int{"b": 403, "missing": 403, "public": 400} {
			r := httptest.NewRequest(method, "/"+bucket+"/o?versionId=v", nil)
			r = mux.SetURLVars(r, map[string]string{"bucket": bucket, "object": "o"})
			handler := s3a.GetObjectHandler
			if method == http.MethodHead {
				handler = s3a.HeadObjectHandler
			}
			rr := httptest.NewRecorder()
			s3a.AuthWithPublicRead(handler, s3_constants.ACTION_READ)(rr, r)
			require.Equal(t, want, rr.Code, "%s %s", method, bucket)
		}
	}
}

func TestAuthWithPublicReadDropsInternalHeaders(t *testing.T) {
	s3a, _ := newAnonymousReadTestServer(t)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", IsPublicRead: true})
	r := mux.SetURLVars(httptest.NewRequest(http.MethodGet, "/b?list-type=2", nil), map[string]string{"bucket": "b"})
	r.Header.Set(s3_constants.SeaweedFSPrincipalHeader, "arn:aws:iam::admin:user/admin")
	served := false
	s3a.AuthWithPublicRead(func(_ http.ResponseWriter, r *http.Request) {
		served = true
		require.Equal(t, "*", buildPrincipalARN(nil, r))
	}, s3_constants.ACTION_LIST)(httptest.NewRecorder(), r)
	require.True(t, served)
}

func TestAnonymousObjectACLMetadataFailure(t *testing.T) {
	s3a, f := newAnonymousReadTestServer(t)
	f.lookupErr = status.Error(codes.Internal, "metadata unavailable")
	rr := serveAnonymousRead(s3a, http.MethodGet, "o", "", nil)
	require.NotEqual(t, 200, rr.Code)
	require.NotContains(t, rr.Body.String(), "hello world")
	// Injected internal headers cannot select an authenticated principal.
	f.lookupErr = nil
	f.entries["/buckets/b/o"] = anonymousReadEntry([]byte(`[]`))
	require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::admin:user/admin"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}]}`))
	rr = serveAnonymousRead(s3a, http.MethodGet, "o", "", map[string]string{s3_constants.SeaweedFSPrincipalHeader: "arn:aws:iam::admin:user/admin", s3_constants.AmzAccountId: "admin"})
	require.Equal(t, 403, rr.Code)
	require.False(t, strings.Contains(rr.Body.String(), "hello world"))
}

func TestAnonymousObjectACLLegacyOwnership(t *testing.T) {
	s3a, f := newAnonymousReadTestServer(t)
	config, _ := s3a.getBucketConfig("b")
	f.entries["/buckets/b/o"] = anonymousReadEntry(anonymousReadGrant("READ"))
	for _, tc := range []struct {
		ownership string
		want      int
	}{
		{"", 200}, {s3_constants.OwnershipBucketOwnerPreferred, 200},
		{s3_constants.OwnershipBucketOwnerEnforced, 403}, {"invalid", 403},
	} {
		config.Ownership = tc.ownership
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			rr := serveAnonymousRead(s3a, method, "o", "", nil)
			require.Equal(t, tc.want, rr.Code, tc.ownership)
		}
	}
	// A literal user key containing .versions is allowed without internal version metadata.
	config.Ownership = ""
	f.entries["/buckets/b/o.versions/v_literal"] = anonymousReadEntry(anonymousReadGrant("READ"))
	rr := serveAnonymousRead(s3a, http.MethodGet, "o.versions/v_literal", "", nil)
	require.Equal(t, 200, rr.Code, rr.Body.String())
}

func TestAnonymousObjectACLIgnorePublicAcls(t *testing.T) {
	publicBucket := &filer_pb.Entry{Name: "b", IsDirectory: true, Extended: map[string][]byte{
		s3_constants.ExtAmzAclKey: anonymousReadGrant("READ"),
	}}
	ignoring := proto.Clone(publicBucket).(*filer_pb.Entry)
	ignoring.Extended[s3_constants.ExtPublicAccessBlockKey] = []byte(`<PublicAccessBlockConfiguration><IgnorePublicAcls>true</IgnorePublicAcls></PublicAccessBlockConfiguration>`)
	for _, tc := range []struct {
		name   string
		bucket *filer_pb.Entry
		acl    []byte
		want   int
	}{
		{"public object", publicBucket, anonymousReadGrant("READ"), 200},
		{"public object ignored", ignoring, anonymousReadGrant("READ"), 403},
		{"public bucket", publicBucket, nil, 200},
		{"public bucket ignored", ignoring, nil, 403},
	} {
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			t.Run(tc.name+"/"+method, func(t *testing.T) {
				s3a, f := newAnonymousReadTestServer(t)
				s3a.bucketConfigCache.Set("b", s3a.newBucketConfigFromEntry("b", tc.bucket))
				f.entries["/buckets/b/o"] = anonymousReadEntry(tc.acl)
				rr := serveAnonymousRead(s3a, method, "o", "", nil)
				require.Equal(t, tc.want, rr.Code, rr.Body.String())
				if tc.want == 403 {
					require.NotContains(t, rr.Body.String(), "hello world")
				}
			})
		}
	}
}

func TestAnonymousObjectACLConfiguredIdentity(t *testing.T) {
	for _, tc := range []struct {
		name     string
		public   bool
		actions  []Action
		policy   string
		disabled bool
		want     int
	}{
		{"legacy anonymous permission", false, []Action{s3_constants.ACTION_READ}, "", false, 200},
		{"identity policy allow", false, nil, `{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}`, false, 200},
		// The fixture bucket "b" is shorter than S3's three-character minimum,
		// so a denial for a resolved identity answers InvalidBucketName.
		{"identity deny beats object ACL", true, nil, `{"Effect":"Deny","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}`, false, 400},
		{"disabled identity cannot grant", false, []Action{s3_constants.ACTION_READ}, "", true, 403},
		{"public ACL does not require identity", true, nil, "", true, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a, f := newAnonymousReadTestServer(t)
			acl := []byte(`[]`)
			if tc.public {
				acl = anonymousReadGrant("READ")
			}
			f.entries["/buckets/b/o"] = anonymousReadEntry(acl)
			identity := &Identity{Name: s3_constants.AccountAnonymousId, Actions: tc.actions, Disabled: tc.disabled}
			if tc.policy != "" {
				identity.PolicyNames = []string{"anonymous-policy"}
				s3a.iam.iamPolicyEngine = policy_engine.NewPolicyEngine()
				require.NoError(t, s3a.iam.iamPolicyEngine.SetBucketPolicy("anonymous-policy", `{"Version":"2012-10-17","Statement":[`+tc.policy+`]}`))
			}
			s3a.iam.identityAnonymous = identity
			rr := serveAnonymousRead(s3a, http.MethodGet, "o", "", nil)
			require.Equal(t, tc.want, rr.Code, rr.Body.String())
		})
	}
}

func TestAnonymousObjectACLRemoteCacheReauthorization(t *testing.T) {
	for _, revokeACL := range []bool{true, false} {
		t.Run(map[bool]string{true: "ACL revoked", false: "policy tag changed"}[revokeACL], func(t *testing.T) {
			cached := anonymousReadEntry(anonymousReadGrant("READ"))
			cached.Content = nil
			cached.Chunks = []*filer_pb.FileChunk{{FileId: "1,abc", Size: 11}}
			if revokeACL {
				cached.Extended[s3_constants.ExtAmzAclKey] = []byte(`[]`)
			} else {
				cached.Extended[s3_constants.AmzObjectTaggingPrefix+"classification"] = []byte("private")
			}
			address := startFakeCacheFiler(t, &fakeCacheFiler{cache: func(context.Context, *filer_pb.CacheRemoteObjectToLocalClusterRequest) (*filer_pb.CacheRemoteObjectToLocalClusterResponse, error) {
				return &filer_pb.CacheRemoteObjectToLocalClusterResponse{Entry: cached}, nil
			}})
			s3a := newPutTestServer(t, address)
			s3a.iam = &IdentityAccessManagement{isAuthEnabled: true}
			s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Ownership: s3_constants.OwnershipObjectWriter})
			s3a.policyEngine = NewBucketPolicyEngine()
			if !revokeACL {
				require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*","Condition":{"StringNotEquals":{"s3:ExistingObjectTag/classification":"public"}}}]}`))
			}
			r := mux.SetURLVars(httptest.NewRequest(http.MethodGet, "/b/o", nil), map[string]string{"bucket": "b", "object": "o"})
			r, deferred := s3a.deferAnonymousObjectRead(r, s3_constants.ACTION_READ, "b", "o")
			require.True(t, deferred)
			entry := anonymousReadEntry(anonymousReadGrant("READ"))
			entry.Content = nil
			entry.RemoteEntry = &filer_pb.RemoteEntry{RemoteSize: 11}
			entry.Extended[s3_constants.AmzObjectTaggingPrefix+"classification"] = []byte("public")
			require.Equal(t, s3err.ErrNone, s3a.authorizeAnonymousObjectRead(r, "b", "o", entry.Extended))
			w := httptest.NewRecorder()
			err := s3a.streamFromVolumeServers(w, r, entry, "", "b", "o", "")
			require.Error(t, err)
			require.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
			require.NotContains(t, w.Body.String(), "hello world")
		})
	}
}
