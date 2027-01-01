package s3api

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
)

func newMiscTestServer(t *testing.T, bucket string) *S3ApiServer {
	t.Helper()
	s3a := &S3ApiServer{
		iam:               &IdentityAccessManagement{isAuthEnabled: true},
		bucketConfigCache: NewBucketConfigCache(time.Minute),
	}
	s3a.bucketConfigCache.Set(bucket, &BucketConfig{Name: bucket})
	return s3a
}

func newBucketRequest(method, bucket, query, body string) *http.Request {
	req := httptest.NewRequest(method, "/"+bucket+"?"+query, strings.NewReader(body))
	req = mux.SetURLVars(req, map[string]string{"bucket": bucket})
	return req
}

func TestHasExplicitBucketACL(t *testing.T) {
	cases := []struct {
		name    string
		headers map[string]string
		want    bool
	}{
		{name: "none", headers: nil, want: false},
		{name: "private is default", headers: map[string]string{s3_constants.AmzCannedAcl: "private"}, want: false},
		{name: "canned public-read", headers: map[string]string{s3_constants.AmzCannedAcl: "public-read"}, want: true},
		{name: "canned case-insensitive private", headers: map[string]string{s3_constants.AmzCannedAcl: "PRIVATE"}, want: false},
		{name: "grant read", headers: map[string]string{s3_constants.AmzAclRead: `id="x"`}, want: true},
		{name: "grant full control", headers: map[string]string{s3_constants.AmzAclFullControl: `id="x"`}, want: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := newBucketRequest(http.MethodPut, "b", "", "")
			for k, v := range tc.headers {
				req.Header.Set(k, v)
			}
			if got := hasExplicitBucketACL(req); got != tc.want {
				t.Fatalf("hasExplicitBucketACL = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestGetBucketPolicyStatusIsPublic(t *testing.T) {
	const allow = `{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::status/*"`
	for _, tc := range []struct {
		name, statement string
		public          bool
	}{
		{"everyone", allow + `}`, true},
		{"everyone over TLS", allow + `,"Condition":{"Bool":{"aws:SecureTransport":"true"}}}`, true},
		{"everyone with a referer", allow + `,"Condition":{"StringLike":{"aws:Referer":"https://example.com/*"}}}`, true},
		{"everyone from any address", allow + `,"Condition":{"IpAddress":{"aws:SourceIp":"0.0.0.0/0"}}}`, true},
		{"every account", strings.Replace(allow, `"*"`, `{"AWS":"arn:aws:iam::*:root"}`, 1) + `}`, true},
		{"one network", allow + `,"Condition":{"IpAddress":{"aws:SourceIp":"10.0.0.0/8"}}}`, false},
		{"one user", strings.Replace(allow, `"*"`, `{"AWS":"arn:aws:iam::123456789012:user/a"}`, 1) + `}`, false},
		{"a deny", strings.Replace(allow, "Allow", "Deny", 1) + `}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a := newPutTestServer(t, startFakeFiler(t, &ambiguousPutFiler{entries: map[string]*filer_pb.Entry{
				"/buckets/status": {Name: "status", IsDirectory: true, Extended: map[string][]byte{
					BUCKET_POLICY_METADATA_KEY: []byte(`{"Version":"2012-10-17","Statement":[` + tc.statement + `]}`),
				}},
			}}))
			s3a.iam = &IdentityAccessManagement{}
			rr := httptest.NewRecorder()
			s3a.GetBucketPolicyStatusHandler(rr, newBucketRequest(http.MethodGet, "status", "policyStatus", ""))
			require.Equal(t, http.StatusOK, rr.Code, rr.Body)
			var status policyStatusResponse
			require.NoError(t, xml.Unmarshal(rr.Body.Bytes(), &status))
			require.Equal(t, tc.public, status.IsPublic, rr.Body)
		})
	}
}

func TestPutBucketRequestPaymentBucketOwner(t *testing.T) {
	s3a := newMiscTestServer(t, "b")
	body := `<RequestPaymentConfiguration><Payer>BucketOwner</Payer></RequestPaymentConfiguration>`
	req := newBucketRequest(http.MethodPut, "b", "requestPayment=", body)
	rec := httptest.NewRecorder()

	s3a.PutBucketRequestPaymentHandler(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d, body=%s", rec.Code, http.StatusOK, rec.Body.String())
	}
}

func TestGetBucketRequestPayment(t *testing.T) {
	s3a := newMiscTestServer(t, "b")
	s3a.bucketConfigCache.SetNegativeCache("missing")

	rec := httptest.NewRecorder()
	s3a.GetBucketRequestPaymentHandler(rec, newBucketRequest(http.MethodGet, "b", "requestPayment=", ""))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	if !strings.Contains(rec.Body.String(), "<Payer>BucketOwner</Payer>") {
		t.Fatalf("missing BucketOwner payer: %s", rec.Body.String())
	}

	rec = httptest.NewRecorder()
	s3a.GetBucketRequestPaymentHandler(rec, newBucketRequest(http.MethodGet, "missing", "requestPayment=", ""))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing bucket status = %d, want %d", rec.Code, http.StatusNotFound)
	}
	if !strings.Contains(rec.Body.String(), "NoSuchBucket") {
		t.Fatalf("body = %s, want NoSuchBucket", rec.Body.String())
	}
}

func TestPutBucketRequestPaymentRequesterRejected(t *testing.T) {
	s3a := newMiscTestServer(t, "b")
	body := `<RequestPaymentConfiguration><Payer>Requester</Payer></RequestPaymentConfiguration>`
	req := newBucketRequest(http.MethodPut, "b", "requestPayment=", body)
	rec := httptest.NewRecorder()

	s3a.PutBucketRequestPaymentHandler(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d, body=%s", rec.Code, http.StatusBadRequest, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "MalformedXML") {
		t.Fatalf("body missing MalformedXML: %s", rec.Body.String())
	}
}

// A client that asks for BucketOwnerEnforced wants no ACLs in its bucket. Dropped,
// the header would leave a bucket in which a public-read upload is public.
func TestPutBucketKeepsTheObjectOwnership(t *testing.T) {
	for _, tc := range []struct {
		ownership, acl string
		status         int
		code           string
	}{
		{ownership: s3_constants.OwnershipBucketOwnerEnforced, status: http.StatusOK},
		{ownership: s3_constants.OwnershipBucketOwnerEnforced, acl: "private", status: http.StatusOK},
		{ownership: s3_constants.OwnershipBucketOwnerEnforced, acl: "public-read", status: http.StatusBadRequest, code: "InvalidBucketAclWithObjectOwnership"},
		{ownership: s3_constants.OwnershipBucketOwnerPreferred, status: http.StatusOK},
		{ownership: s3_constants.OwnershipObjectWriter, status: http.StatusOK},
		{ownership: "Bogus", status: http.StatusBadRequest, code: "InvalidArgument"},
		{ownership: "", status: http.StatusOK},
	} {
		f := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{}}
		s3a := newPutTestServer(t, startFakeFiler(t, f))
		s3a.iam = &IdentityAccessManagement{}
		s3a.bucketRegistry = NewBucketRegistry(s3a)
		r := mux.SetURLVars(httptest.NewRequest(http.MethodPut, "/new-bucket", nil), map[string]string{"bucket": "new-bucket"})
		for name, value := range map[string]string{s3_constants.AmzObjectOwnership: tc.ownership, s3_constants.AmzCannedAcl: tc.acl} {
			if value != "" {
				r.Header.Set(name, value)
			}
		}
		w := httptest.NewRecorder()
		s3a.PutBucketHandler(w, r)
		require.Equal(t, tc.status, w.Code, "%+v: %s", tc, w.Body)
		require.Contains(t, w.Body.String(), tc.code)
		entry := f.entries["/buckets/new-bucket"]
		require.Equal(t, tc.status == http.StatusOK, entry != nil, "%+v", tc)
		if entry != nil {
			require.Equal(t, tc.ownership, string(entry.Extended[s3_constants.ExtOwnershipKey]))
		}
	}
}

// Object Lock that is asked for in the query without a presigned signature is not left out.
func TestPutBucketObjectLockInTheQuery(t *testing.T) {
	f := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{}}
	s3a := newPutTestServer(t, startFakeFiler(t, f))
	s3a.iam = &IdentityAccessManagement{}
	s3a.bucketRegistry = NewBucketRegistry(s3a)
	w := httptest.NewRecorder()
	s3a.PutBucketHandler(w, newBucketRequest(http.MethodPut, "locked", "x-amz-bucket-object-lock-enabled=true", ""))
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body)
	require.Contains(t, w.Body.String(), "InvalidRequest")
	require.Empty(t, f.entries)
}

// The ownership header needs s3:PutBucketOwnershipControls besides
// s3:CreateBucket, as PUT ?ownershipControls does.
func TestPutBucketObjectOwnershipNeedsItsPermission(t *testing.T) {
	const bucket = "app-uploads"
	allowCreate := `{"Effect":"Allow","Action":"s3:CreateBucket","Resource":"arn:aws:s3:::app-*"}`
	for _, tc := range []struct {
		name, statements, ownership string
		actions                     []Action
		status                      int
	}{
		{name: "create only", statements: allowCreate, ownership: s3_constants.OwnershipObjectWriter, status: http.StatusForbidden},
		{name: "create only, no header", statements: allowCreate, status: http.StatusOK},
		{name: "both allowed", statements: allowCreate + `,{"Effect":"Allow","Action":"s3:PutBucketOwnershipControls","Resource":"arn:aws:s3:::app-*"}`,
			ownership: s3_constants.OwnershipObjectWriter, status: http.StatusOK},
		{name: "allowed on another bucket", statements: allowCreate + `,{"Effect":"Allow","Action":"s3:PutBucketOwnershipControls","Resource":"arn:aws:s3:::other"}`,
			ownership: s3_constants.OwnershipObjectWriter, status: http.StatusForbidden},
		{name: "explicit deny", statements: `{"Effect":"Allow","Action":"s3:*","Resource":"*"},{"Effect":"Deny","Action":"s3:PutBucketOwnershipControls","Resource":"*"}`,
			ownership: s3_constants.OwnershipBucketOwnerEnforced, status: http.StatusForbidden},
		{name: "scoped admin action", actions: []Action{"Admin:app-*"}, ownership: s3_constants.OwnershipObjectWriter, status: http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{}}
			s3a := newPutTestServer(t, startFakeFiler(t, f))
			s3a.iam = &IdentityAccessManagement{isAuthEnabled: true}
			s3a.bucketRegistry = NewBucketRegistry(s3a)
			identity := &Identity{Name: "app", Account: &AccountAdmin, Actions: tc.actions}
			if tc.statements != "" {
				require.NoError(t, s3a.iam.PutPolicy("app-policy", `{"Version":"2012-10-17","Statement":[`+tc.statements+`]}`))
				identity.PolicyNames = []string{"app-policy"}
			}
			r := newBucketRequest(http.MethodPut, bucket, "", "")
			if tc.ownership != "" {
				r.Header.Set(s3_constants.AmzObjectOwnership, tc.ownership)
			}
			require.Equal(t, s3err.ErrNone, s3a.iam.authorizeRequest(r, identity, s3_constants.ACTION_ADMIN))
			w := httptest.NewRecorder()
			s3a.PutBucketHandler(w, r.WithContext(recordIdentityInContext(r, identity)))
			require.Equal(t, tc.status, w.Code, "%s", w.Body)
			entry := f.entries["/buckets/"+bucket]
			require.Equal(t, tc.status == http.StatusOK, entry != nil)
			if entry != nil {
				require.Equal(t, tc.ownership, string(entry.Extended[s3_constants.ExtOwnershipKey]))
			}
		})
	}
}

// An ACL, Object Lock and tags need the permissions of PUT ?acl, ?object-lock,
// ?versioning and ?tagging besides s3:CreateBucket.
func TestPutBucketSettingsNeedTheirPermissions(t *testing.T) {
	const bucket = "app-uploads"
	allow := func(action string) string {
		return `{"Effect":"Allow","Action":"` + action + `","Resource":"arn:aws:s3:::app-*"}`
	}
	deny := func(action string) string {
		return `{"Effect":"Allow","Action":"s3:*","Resource":"*"},{"Effect":"Deny","Action":"` + action + `","Resource":"*"}`
	}
	create := allow("s3:CreateBucket")
	publicRead := map[string]string{s3_constants.AmzCannedAcl: "public-read"}
	grantRead := map[string]string{s3_constants.AmzAclRead: `uri="http://acs.amazonaws.com/groups/global/AllUsers"`}
	lock := map[string]string{s3_constants.AmzBucketObjectLockEnabled: "true"}
	tagged := `<CreateBucketConfiguration><Tags><Tag><Key>team</Key><Value>a</Value></Tag></Tags></CreateBucketConfiguration>`
	for _, tc := range []struct {
		name, statements, body string
		actions                []Action
		headers                map[string]string
		status                 int
	}{
		{name: "acl, create only", statements: create, headers: publicRead, status: http.StatusForbidden},
		{name: "grant header, create only", statements: create, headers: grantRead, status: http.StatusForbidden},
		{name: "private acl, create only", statements: create, headers: map[string]string{s3_constants.AmzCannedAcl: "private"}, status: http.StatusOK},
		{name: "acl, both allowed", statements: create + "," + allow("s3:PutBucketAcl"), headers: publicRead, status: http.StatusOK},
		{name: "acl, explicit deny", statements: deny("s3:PutBucketAcl"), headers: publicRead, status: http.StatusForbidden},
		{name: "no acl, explicit deny", statements: deny("s3:PutBucketAcl"), status: http.StatusOK},
		{name: "acl, scoped admin action", actions: []Action{"Admin:app-*"}, headers: publicRead, status: http.StatusOK},
		{name: "lock, create only", statements: create, headers: lock, status: http.StatusForbidden},
		{name: "lock not asked for, create only", statements: create, headers: map[string]string{s3_constants.AmzBucketObjectLockEnabled: "false"}, status: http.StatusOK},
		{name: "lock, no versioning", statements: create + "," + allow("s3:PutBucketObjectLockConfiguration"), headers: lock, status: http.StatusForbidden},
		{name: "lock, versioning only", statements: create + "," + allow("s3:PutBucketVersioning"), headers: lock, status: http.StatusForbidden},
		{name: "lock, all allowed", statements: create + "," + allow("s3:PutBucketObjectLockConfiguration") + "," + allow("s3:PutBucketVersioning"), headers: lock, status: http.StatusOK},
		{name: "lock, explicit deny", statements: deny("s3:PutBucketObjectLockConfiguration"), headers: lock, status: http.StatusForbidden},
		{name: "lock, scoped admin action", actions: []Action{"Admin:app-*"}, headers: lock, status: http.StatusOK},
		{name: "tags, create only", statements: create, body: tagged, status: http.StatusForbidden},
		{name: "no tags, create only", statements: create, body: `<CreateBucketConfiguration/>`, status: http.StatusOK},
		{name: "tags, both allowed", statements: create + "," + allow("s3:PutBucketTagging"), body: tagged, status: http.StatusOK},
		{name: "tags, explicit deny", statements: deny("s3:PutBucketTagging"), body: tagged, status: http.StatusForbidden},
		{name: "tags, scoped admin action", actions: []Action{"Admin:app-*"}, body: tagged, status: http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{}}
			s3a := newPutTestServer(t, startFakeFiler(t, f))
			s3a.iam = &IdentityAccessManagement{isAuthEnabled: true}
			s3a.bucketRegistry = NewBucketRegistry(s3a)
			s3a.iam.accounts = map[string]*Account{AccountAdmin.Id: &AccountAdmin}
			identity := &Identity{Name: "app", Account: &AccountAdmin, Actions: tc.actions}
			if tc.statements != "" {
				require.NoError(t, s3a.iam.PutPolicy("app-policy", `{"Version":"2012-10-17","Statement":[`+tc.statements+`]}`))
				identity.PolicyNames = []string{"app-policy"}
			}
			r := newBucketRequest(http.MethodPut, bucket, "", tc.body)
			for name, value := range tc.headers {
				r.Header.Set(name, value)
			}
			require.Equal(t, s3err.ErrNone, s3a.iam.authorizeRequest(r, identity, s3_constants.ACTION_ADMIN))
			w := httptest.NewRecorder()
			s3a.PutBucketHandler(w, r.WithContext(recordIdentityInContext(r, identity)))
			require.Equal(t, tc.status, w.Code, "%s", w.Body)
			require.Equal(t, tc.status == http.StatusOK, f.entries["/buckets/"+bucket] != nil)
		})
	}
}

// Policies decide on every x-amz-acl header and the bucket gets one ACL, so CreateBucket
// refuses a second header as the other operations do.
func TestPutBucketRefusesTwoCannedACLs(t *testing.T) {
	const bucket = "app-uploads"
	for _, tc := range []struct {
		acls   []string
		status int
	}{
		{[]string{"private"}, http.StatusOK},
		{[]string{"public-read", "private"}, http.StatusBadRequest},
		{[]string{"private", "public-read"}, http.StatusBadRequest},
		{[]string{"", "private"}, http.StatusBadRequest},
	} {
		t.Run(strings.Join(tc.acls, ","), func(t *testing.T) {
			f := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{}}
			s3a := newPutTestServer(t, startFakeFiler(t, f))
			s3a.iam = &IdentityAccessManagement{isAuthEnabled: true, accounts: map[string]*Account{AccountAdmin.Id: &AccountAdmin}}
			s3a.bucketRegistry = NewBucketRegistry(s3a)
			require.NoError(t, s3a.iam.PutPolicy("app-policy", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:CreateBucket","s3:PutBucketAcl"],
				"Resource":"arn:aws:s3:::app-*","Condition":{"StringEquals":{"s3:x-amz-acl":"private"}}}]}`))
			identity := &Identity{Name: "app", Account: &AccountAdmin, PolicyNames: []string{"app-policy"}}
			r := newBucketRequest(http.MethodPut, bucket, "", "")
			r.Header[s3_constants.AmzCannedAcl] = tc.acls
			require.Equal(t, s3err.ErrNone, s3a.iam.authorizeRequest(r, identity, s3_constants.ACTION_ADMIN))
			w := httptest.NewRecorder()
			s3a.PutBucketHandler(w, r.WithContext(recordIdentityInContext(r, identity)))
			require.Equal(t, tc.status, w.Code, "%s", w.Body)
			require.Equal(t, tc.status == http.StatusOK, f.entries["/buckets/"+bucket] != nil)
		})
	}
}

// The account of a session is not in the account directory. It may own a bucket
// with an ACL all the same, but no grant may name another unknown account.
func TestPutBucketACLOfASessionAccount(t *testing.T) {
	const bucket, account = "session-bucket", "arn:aws:sts::000000000000:federated-user/app"
	for _, tc := range []struct {
		name, header, value string
		status              int
		grantees            []string
	}{
		{name: "public-read", header: s3_constants.AmzCannedAcl, value: "public-read", status: http.StatusOK,
			grantees: []string{account, s3_constants.GranteeGroupAllUsers}},
		{name: "authenticated-read", header: s3_constants.AmzCannedAcl, value: "authenticated-read", status: http.StatusOK,
			grantees: []string{account, s3_constants.GranteeGroupAuthenticatedUsers}},
		{name: "own account", header: s3_constants.AmzAclFullControl, value: `id="` + account + `"`, status: http.StatusOK,
			grantees: []string{account}},
		{name: "unknown account", header: s3_constants.AmzAclRead, value: `id="` + account + `2"`, status: http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{}}
			s3a := newPutTestServer(t, startFakeFiler(t, f))
			s3a.iam = &IdentityAccessManagement{isAuthEnabled: true, accounts: map[string]*Account{AccountAdmin.Id: &AccountAdmin}}
			s3a.bucketRegistry = NewBucketRegistry(s3a)
			identity := &Identity{Name: "app", Account: &Account{Id: account}, Actions: []Action{"Admin:" + bucket}}
			r := newBucketRequest(http.MethodPut, bucket, "", "")
			r.Header.Set(tc.header, tc.value)
			require.Equal(t, s3err.ErrNone, s3a.iam.authorizeRequest(r, identity, s3_constants.ACTION_ADMIN))
			w := httptest.NewRecorder()
			s3a.PutBucketHandler(w, r.WithContext(recordIdentityInContext(r, identity)))
			require.Equal(t, tc.status, w.Code, "%s", w.Body)
			var grantees []string
			if entry := f.entries["/buckets/"+bucket]; entry != nil {
				for _, grant := range GetAcpGrants(entry.Extended) {
					grantees = append(grantees, aws.StringValue(grant.Grantee.ID)+aws.StringValue(grant.Grantee.URI))
				}
			}
			require.Equal(t, tc.grantees, grantees)
		})
	}
}

// Tags in the body of CreateBucket follow the rules of PUT ?tagging. Dropped, they
// would be missing without an error.
func TestPutBucketKeepsTheTags(t *testing.T) {
	const location = `<LocationConstraint>eu-west-1</LocationConstraint>`
	tag := func(key, value string) string {
		return `<Tag><Key>` + key + `</Key><Value>` + value + `</Value></Tag>`
	}
	var many string
	for i := range maxBucketTags + 1 {
		many += tag(fmt.Sprintf("key%d", i), "v")
	}
	configuration := func(content string) string {
		return `<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` + content + `</CreateBucketConfiguration>`
	}
	for _, tc := range []struct {
		name, body, code string
		tags             map[string]string
	}{
		{name: "no body"},
		{name: "a region", body: configuration(location)},
		{name: "no tag", body: configuration(location + `<Tags></Tags>`)},
		{name: "two tags", body: configuration(location + `<Tags>` + tag("team", "a b") + tag("env", "") + `</Tags>`), tags: map[string]string{"team": "a b", "env": ""}},
		{name: "a key twice", body: configuration(`<Tags>` + tag("team", "a") + tag("team", "b") + `</Tags>`), code: "InvalidTag"},
		{name: "an empty key", body: configuration(`<Tags>` + tag("", "a") + `</Tags>`), code: "InvalidTag"},
		{name: "a long value", body: configuration(`<Tags>` + tag("team", strings.Repeat("a", 257)) + `</Tags>`), code: "InvalidTag"},
		{name: "51 tags", body: configuration(`<Tags>` + many + `</Tags>`), code: "InvalidTag"},
		{name: "cut off", body: configuration(`<Tags>` + tag("team", "a") + `</Tags>`)[:120], code: "MalformedXML"},
		{name: "cut off after the end", body: configuration(`<Tags>`+tag("team", "a")+`</Tags>`) + `<`, code: "MalformedXML"},
		{name: "a second element", body: configuration(location) + configuration(`<Tags>`+tag("team", "a")+`</Tags>`), code: "MalformedXML"},
		{name: "a comment after the end", body: configuration(location) + "\n<!-- -->\n"},
		{name: "too long", body: configuration(strings.Repeat(" ", maxCreateBucketConfigurationSize)), code: "EntityTooLarge"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const bucket = "tagged-bucket"
			f := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{}}
			s3a := newPutTestServer(t, startFakeFiler(t, f))
			s3a.iam = &IdentityAccessManagement{}
			s3a.bucketRegistry = NewBucketRegistry(s3a)
			w := httptest.NewRecorder()
			s3a.PutBucketHandler(w, newBucketRequest(http.MethodPut, bucket, "", tc.body))
			if tc.code != "" {
				require.Equal(t, http.StatusBadRequest, w.Code, "%s", w.Body)
				require.Contains(t, w.Body.String(), "<Code>"+tc.code+"</Code>")
				require.Empty(t, f.entries)
				return
			}
			require.Equal(t, http.StatusOK, w.Code, "%s", w.Body)

			w = httptest.NewRecorder()
			s3a.GetBucketTaggingHandler(w, newBucketRequest(http.MethodGet, bucket, "tagging", ""))
			if len(tc.tags) == 0 {
				require.Contains(t, w.Body.String(), "NoSuchTagSet")
				return
			}
			var tagging Tagging
			require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &tagging), "%s", w.Body)
			require.Equal(t, tc.tags, tagging.ToTags())
		})
	}
}

// The checks before the creation look the name up. What they cached must not
// hide the new bucket until the metadata subscription catches up.
func TestNewBucketAnswersItsOwnershipAtOnce(t *testing.T) {
	const bucket = "new-bucket"
	f := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{}}
	s3a := newPutTestServer(t, startFakeFiler(t, f))
	s3a.iam = &IdentityAccessManagement{}
	s3a.bucketRegistry = NewBucketRegistry(s3a)
	r := newBucketRequest(http.MethodPut, bucket, "", "")
	r.Header.Set(s3_constants.AmzObjectOwnership, s3_constants.OwnershipObjectWriter)
	w := httptest.NewRecorder()
	s3a.PutBucketHandler(w, r)
	require.Equal(t, http.StatusOK, w.Code, "%s", w.Body)

	w = httptest.NewRecorder()
	s3a.GetBucketOwnershipControls(w, newBucketRequest(http.MethodGet, bucket, "ownershipControls", ""))
	require.Equal(t, http.StatusOK, w.Code, "%s", w.Body)
	require.Contains(t, w.Body.String(), s3_constants.OwnershipObjectWriter)
}

func TestPutBucketOwnershipControlsRejectsRuleWithoutObjectOwnership(t *testing.T) {
	ownerID := AccountAdmin.Id
	s3a := &S3ApiServer{
		bucketRegistry: NewBucketRegistry(nil),
	}
	s3a.bucketRegistry.setMetadataCache(&BucketMetaData{
		Name: "b",
		Owner: &s3.Owner{
			ID: &ownerID,
		},
	})
	body := `<OwnershipControls><Rule></Rule></OwnershipControls>`
	req := newBucketRequest(http.MethodPut, "b", "ownershipControls=", body)
	req.Header.Set(s3_constants.AmzAccountId, AccountAdmin.Id)
	rec := httptest.NewRecorder()

	s3a.PutBucketOwnershipControls(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d, body=%s", rec.Code, http.StatusBadRequest, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "InvalidRequest") {
		t.Fatalf("body missing InvalidRequest: %s", rec.Body.String())
	}
}

func TestGetBucketOwnershipControlsDefaultsToBucketOwnerEnforced(t *testing.T) {
	ownerID := AccountAdmin.Id
	s3a := newMiscTestServer(t, "b")
	s3a.bucketRegistry = NewBucketRegistry(nil)
	s3a.bucketRegistry.setMetadataCache(&BucketMetaData{
		Name:  "b",
		Owner: &s3.Owner{ID: &ownerID},
	})
	req := newBucketRequest(http.MethodGet, "b", "ownershipControls=", "")
	req.Header.Set(s3_constants.AmzAccountId, AccountAdmin.Id)
	req = req.WithContext(s3_constants.SetIdentityInContext(req.Context(), &Identity{
		Name:    "admin",
		Account: &AccountAdmin,
		Actions: []Action{s3_constants.ACTION_ADMIN},
	}))
	rec := httptest.NewRecorder()

	s3a.GetBucketOwnershipControls(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d, body=%s", rec.Code, http.StatusOK, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "<ObjectOwnership>"+s3_constants.OwnershipBucketOwnerEnforced+"</ObjectOwnership>") {
		t.Fatalf("body missing default ownership: %s", rec.Body.String())
	}
}

func TestGetBucketOwnershipControlsAfterDelete(t *testing.T) {
	ownerID := AccountAdmin.Id
	s3a := newMiscTestServer(t, "b")
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", OwnershipDeleted: true})
	s3a.bucketRegistry = NewBucketRegistry(nil)
	s3a.bucketRegistry.setMetadataCache(&BucketMetaData{
		Name:  "b",
		Owner: &s3.Owner{ID: &ownerID},
	})
	req := newBucketRequest(http.MethodGet, "b", "ownershipControls=", "")
	req.Header.Set(s3_constants.AmzAccountId, AccountAdmin.Id)
	req = req.WithContext(s3_constants.SetIdentityInContext(req.Context(), &Identity{
		Name:    "admin",
		Account: &AccountAdmin,
		Actions: []Action{s3_constants.ACTION_ADMIN},
	}))
	rec := httptest.NewRecorder()

	s3a.GetBucketOwnershipControls(rec, req)

	if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), "OwnershipControlsNotFoundError") {
		t.Fatalf("status = %d, body=%s, want 404 OwnershipControlsNotFoundError", rec.Code, rec.Body.String())
	}
}

func TestBucketConfigOwnershipDeletedRoundTrip(t *testing.T) {
	s3a := &S3ApiServer{}
	ext := map[string][]byte{s3_constants.ExtOwnershipKey: []byte(s3_constants.OwnershipObjectWriter)}

	deleted := &BucketConfig{OwnershipDeleted: true}
	if err := applyBucketConfigToExtended(deleted, ext); err != nil {
		t.Fatal(err)
	}
	if _, ok := ext[s3_constants.ExtOwnershipKey]; ok {
		t.Fatalf("ownership still stored after delete: %v", ext)
	}
	if got := s3a.newBucketConfigFromEntry("b", &filer_pb.Entry{Extended: ext}); !got.OwnershipDeleted || got.Ownership != "" {
		t.Fatalf("reloaded config = %+v, want deleted ownership", got)
	}

	put := &BucketConfig{Ownership: s3_constants.OwnershipBucketOwnerEnforced, OwnershipDeleted: true}
	if err := applyBucketConfigToExtended(put, ext); err != nil {
		t.Fatal(err)
	}
	if got := s3a.newBucketConfigFromEntry("b", &filer_pb.Entry{Extended: ext}); got.OwnershipDeleted || got.Ownership != s3_constants.OwnershipBucketOwnerEnforced {
		t.Fatalf("reloaded config = %+v, want stored BucketOwnerEnforced", got)
	}
}

func TestGetBucketAccelerateConfiguration(t *testing.T) {
	s3a := newMiscTestServer(t, "b")
	req := newBucketRequest(http.MethodGet, "b", "accelerate=", "")
	rec := httptest.NewRecorder()

	s3a.GetBucketAccelerateConfigurationHandler(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	body, err := io.ReadAll(rec.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	got := string(body)
	if !strings.Contains(got, "<AccelerateConfiguration") {
		t.Fatalf("missing root element: %s", got)
	}
	if !strings.Contains(got, "<Status>Suspended</Status>") {
		t.Fatalf("missing Suspended status: %s", got)
	}
	if !strings.Contains(got, `xmlns="http://s3.amazonaws.com/doc/2006-03-01/"`) {
		t.Fatalf("missing xmlns: %s", got)
	}
}

func TestGetBucketLogging(t *testing.T) {
	s3a := newMiscTestServer(t, "b")
	req := newBucketRequest(http.MethodGet, "b", "logging=", "")
	rec := httptest.NewRecorder()

	s3a.GetBucketLoggingHandler(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	got := rec.Body.String()
	if !strings.Contains(got, "<BucketLoggingStatus") {
		t.Fatalf("missing root element: %s", got)
	}
	if strings.Contains(got, "<LoggingEnabled") {
		t.Fatalf("unexpected LoggingEnabled element: %s", got)
	}
	if !strings.Contains(got, `xmlns="http://s3.amazonaws.com/doc/2006-03-01/"`) {
		t.Fatalf("missing xmlns: %s", got)
	}
}

func TestGetBucketLocationInvalidBucketName(t *testing.T) {
	// AWS answers 400 InvalidBucketName for a malformed bucket name rather than
	// the 404 NoSuchBucket an unknown-but-valid name gets.
	s3a := &S3ApiServer{}
	req := httptest.NewRequest(http.MethodGet, "/invalid%20bucket%20name?location=", nil)
	req = mux.SetURLVars(req, map[string]string{"bucket": "invalid bucket name"})
	rec := httptest.NewRecorder()

	s3a.GetBucketLocationHandler(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d, body=%s", rec.Code, http.StatusBadRequest, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "InvalidBucketName") {
		t.Fatalf("body = %s, want InvalidBucketName", rec.Body.String())
	}
}

func TestGetBucketLocationReturnsLocationConstraint(t *testing.T) {
	t.Cleanup(func() { s3err.SetRegion("") })
	for _, tc := range []struct{ region, want string }{
		{"", ""},
		{"us-east-1", ""},
		{"eu-west-1", "eu-west-1"},
	} {
		t.Run("region="+tc.region, func(t *testing.T) {
			s3err.SetRegion(tc.region)
			s3a := newMiscTestServer(t, "test-bucket")
			rec := httptest.NewRecorder()

			s3a.GetBucketLocationHandler(rec, newBucketRequest(http.MethodGet, "test-bucket", "location=", ""))

			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			var got struct {
				XMLName xml.Name
				Value   string `xml:",chardata"`
			}
			require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &got), rec.Body.String())
			require.Equal(t, xml.Name{Space: "http://s3.amazonaws.com/doc/2006-03-01/", Local: "LocationConstraint"}, got.XMLName, rec.Body.String())
			require.Equal(t, tc.want, got.Value)
		})
	}
}

func TestHandleAutoCreateBucketDisabled(t *testing.T) {
	s3a := &S3ApiServer{option: &S3ApiServerOption{}}
	req := newBucketRequest(http.MethodPut, "test-bucket", "", "")
	rec := httptest.NewRecorder()

	if s3a.handleAutoCreateBucket(rec, req, "test-bucket", "key", "PutObjectHandler") {
		t.Fatal("expected auto-create to be rejected")
	}
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusNotFound)
	}
	if !strings.Contains(rec.Body.String(), "NoSuchBucket") {
		t.Fatalf("body = %s, want NoSuchBucket", rec.Body.String())
	}
}

func TestHandleAutoCreateBucketNonAdmin(t *testing.T) {
	s3a := &S3ApiServer{option: &S3ApiServerOption{AutoCreateBucket: true}}
	req := newBucketRequest(http.MethodPut, "test-bucket", "", "")
	rec := httptest.NewRecorder()

	if s3a.handleAutoCreateBucket(rec, req, "test-bucket", "key", "PutObjectHandler") {
		t.Fatal("expected auto-create to be rejected")
	}
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusForbidden)
	}
}

// autoCreateBucketFiler records every entry a bucket auto-create writes.
type autoCreateBucketFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	created []*filer_pb.Entry
}

func (f *autoCreateBucketFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.created = append(f.created, req.Entry)
	return &filer_pb.CreateEntryResponse{}, nil
}

// A bucket-scoped admin grant ("Admin:prefix*") authorizes auto-create for the
// buckets it matches — the same rule explicit CreateBucket enforces — and no
// others.
func TestAutoCreateBucketScopedAdmin(t *testing.T) {
	cases := []struct {
		name    string
		actions []Action
		bucket  string
		allowed bool
	}{
		{"global admin", []Action{"Admin"}, "app-uploads", true},
		{"matching prefix", []Action{"Admin:app-*"}, "app-uploads", true},
		{"exact bucket", []Action{"Admin:app-uploads"}, "app-uploads", true},
		{"non-matching prefix", []Action{"Admin:app-*"}, "other-bucket", false},
		{"write-scoped grant is not admin", []Action{"Write:app-*"}, "app-uploads", false},
		{"unscoped write", []Action{"Write"}, "app-uploads", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			filer := &autoCreateBucketFiler{}
			s3a := newHeadBucketTestServer(t, filer)
			s3a.option.AutoCreateBucket = true
			req := newBucketRequest(http.MethodPut, tc.bucket, "", "")
			req = req.WithContext(recordIdentityInContext(req, &Identity{
				Name:    "app",
				Actions: tc.actions,
			}))
			rec := httptest.NewRecorder()

			if got := s3a.handleAutoCreateBucket(rec, req, tc.bucket, "key", "PutObjectHandler"); got != tc.allowed {
				t.Fatalf("handleAutoCreateBucket = %v, want %v (status %d, body %s)", got, tc.allowed, rec.Code, rec.Body.String())
			}
			if !tc.allowed {
				if rec.Code != http.StatusForbidden {
					t.Fatalf("status = %d, want %d", rec.Code, http.StatusForbidden)
				}
				return
			}
			require.NotEmpty(t, filer.created)
			require.Equal(t, tc.bucket, filer.created[0].Name)
			require.Equal(t, []byte("app"), filer.created[0].Extended[s3_constants.AmzIdentityId])
		})
	}
}

// An attached IAM policy governs auto-create the same way it governs explicit
// CreateBucket: a Deny on s3:CreateBucket blocks creation even when a scoped
// Admin grant matches, an Allow for it succeeds, and a policy that says
// nothing about it leaves only the bare-Admin floor (scoped grants are not
// consulted once policies attach).
func TestAutoCreateBucketAttachedPolicy(t *testing.T) {
	const bucket = "app-uploads"
	arn := fmt.Sprintf("arn:aws:s3:::%s", bucket)
	cases := []struct {
		name    string
		actions []Action
		policy  string
		allowed bool
	}{
		{
			name:    "deny beats scoped admin",
			actions: []Action{"Admin:app-*"},
			policy: fmt.Sprintf(`{"Version":"2012-10-17","Statement":[`+
				`{"Effect":"Allow","Action":"s3:PutObject","Resource":"%s/*"},`+
				`{"Effect":"Deny","Action":"s3:CreateBucket","Resource":"%s"}]}`, arn, arn),
			allowed: false,
		},
		{
			name:    "allow without scoped grant",
			actions: []Action{"Write:app-*"},
			policy: fmt.Sprintf(`{"Version":"2012-10-17","Statement":[`+
				`{"Effect":"Allow","Action":"s3:CreateBucket","Resource":"%s"}]}`, arn),
			allowed: true,
		},
		{
			name:    "scoped admin with unrelated policy is denied",
			actions: []Action{"Admin:app-*"},
			policy: fmt.Sprintf(`{"Version":"2012-10-17","Statement":[`+
				`{"Effect":"Allow","Action":"s3:PutObject","Resource":"%s/*"}]}`, arn),
			allowed: false,
		},
		{
			name:    "bare admin survives unrelated policy",
			actions: []Action{"Admin"},
			policy: fmt.Sprintf(`{"Version":"2012-10-17","Statement":[`+
				`{"Effect":"Allow","Action":"s3:PutObject","Resource":"%s/*"}]}`, arn),
			allowed: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			filer := &autoCreateBucketFiler{}
			s3a := newHeadBucketTestServer(t, filer)
			s3a.option.AutoCreateBucket = true
			s3a.iam = &IdentityAccessManagement{}
			require.NoError(t, s3a.iam.PutPolicy("auto-create-test", tc.policy))
			req := newBucketRequest(http.MethodPut, bucket, "", "")
			req = req.WithContext(recordIdentityInContext(req, &Identity{
				Name:        "app",
				Actions:     tc.actions,
				PolicyNames: []string{"auto-create-test"},
			}))
			rec := httptest.NewRecorder()

			if got := s3a.handleAutoCreateBucket(rec, req, bucket, "key", "PutObjectHandler"); got != tc.allowed {
				t.Fatalf("handleAutoCreateBucket = %v, want %v (status %d, body %s)", got, tc.allowed, rec.Code, rec.Body.String())
			}
			if !tc.allowed {
				if rec.Code != http.StatusForbidden {
					t.Fatalf("status = %d, want %d", rec.Code, http.StatusForbidden)
				}
				require.Empty(t, filer.created)
				return
			}
			require.NotEmpty(t, filer.created)
			require.Equal(t, bucket, filer.created[0].Name)
		})
	}
}

// An identity authenticated outside the middleware (IAM integration, policy
// signature) records no request-context identity and no internal account
// header; the verified identity still supplies the bucket owner.
func TestSetBucketOwnerVerifiedIdentityFallback(t *testing.T) {
	s3a := newHeadBucketTestServer(t, &autoCreateBucketFiler{})
	req := newBucketRequest(http.MethodPut, "app-uploads", "", "")
	entry := &filer_pb.Entry{}

	s3a.setBucketOwner(req, &Identity{Name: "app", Account: &Account{Id: "acct-app"}})(entry)

	require.Equal(t, []byte("app"), entry.Extended[s3_constants.AmzIdentityId])
	require.Equal(t, []byte("acct-app"), entry.Extended[s3_constants.ExtAmzOwnerKey])
}

func TestUploadMissingBucketAutoCreateDisabled(t *testing.T) {
	cases := []struct {
		name    string
		method  string
		object  string
		handler func(*S3ApiServer, http.ResponseWriter, *http.Request)
	}{
		{"put object", http.MethodPut, "/key", (*S3ApiServer).PutObjectHandler},
		{"put directory marker", http.MethodPut, "/dir/", (*S3ApiServer).PutObjectHandler},
		{"new multipart upload", http.MethodPost, "/key", (*S3ApiServer).NewMultipartUploadHandler},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s3a := &S3ApiServer{
				option:            &S3ApiServerOption{},
				iam:               &IdentityAccessManagement{},
				bucketConfigCache: NewBucketConfigCache(time.Minute),
			}
			s3a.bucketConfigCache.SetNegativeCache("missing")
			req := httptest.NewRequest(tc.method, "/missing"+tc.object, strings.NewReader(""))
			req = mux.SetURLVars(req, map[string]string{"bucket": "missing", "object": tc.object})
			rec := httptest.NewRecorder()

			tc.handler(s3a, rec, req)

			if rec.Code != http.StatusNotFound {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusNotFound)
			}
			if !strings.Contains(rec.Body.String(), "NoSuchBucket") {
				t.Fatalf("body = %s, want NoSuchBucket", rec.Body.String())
			}
		})
	}
}

func TestAuthWithPublicReadHonorsPolicyDeny(t *testing.T) {
	const bucket = "public-deny"
	s3a := newMiscTestServer(t, bucket)
	s3a.bucketConfigCache.Set(bucket, &BucketConfig{Name: bucket, IsPublicRead: true})
	s3a.policyEngine = NewBucketPolicyEngine()

	called := false
	handler := s3a.AuthWithPublicRead(func(w http.ResponseWriter, r *http.Request) { called = true }, s3_constants.ACTION_LIST)
	serve := func() *httptest.ResponseRecorder {
		called = false
		rr := httptest.NewRecorder()
		handler(rr, newBucketRequest(http.MethodGet, bucket, "list-type=2", ""))
		return rr
	}
	setPolicy := func(statements ...string) {
		doc := `{"Version":"2012-10-17","Statement":[` + strings.Join(statements, ",") + `]}`
		require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy(bucket, doc))
	}
	arn := fmt.Sprintf("arn:aws:s3:::%s", bucket)
	denyList := fmt.Sprintf(`{"Effect":"Deny","Principal":"*","Action":"s3:ListBucket","Resource":"%s"}`, arn)
	denyGet := fmt.Sprintf(`{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"%s/*"}`, arn)
	allowList := fmt.Sprintf(`{"Effect":"Allow","Principal":"*","Action":"s3:ListBucket","Resource":"%s"}`, arn)

	setPolicy(denyList)
	rr := serve()
	require.False(t, called, "anonymous ListObjectsV2 reached the handler despite an explicit ListBucket Deny")
	require.Equal(t, http.StatusForbidden, rr.Code)

	setPolicy(denyGet)
	rr = serve()
	require.True(t, called, "an unrelated Deny must not block the ACL public-read grant")

	setPolicy(denyList, allowList)
	rr = serve()
	require.False(t, called, "explicit Deny must beat a matching Allow")

	setPolicy(allowList)
	rr = serve()
	require.True(t, called, "explicit Allow must still permit anonymous listing")

	// Object requests defer to the handler's phase-2 recheck, which evaluates
	// tag conditions against the fetched entry — a tag-conditional Deny must
	// not terminate them here on a missing value.
	tagDeny := fmt.Sprintf(`{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"%s/*","Condition":{"StringNotEquals":{"s3:ExistingObjectTag/classification":"public"}}}`, arn)
	setPolicy(tagDeny)
	called = false
	rr = httptest.NewRecorder()
	objectReq := newBucketRequest(http.MethodGet, bucket, "", "")
	objectReq = mux.SetURLVars(objectReq, map[string]string{"bucket": bucket, "object": "secret/x"})
	s3a.AuthWithPublicRead(func(w http.ResponseWriter, r *http.Request) { called = true }, s3_constants.ACTION_READ)(rr, objectReq)
	require.True(t, called, "anonymous object request on a public bucket must reach the handler's tag-aware recheck")
}

// With auth off the request has no account, so the canned ACL's owner grant
// named an empty account and PutBucketAcl answered InvalidRequest.
func TestPutBucketAclWithoutAuth(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "")
	const bucket = "acl-bucket"
	filer := &fakeLookupFiler{entry: &filer_pb.Entry{Name: bucket, IsDirectory: true}}
	s3a := newHeadBucketTestServer(t, filer)
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set(bucket, &BucketConfig{Name: bucket})
	s3a.iam = NewIdentityAccessManagementWithStore(s3a.option, nil, "memory")
	t.Cleanup(s3a.iam.Shutdown)
	require.False(t, s3a.iam.isEnabled())

	req := httptest.NewRequest(http.MethodPut, "http://s3/"+bucket+"?acl", http.NoBody)
	req = mux.SetURLVars(req, map[string]string{"bucket": bucket})
	req.Header.Set(s3_constants.AmzCannedAcl, "public-read")
	rr := httptest.NewRecorder()
	s3a.iam.Auth(s3a.PutBucketAclHandler, s3_constants.ACTION_WRITE_ACP)(rr, req)
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())

	require.NotNil(t, filer.updated)
	var grants []*s3.Grant
	require.NoError(t, json.Unmarshal(filer.updated.Extended[s3_constants.ExtAmzAclKey], &grants))
	require.Len(t, grants, 2)
	require.Equal(t, s3_constants.AccountAdminId, aws.StringValue(grants[0].Grantee.ID))
	require.Equal(t, s3_constants.GranteeGroupAllUsers, aws.StringValue(grants[1].Grantee.URI))
	require.Equal(t, s3_constants.AccountAdminId, string(filer.updated.Extended[s3_constants.ExtAmzOwnerKey]))
}

// GetBucketAcl reports the admin account for an ownerless bucket without
// auth, so an XML ACL written back with that owner must validate.
func TestPutBucketAclXmlWithoutAuth(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "")
	const bucket = "acl-xml-bucket"
	filer := &fakeLookupFiler{entry: &filer_pb.Entry{Name: bucket, IsDirectory: true}}
	s3a := newHeadBucketTestServer(t, filer)
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set(bucket, &BucketConfig{Name: bucket})
	s3a.iam = NewIdentityAccessManagementWithStore(s3a.option, nil, "memory")
	t.Cleanup(s3a.iam.Shutdown)

	body := `<AccessControlPolicy xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Owner><ID>admin</ID></Owner><AccessControlList>` +
		`<Grant><Grantee xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="CanonicalUser"><ID>admin</ID></Grantee><Permission>FULL_CONTROL</Permission></Grant>` +
		`</AccessControlList></AccessControlPolicy>`
	req := httptest.NewRequest(http.MethodPut, "http://s3/"+bucket+"?acl", strings.NewReader(body))
	req = mux.SetURLVars(req, map[string]string{"bucket": bucket})
	rr := httptest.NewRecorder()
	s3a.iam.Auth(s3a.PutBucketAclHandler, s3_constants.ACTION_WRITE_ACP)(rr, req)
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
}

// An ownerless bucket created before the admin fallback stored an anonymous
// full-control grantee; GetBucketAcl reports it verbatim so a GET-to-PUT
// round trip keeps the stored grant. A client-supplied account header with
// auth off cannot claim ownership either.
func TestGetBucketAclReportsAnonymousGrantVerbatim(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "")
	const bucket = "acl-legacy-bucket"
	filer := &fakeLookupFiler{entry: &filer_pb.Entry{Name: bucket, IsDirectory: true}}
	s3a := newHeadBucketTestServer(t, filer)
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.iam = NewIdentityAccessManagementWithStore(s3a.option, nil, "memory")
	t.Cleanup(s3a.iam.Shutdown)
	require.False(t, s3a.iam.isEnabled())

	fullControl := s3_constants.PermissionFullControl
	grants := []*s3.Grant{{
		Grantee: &s3.Grantee{
			Type: aws.String("CanonicalUser"),
			ID:   aws.String(s3_constants.AccountAnonymousId),
		},
		Permission: &fullControl,
	}}
	raw, err := json.Marshal(grants)
	require.NoError(t, err)
	s3a.bucketConfigCache.Set(bucket, &BucketConfig{Name: bucket, ACL: raw})

	req := httptest.NewRequest(http.MethodGet, "http://s3/"+bucket+"?acl", http.NoBody)
	req = mux.SetURLVars(req, map[string]string{"bucket": bucket})
	req.Header.Set(s3_constants.AmzAccountId, "spoofed-owner")
	rr := httptest.NewRecorder()
	s3a.iam.Auth(s3a.GetBucketAclHandler, s3_constants.ACTION_READ_ACP)(rr, req)
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	require.Contains(t, rr.Body.String(), "<ID>"+s3_constants.AccountAdminId+"</ID>")
	require.NotContains(t, rr.Body.String(), "spoofed-owner")
	require.Contains(t, rr.Body.String(), s3_constants.AccountAnonymousId)
}

// A bucket with a recorded owner keeps it through an ACL update: the stored
// owner and the full-control grantee stay the same account, whether the
// request carries an account or none.
func TestPutBucketAclKeepsOwner(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "")
	const bucket = "acl-owned-bucket"
	for _, account := range []string{"", "admin"} {
		filer := &fakeLookupFiler{entry: &filer_pb.Entry{
			Name:        bucket,
			IsDirectory: true,
			Extended:    map[string][]byte{s3_constants.ExtAmzOwnerKey: []byte("team-a")},
		}}
		s3a := newHeadBucketTestServer(t, filer)
		s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
		s3a.iam = NewIdentityAccessManagementWithStore(s3a.option, nil, "memory")

		req := httptest.NewRequest(http.MethodPut, "http://s3/"+bucket+"?acl", http.NoBody)
		req = mux.SetURLVars(req, map[string]string{"bucket": bucket})
		req.Header.Set(s3_constants.AmzCannedAcl, "private")
		if account != "" {
			req.Header.Set(s3_constants.AmzAccountId, account)
		}
		rr := httptest.NewRecorder()
		s3a.iam.Auth(s3a.PutBucketAclHandler, s3_constants.ACTION_WRITE_ACP)(rr, req)
		require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
		s3a.iam.Shutdown()

		require.NotNil(t, filer.updated)
		require.Equal(t, "team-a", string(filer.updated.Extended[s3_constants.ExtAmzOwnerKey]))
		var grants []*s3.Grant
		require.NoError(t, json.Unmarshal(filer.updated.Extended[s3_constants.ExtAmzAclKey], &grants))
		require.Equal(t, "team-a", aws.StringValue(grants[0].Grantee.ID))
	}
}

func TestPutBucketAccelerateConfiguration(t *testing.T) {
	cases := []struct {
		name string
		body string
		want int
	}{
		{"suspended", `<AccelerateConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Suspended</Status></AccelerateConfiguration>`, http.StatusOK},
		{"enabled", `<AccelerateConfiguration><Status>Enabled</Status></AccelerateConfiguration>`, http.StatusNotImplemented},
		{"invalid status", `<AccelerateConfiguration><Status>On</Status></AccelerateConfiguration>`, http.StatusBadRequest},
		{"malformed", `<AccelerateConfiguration>`, http.StatusBadRequest},
		{"wrong root", `<NotAConfiguration><Status>Suspended</Status></NotAConfiguration>`, http.StatusBadRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s3a := newMiscTestServer(t, "b")
			rec := httptest.NewRecorder()
			s3a.PutBucketAccelerateConfigurationHandler(rec, newBucketRequest(http.MethodPut, "b", "accelerate=", tc.body))
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d, body=%s", rec.Code, tc.want, rec.Body.String())
			}
		})
	}
}
