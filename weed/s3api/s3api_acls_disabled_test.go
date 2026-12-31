package s3api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

const publicReadACL = `[{"Grantee":{"ID":"admin","Type":"CanonicalUser"},"Permission":"FULL_CONTROL"},{"Grantee":{"Type":"Group","URI":"http://acs.amazonaws.com/groups/global/AllUsers"},"Permission":"READ"}]`

// BucketOwnerEnforced disables the ACLs of a bucket and of its objects. If the ACL of the
// bucket still counted, everyone could read an object that only its own ACL keeps private.
func TestBucketOwnerEnforcedDisablesACLs(t *testing.T) {
	filer := newStampingFiler(t)
	object := func(name, acl string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{Mtime: 1, FileSize: 1}, Content: []byte("x"),
			Extended: map[string][]byte{s3_constants.ExtAmzOwnerKey: []byte("admin"), s3_constants.ExtAmzAclKey: []byte(acl)}}
	}
	for _, bucket := range []string{"b", "old"} {
		filer.entries["/buckets/"+bucket] = &filer_pb.Entry{Name: bucket, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{},
			Extended: map[string][]byte{s3_constants.ExtAmzOwnerKey: []byte("admin"), s3_constants.ExtOwnershipKey: []byte(s3_constants.OwnershipObjectWriter), s3_constants.ExtAmzAclKey: []byte(publicReadACL)}}
		filer.entries["/buckets/"+bucket+"/public"] = object("public", publicReadACL)
		filer.entries["/buckets/"+bucket+"/private"] = object("private", `[{"Grantee":{"ID":"admin","Type":"CanonicalUser"},"Permission":"FULL_CONTROL"}]`)
	}
	filer.entries["/buckets/old/foreign"] = object("foreign", `[{"Grantee":{"ID":"uploader","Type":"CanonicalUser"},"Permission":"FULL_CONTROL"}]`)
	filer.entries["/buckets/old/foreign"].Extended[s3_constants.ExtAmzOwnerKey] = []byte("uploader")
	// An earlier version let both be set.
	filer.entries["/buckets/old"].Extended[s3_constants.ExtOwnershipKey] = []byte(s3_constants.OwnershipBucketOwnerEnforced)
	// That ACLs are disabled is the answer to a public one here, too.
	filer.entries["/buckets/old"].Extended[s3_constants.ExtPublicAccessBlockKey] = []byte(`<PublicAccessBlockConfiguration><BlockPublicAcls>true</BlockPublicAcls></PublicAccessBlockConfiguration>`)

	s3a := newPutTestServer(t, startFakeFiler(t, filer))
	s3a.bucketConfigCache.Remove("b")
	s3a.iam = &IdentityAccessManagement{isAuthEnabled: true}
	s3a.policyEngine = NewBucketPolicyEngine()
	s3a.iam.policyEngine = s3a.policyEngine
	s3a.bucketRegistry = NewBucketRegistry(s3a)
	admin := &Identity{Name: "admin", Account: &AccountAdmin, Actions: []Action{s3_constants.ACTION_ADMIN}}

	send := func(handler http.HandlerFunc, method, bucket, object, query, body string, headers ...string) (int, string) {
		r := httptest.NewRequest(method, "/"+bucket+"/"+object+"?"+query, strings.NewReader(body))
		if body == "" {
			r.Body = http.NoBody
		}
		r = mux.SetURLVars(r, map[string]string{"bucket": bucket, "object": object})
		r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), admin))
		r.Header.Set(s3_constants.AmzAccountId, AccountAdmin.Id)
		for i := 0; i < len(headers); i += 2 {
			r.Header.Set(headers[i], headers[i+1])
		}
		w := httptest.NewRecorder()
		handler(w, r)
		return w.Code, w.Body.String()
	}
	anonymous := func(bucket, object string) int {
		r := mux.SetURLVars(httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+object, nil), map[string]string{"bucket": bucket, "object": object})
		w := httptest.NewRecorder()
		s3a.AuthWithPublicRead(s3a.GetObjectHandler, s3_constants.ACTION_READ)(w, r)
		return w.Code
	}
	setOwnership := func(ownership string) (int, string) {
		return send(s3a.PutBucketOwnershipControls, http.MethodPut, "b", "", "ownershipControls",
			`<OwnershipControls><Rule><ObjectOwnership>`+ownership+`</ObjectOwnership></Rule></OwnershipControls>`)
	}

	assert.Equal(t, http.StatusOK, anonymous("b", "public"))
	assert.Equal(t, http.StatusForbidden, anonymous("b", "private"))

	// Not as long as the ACL of the bucket gives others access.
	code, answer := setOwnership(s3_constants.OwnershipBucketOwnerEnforced)
	assert.Equal(t, http.StatusBadRequest, code)
	assert.Contains(t, answer, "InvalidBucketAclWithObjectOwnership")
	assert.Equal(t, http.StatusForbidden, anonymous("b", "private"))

	code, answer = send(s3a.PutBucketAclHandler, http.MethodPut, "b", "", "acl", "", s3_constants.AmzCannedAcl, "private")
	require.Equal(t, http.StatusOK, code, answer)
	code, answer = setOwnership(s3_constants.OwnershipBucketOwnerEnforced)
	require.Equal(t, http.StatusOK, code, answer)

	for _, bucket := range []string{"b", "old"} {
		assert.False(t, s3a.isBucketPublicRead(bucket), bucket)
		for _, object := range []string{"public", "private"} {
			assert.Equal(t, http.StatusForbidden, anonymous(bucket, object), "%s/%s", bucket, object)
			_, acl := send(s3a.GetObjectAclHandler, http.MethodGet, bucket, object, "acl", "")
			assert.NotContains(t, acl, "AllUsers", "%s/%s", bucket, object)
			assert.Contains(t, acl, "FULL_CONTROL", "%s/%s", bucket, object)
		}
		_, acl := send(s3a.GetBucketAclHandler, http.MethodGet, bucket, "", "acl", "")
		assert.NotContains(t, acl, "AllUsers", bucket)
		assert.Contains(t, acl, "FULL_CONTROL", bucket)
		for _, canned := range []string{"private", "public-read"} {
			code, answer = send(s3a.PutBucketAclHandler, http.MethodPut, bucket, "", "acl", "", s3_constants.AmzCannedAcl, canned)
			assert.Equal(t, http.StatusBadRequest, code, "%s %s", bucket, canned)
			assert.Contains(t, answer, "AccessControlListNotSupported", "%s %s", bucket, canned)
			code, answer = send(s3a.PutObjectAclHandler, http.MethodPut, bucket, "private", "acl", "", s3_constants.AmzCannedAcl, canned)
			assert.Equal(t, http.StatusBadRequest, code, "%s %s", bucket, canned)
			assert.Contains(t, answer, "AccessControlListNotSupported", "%s %s", bucket, canned)
		}
	}

	// The ACL that is reported for an object of another account, sent back.
	_, acl := send(s3a.GetObjectAclHandler, http.MethodGet, "old", "foreign", "acl", "")
	assert.NotContains(t, acl, "uploader")
	code, answer = send(s3a.PutObjectAclHandler, http.MethodPut, "old", "foreign", "acl", acl)
	assert.Equal(t, http.StatusBadRequest, code)
	assert.Contains(t, answer, "AccessControlListNotSupported")

	// The ACLs of the objects are still there.
	code, answer = setOwnership(s3_constants.OwnershipObjectWriter)
	require.Equal(t, http.StatusOK, code, answer)
	assert.Equal(t, http.StatusOK, anonymous("b", "public"))
	assert.Equal(t, http.StatusForbidden, anonymous("b", "private"))
}

// changingFiler lets another request change a bucket between the lookup and the write of
// the one under test.
type changingFiler struct {
	*stampingFiler
	change func()
}

func (f *changingFiler) UpdateEntry(ctx context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	if change := f.change; change != nil {
		f.change = nil
		change()
	}
	return f.stampingFiler.UpdateEntry(ctx, req)
}

// Of two requests at the same time, of which one gives everyone access through the ACL of
// the bucket and the other one disables ACLs, the later one is refused.
func TestBucketACLAndOwnershipDecideOnWhatIsStored(t *testing.T) {
	for _, enforceLast := range []bool{true, false} {
		filer := &changingFiler{stampingFiler: newStampingFiler(t)}
		bucket := filer.entries["/buckets/b"]
		bucket.Extended = map[string][]byte{s3_constants.ExtAmzOwnerKey: []byte("admin"), s3_constants.ExtOwnershipKey: []byte(s3_constants.OwnershipObjectWriter)}
		s3a := newPutTestServer(t, startFakeFiler(t, filer))
		s3a.iam = &IdentityAccessManagement{}
		disable := func() s3err.ErrorCode {
			return s3a.setBucketOwnership(t.Context(), "b", s3_constants.OwnershipBucketOwnerEnforced)
		}
		publish := func() s3err.ErrorCode {
			return s3a.updateBucketACLSettings(t.Context(), "b", func(config *BucketConfig) s3err.ErrorCode {
				if config.aclsDisabled() {
					return s3err.ErrAccessControlListNotSupported
				}
				config.ACL = []byte(publicReadACL)
				return s3err.ErrNone
			})
		}
		first, last, want := disable, publish, s3err.ErrAccessControlListNotSupported
		if enforceLast {
			first, last, want = publish, disable, s3err.ErrInvalidBucketAclWithObjectOwnership
		}
		filer.change = func() { assert.Equal(t, s3err.ErrNone, first()) }
		assert.Equal(t, want, last(), "BucketOwnerEnforced last: %t", enforceLast)
	}
}

func TestGrantsOthers(t *testing.T) {
	grant := func(id, uri string) *s3.Grant {
		grantee := &s3.Grantee{Type: aws.String(s3_constants.GrantTypeCanonicalUser)}
		if id != "" {
			grantee.ID = &id
		}
		if uri != "" {
			grantee.Type, grantee.URI = aws.String(s3_constants.GrantTypeGroup), &uri
		}
		return &s3.Grant{Grantee: grantee, Permission: aws.String(s3_constants.PermissionRead)}
	}
	for name, tc := range map[string]struct {
		grants []*s3.Grant
		want   bool
	}{
		"none":            {nil, false},
		"owner":           {[]*s3.Grant{grant("owner", ""), grant("owner", "")}, false},
		"another account": {[]*s3.Grant{grant("owner", ""), grant("alice", "")}, true},
		"a group":         {[]*s3.Grant{grant("owner", ""), grant("", s3_constants.GranteeGroupAllUsers)}, true},
		"a group beside the id of the owner": {[]*s3.Grant{{Permission: aws.String(s3_constants.PermissionRead), Grantee: &s3.Grantee{
			Type: aws.String(s3_constants.GrantTypeGroup), ID: aws.String("owner"), URI: aws.String(s3_constants.GranteeGroupAllUsers)}}}, true},
		"no permission": {[]*s3.Grant{{Grantee: grant("alice", "").Grantee}}, false},
		"no grantee":    {[]*s3.Grant{nil, {}}, false},
	} {
		assert.Equal(t, tc.want, grantsOthers(tc.grants, "owner"), name)
	}
	var stored []*s3.Grant
	require.NoError(t, json.Unmarshal([]byte(publicReadACL), &stored))
	assert.True(t, grantsOthers(stored, "admin"))
}
