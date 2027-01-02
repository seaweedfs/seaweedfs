package s3api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// A rename is decided on the object that it writes, as a PUT of that object is.
func TestRenameIsDecidedOnTheObjectItMoves(t *testing.T) {
	storedACL := func(canned string, grants ...*s3.Grant) map[string][]byte {
		if canned != "" {
			_, grants, _ = ParseCannedAclHeader("", "admin", "writer", canned, false)
		}
		acl, err := json.Marshal(grants)
		require.NoError(t, err)
		return map[string][]byte{s3_constants.ExtAmzOwnerKey: []byte("writer"), s3_constants.ExtAmzAclKey: acl}
	}
	sharedWith := func(id string) *s3.Grant {
		return &s3.Grant{
			Grantee:    &s3.Grantee{ID: &id, Type: aws.String(s3_constants.GrantTypeCanonicalUser)},
			Permission: aws.String(s3_constants.PermissionRead),
		}
	}
	kmsKey, err := SerializeSSEKMSMetadata(&SSEKMSKey{KeyID: "key-1", EncryptedDataKey: []byte("data"), IV: make([]byte, 16)})
	require.NoError(t, err)
	kmsEntry := map[string][]byte{s3_constants.AmzServerSideEncryption: []byte("aws:kms")}

	for name, tt := range map[string]struct {
		action, condition string
		extended          map[string][]byte
		chunks            []*filer_pb.FileChunk
		header            map[string]string
		authOff           bool
		want              int
	}{
		"public, public-read denied":       {"s3:PutObject", `{"StringEquals":{"s3:x-amz-acl":"public-read"}}`, storedACL("public-read"), nil, nil, false, 403},
		"public, auth off":                 {"s3:PutObject", `{"StringEquals":{"s3:x-amz-acl":"public-read"}}`, storedACL("public-read"), nil, nil, true, 403},
		"public, ACLs denied":              {"s3:PutObjectAcl", `{}`, storedACL("public-read"), nil, nil, false, 403},
		"public, ACL in the request":       {"s3:PutObject", `{"StringEquals":{"s3:x-amz-acl":"public-read"}}`, storedACL("public-read"), nil, map[string]string{"X-Amz-Acl": "private"}, false, 403},
		"public, other ACL denied":         {"s3:PutObject", `{"StringEquals":{"s3:x-amz-acl":"public-read-write"}}`, storedACL("public-read"), nil, nil, false, 200},
		"private, ACLs denied":             {"s3:PutObjectAcl", `{}`, storedACL("private"), nil, nil, false, 200},
		"no ACL, ACLs denied":              {"s3:PutObjectAcl", `{}`, nil, nil, nil, false, 200},
		"shared, grants denied":            {"s3:PutObject", `{"Null":{"s3:x-amz-grant-read":"false"}}`, storedACL("", sharedWith("writer"), sharedWith("other")), nil, nil, false, 403},
		"shared, that grantee denied":      {"s3:PutObject", `{"StringEquals":{"s3:x-amz-grant-read":"id=\"other\""}}`, storedACL("", sharedWith("other")), nil, nil, false, 403},
		"own grant only, grants denied":    {"s3:PutObject", `{"Null":{"s3:x-amz-grant-read":"false"}}`, storedACL("", sharedWith("writer")), nil, nil, false, 200},
		"KMS, KMS denied":                  {"s3:PutObject", `{"StringEquals":{"s3:x-amz-server-side-encryption":"aws:kms"}}`, kmsEntry, nil, nil, false, 403},
		"KMS, encryption required":         {"s3:PutObject", `{"Null":{"s3:x-amz-server-side-encryption":"true"}}`, kmsEntry, nil, nil, false, 200},
		"KMS parts, key denied":            {"s3:PutObject", `{"StringEquals":{"s3:x-amz-server-side-encryption-aws-kms-key-id":"key-1"}}`, kmsEntry, []*filer_pb.FileChunk{{Size: 1, SseType: filer_pb.SSEType_SSE_KMS, SseMetadata: kmsKey}}, nil, false, 403},
		"SSE-C, customer keys denied":      {"s3:PutObject", `{"Null":{"s3:x-amz-server-side-encryption-customer-algorithm":"false"}}`, map[string][]byte{s3_constants.AmzServerSideEncryptionCustomerAlgorithm: []byte("AES256")}, nil, nil, false, 403},
		"plain, encryption required":       {"s3:PutObject", `{"Null":{"s3:x-amz-server-side-encryption":"true"}}`, nil, nil, nil, false, 403},
		"plain, encryption in the request": {"s3:PutObject", `{"Null":{"s3:x-amz-server-side-encryption":"true"}}`, nil, nil, map[string]string{"X-Amz-Server-Side-Encryption": "AES256"}, false, 403},
		"storage class denied":             {"s3:PutObject", `{"StringEquals":{"s3:x-amz-storage-class":"GLACIER"}}`, map[string][]byte{s3_constants.AmzStorageClass: []byte("GLACIER")}, nil, nil, false, 403},
		"storage class denied, auth off":   {"s3:PutObject", `{"StringEquals":{"s3:x-amz-storage-class":"GLACIER"}}`, map[string][]byte{s3_constants.AmzStorageClass: []byte("GLACIER")}, nil, nil, true, 403},
		"KMS denied, auth off":             {"s3:PutObject", `{"StringEquals":{"s3:x-amz-server-side-encryption":"aws:kms"}}`, kmsEntry, nil, nil, true, 403},
		"plain, KMS denied, auth off":      {"s3:PutObject", `{"StringEquals":{"s3:x-amz-server-side-encryption":"aws:kms"}}`, nil, nil, nil, true, 200},
		"tag denied":                       {"s3:PutObject", `{"StringEquals":{"s3:RequestObjectTag/level":"a b&c"}}`, map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "level": []byte("a b&c")}, nil, nil, false, 403},
		"tagged, tagging denied":           {"s3:PutObjectTagging", `{}`, map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "level": []byte("a")}, nil, nil, false, 403},
		"no tags, tagging denied":          {"s3:PutObjectTagging", `{}`, nil, nil, nil, false, 200},
	} {
		t.Run(name, func(t *testing.T) {
			s3a, filer := tagDenyServer(t, "", "s3:PutObject")
			s3a.iam.isAuthEnabled = !tt.authOff
			require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[{
				"Effect":"Deny","Principal":"*","Action":"`+tt.action+`","Resource":"arn:aws:s3:::b/out/*","Condition":`+tt.condition+`}]}`))

			rename := func(destination string) *httptest.ResponseRecorder {
				entry := &filer_pb.Entry{Name: "source", Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{}, Chunks: tt.chunks}
				for key, value := range tt.extended {
					entry.Extended[key] = value
				}
				filer.mu.Lock()
				filer.entries["/buckets/b/source"] = entry
				filer.mu.Unlock()
				r := objectRequest(http.MethodPut, destination, "renameObject", "")
				r.Header.Set(s3_constants.AmzRenameSource, "source")
				for key, value := range tt.header {
					r.Header.Set(key, value)
				}
				r = asTagDenyWriter(r)
				identity := s3_constants.GetIdentityFromContext(r).(*Identity)
				identity.Actions = append(identity.Actions, "WriteAcp:b")
				w := httptest.NewRecorder()
				s3a.RenameObjectHandler(w, r)
				return w
			}

			w := rename("out/x")
			require.Equal(t, tt.want, w.Code, w.Body.String())
			if tt.want == http.StatusOK {
				require.NotNil(t, filer.entry("/buckets/b/out/x"))
			} else {
				require.NotNil(t, filer.entry("/buckets/b/source"))
				require.Nil(t, filer.entry("/buckets/b/out/x"))
			}
			w = rename("elsewhere")
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		})
	}
}

// An ACL that the caller could not give an object does not travel either.
func TestRenameOfASharedObjectNeedsTheACLPermission(t *testing.T) {
	s3a, filer := tagDenyServer(t, "", "s3:PutObject")
	for canned, want := range map[string]int{"private": http.StatusOK, "public-read": http.StatusForbidden} {
		putAsTagDenyWriter(t, s3a, "source")
		_, grants, _ := ParseCannedAclHeader("", "admin", "writer", canned, false)
		acl, err := json.Marshal(grants)
		require.NoError(t, err)
		filer.setExtended("/buckets/b/source", map[string]string{s3_constants.ExtAmzOwnerKey: "writer", s3_constants.ExtAmzAclKey: string(acl)})
		r := objectRequest(http.MethodPut, "fresh", "renameObject", "")
		r.Header.Set(s3_constants.AmzRenameSource, "source")
		w := httptest.NewRecorder()
		s3a.RenameObjectHandler(w, asTagDenyWriter(r))
		require.Equal(t, want, w.Code, "%s: %s", canned, w.Body.String())
	}
}

// What replaces the source once the policies were checked does not move: it is what the
// destination may not hold. The next rename is decided on it.
func TestRenameMovesOnlyTheObjectThatWasChecked(t *testing.T) {
	_, grants, _ := ParseCannedAclHeader("", "admin", "writer", "public-read", false)
	acl, err := json.Marshal(grants)
	require.NoError(t, err)
	for name, tt := range map[string]struct{ source, destination, token string }{
		"as stored":         {"source", "out/x", ""},
		"with a token":      {"source", "out/x", "token-1"},
		"with a type":       {"page.html", "out/page.txt", ""},
		"with both of them": {"page.html", "out/page.txt", "token-1"},
	} {
		t.Run(name, func(t *testing.T) {
			s3a, filer := tagDenyServer(t, "", "s3:PutObject")
			require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[{
				"Effect":"Deny","Principal":"*","Action":"s3:PutObjectAcl","Resource":"arn:aws:s3:::b/out/*"}]}`))
			from, to := "/buckets/b/"+tt.source, "/buckets/b/"+tt.destination
			rename := func() *httptest.ResponseRecorder {
				r := objectRequest(http.MethodPut, tt.destination, "renameObject", "")
				r.Header.Set(s3_constants.AmzRenameSource, tt.source)
				if tt.token != "" {
					r.Header.Set(s3_constants.AmzClientToken, tt.token)
				}
				r = asTagDenyWriter(r)
				identity := s3_constants.GetIdentityFromContext(r).(*Identity)
				identity.Actions = append(identity.Actions, "WriteAcp:b")
				w := httptest.NewRecorder()
				s3a.RenameObjectHandler(w, r)
				return w
			}

			filer.mu.Lock()
			filer.entries[from] = &filer_pb.Entry{Name: tt.source, Attributes: &filer_pb.FuseAttributes{}, Content: []byte("private")}
			filer.beforeRename = func(entries map[string]*filer_pb.Entry) {
				entries[from] = &filer_pb.Entry{Name: tt.source, Attributes: &filer_pb.FuseAttributes{}, Content: []byte("public"),
					Extended: map[string][]byte{s3_constants.ExtAmzOwnerKey: []byte("writer"), s3_constants.ExtAmzAclKey: acl}}
			}
			filer.mu.Unlock()
			w := rename()
			require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
			require.True(t, strings.Contains(w.Body.String(), "ConditionalRequestConflict"), w.Body.String())
			require.Nil(t, filer.entry(to))
			require.Equal(t, "public", string(filer.entry(from).GetContent()))

			filer.mu.Lock()
			filer.beforeRename = nil
			filer.mu.Unlock()
			w = rename()
			require.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
			require.Nil(t, filer.entry(to))

			filer.mu.Lock()
			filer.entries[from] = &filer_pb.Entry{Name: tt.source, Attributes: &filer_pb.FuseAttributes{}, Content: []byte("private")}
			filer.mu.Unlock()
			w = rename()
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			require.Equal(t, "private", string(filer.entry(to).GetContent()))
		})
	}
}
