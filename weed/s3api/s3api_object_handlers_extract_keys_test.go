package s3api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// extractAs extracts an archive into the bucket b as a caller with the policy.
func extractAs(t *testing.T, s3a *S3ApiServer, userPolicy string, members map[string]string, headers map[string]string) extractZipResult {
	t.Helper()
	require.NoError(t, s3a.iam.PutPolicy("archive", `{"Version":"2012-10-17","Statement":[`+userPolicy+`]}`))
	account := &Account{Id: "archiver", DisplayName: "archiver"}
	identity := &Identity{Name: "archiver", Account: account, IsStatic: true, PolicyNames: []string{"archive"},
		Credentials: []*Credential{{AccessKey: routingTestAccessKey, SecretKey: routingTestSecretKey}}}
	s3a.iam.accounts[account.Id] = account
	s3a.iam.accessKeyIdent[routingTestAccessKey] = identity
	s3a.iam.nameToIdentity[identity.Name] = identity
	s3a.iam.isAuthEnabled = true

	body := makeZipArchive(t, members)
	r := httptest.NewRequest(http.MethodPut, "http://s3/b/archive.zip", bytes.NewReader(body))
	r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "archive.zip"})
	r.Header.Set(s3_constants.SeaweedFSExtract, "zip")
	for name, value := range headers {
		r.Header.Set(name, value)
	}
	signRoutingTestRequest(t, r, string(body), "s3")
	rec := httptest.NewRecorder()
	s3a.iam.Auth(s3a.PutObjectHandler, s3_constants.ACTION_WRITE)(rec, r)

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var result extractZipResult
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &result))
	return result
}

// Bytes of a member's name that are not UTF-8 are replaced in the key that is stored,
// and policies are about that key.
func TestExtractMemberIsAuthorizedUnderTheStoredKey(t *testing.T) {
	const allow = `{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/*"}`
	members := map[string]string{"name\xff.txt": "new", "name\xffs/": "", "plain.txt": "new"}
	for _, tc := range []struct {
		name, userPolicy, bucketPolicy string
		tags                           map[string][]byte
	}{
		{name: "user policy", userPolicy: allow + `,{"Effect":"Deny","Action":"s3:PutObject","Resource":["arn:aws:s3:::b/name` + "\uFFFD" + `.txt","arn:aws:s3:::b/name` + "\uFFFD" + `s/"]}`},
		{name: "tags of the stored objects", userPolicy: allow,
			bucketPolicy: `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/*","Condition":{"StringEquals":{"s3:ExistingObjectTag/keep":"true"}}}]}`,
			tags:         map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "keep": []byte("true")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a, filerImpl := newExtractTestServer(t)
			s3a.policyEngine = NewBucketPolicyEngine()
			s3a.iam.policyEngine = s3a.policyEngine
			s3a.iam.objectEntryForPolicy = s3a.objectEntryForPolicy
			if tc.bucketPolicy != "" {
				require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", tc.bucketPolicy))
			}
			object := &filer_pb.Entry{Name: "name\uFFFD.txt", Content: []byte("old"), Attributes: &filer_pb.FuseAttributes{}, Extended: tc.tags}
			marker := &filer_pb.Entry{Name: "name\uFFFDs", IsDirectory: true, Content: []byte("old"),
				Attributes: &filer_pb.FuseAttributes{Mime: s3_constants.FolderMimeType}, Extended: tc.tags}
			filerImpl.entries["/buckets/b/"+object.Name] = object
			filerImpl.entries["/buckets/b/"+marker.Name] = marker

			result := extractAs(t, s3a, tc.userPolicy, members, nil)

			require.ElementsMatch(t, []string{"name\uFFFD.txt: AccessDenied", "name\uFFFDs: AccessDenied"}, result.Errors)
			require.Equal(t, "old", string(filerImpl.entries["/buckets/b/"+object.Name].Content))
			require.Equal(t, "old", string(filerImpl.entries["/buckets/b/"+marker.Name].Content))
			require.NotNil(t, filerImpl.entries["/buckets/b/plain.txt"])
		})
	}
}

// A directory member is stored as the marker "dir/", so that is the key whose retention
// the caller has to be allowed to bypass.
func TestExtractDirectoryMemberBypassesRetentionOfItsMarkerKey(t *testing.T) {
	s3a, filerImpl := newExtractTestServer(t)
	s3a.policyEngine = NewBucketPolicyEngine()
	s3a.iam.policyEngine = s3a.policyEngine
	s3a.bucketConfigCache.Set("b", &BucketConfig{
		Name:             "b",
		Versioning:       s3_constants.VersioningEnabled,
		ObjectLockConfig: &ObjectLockConfiguration{ObjectLockEnabled: s3_constants.ObjectLockEnabled},
	})
	for _, name := range []string{"held", "open"} {
		filerImpl.entries["/buckets/b/"+name] = &filer_pb.Entry{Name: name, IsDirectory: true, Content: []byte("old"),
			Attributes: &filer_pb.FuseAttributes{Mime: s3_constants.FolderMimeType},
			Extended: map[string][]byte{
				s3_constants.ExtObjectLockModeKey:     []byte(s3_constants.RetentionModeGovernance),
				s3_constants.ExtRetentionUntilDateKey: []byte(fmt.Sprint(time.Now().Add(24 * time.Hour).Unix())),
			}}
	}

	result := extractAs(t, s3a, `{"Effect":"Allow","Action":["s3:PutObject","s3:BypassGovernanceRetention"],"Resource":"arn:aws:s3:::b/*"},`+
		`{"Effect":"Deny","Action":"s3:BypassGovernanceRetention","Resource":"arn:aws:s3:::b/held/*"}`,
		map[string]string{"held/": "", "open/": ""}, map[string]string{s3_constants.AmzBypassGovernanceRetention: "true"})

	require.Equal(t, []string{"held: AccessDenied"}, result.Errors)
	require.Equal(t, "old", string(filerImpl.entries["/buckets/b/held"].Content))
	require.Empty(t, filerImpl.entries["/buckets/b/open"].Content)
}

// Policies decide on a directory member with the metadata of the request, so its marker
// has that metadata, as the files of the archive do.
func TestExtractDirectoryMemberStoresMetadata(t *testing.T) {
	s3a, filerImpl := newExtractTestServer(t)
	result := extractAs(t, s3a, `{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/*","Condition":{"StringEquals":{"s3:x-amz-meta-project":"blue"}}}`,
		map[string]string{"dir/": "", "file.txt": "x"}, map[string]string{"X-Amz-Meta-Project": "blue", "Content-Type": "application/zip"})

	require.Empty(t, result.Errors)
	for _, name := range []string{"dir", "file.txt"} {
		require.Equal(t, "blue", string(filerImpl.entries["/buckets/b/"+name].Extended["X-Amz-Meta-Project"]), name)
	}
	require.Equal(t, s3_constants.FolderMimeType, filerImpl.entries["/buckets/b/dir"].Attributes.Mime)
}
