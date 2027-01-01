package s3api

import (
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// A part of an upload and its completion do not have the headers that a policy asks for:
// clients cannot send them there. They are judged by those of CreateMultipartUpload, or
// nothing could be uploaded in parts under such a policy.
func TestPartsAreJudgedByTheHeadersOfTheirUpload(t *testing.T) {
	util_http.InitGlobalHttpClient()
	kmsKey := SetupTestKMS(t)
	t.Cleanup(kmsKey.Cleanup)
	const kms, keyID = s3_constants.AmzServerSideEncryption, s3_constants.AmzServerSideEncryptionAwsKmsKeyId

	for _, tc := range []struct {
		name, condition string // of a Deny
		headers         map[string]string
		query           string // of the creation, instead of the headers
	}{
		{"ACL in the signed query", `"StringNotEquals":{"s3:x-amz-acl":"bucket-owner-full-control"}`, nil, "&X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=k&x-amz-acl=bucket-owner-full-control"},
		{"any key", `"Null":{"s3:x-amz-server-side-encryption-aws-kms-key-id":"true"}`, map[string]string{kms: "aws:kms", keyID: kmsKey.KeyID}, ""},
		{"one key", `"StringNotEquals":{"s3:x-amz-server-side-encryption-aws-kms-key-id":"` + kmsKey.KeyID + `"}`, map[string]string{kms: "aws:kms", keyID: kmsKey.KeyID}, ""},
		{"encryption", `"StringNotEquals":{"s3:x-amz-server-side-encryption":"aws:kms"}`, map[string]string{kms: "aws:kms", keyID: kmsKey.KeyID}, ""},
		{"ACL", `"StringNotEquals":{"s3:x-amz-acl":"bucket-owner-full-control"}`, map[string]string{s3_constants.AmzCannedAcl: "bucket-owner-full-control"}, ""},
		{"storage class", `"StringNotEquals":{"s3:x-amz-storage-class":"STANDARD_IA"}`, map[string]string{s3_constants.AmzStorageClass: "STANDARD_IA"}, ""},
		{"tag", `"StringNotEquals":{"s3:RequestObjectTag/team":"a+b = c"}`, map[string]string{s3_constants.AmzObjectTagging: "team=a%2Bb+%3D+c"}, ""},
		{"tag keys", `"Null":{"s3:RequestObjectTagKeys":"true"}`, map[string]string{s3_constants.AmzObjectTagging: "team=a"}, ""},
		{"metadata", `"StringNotEquals":{"s3:x-amz-meta-team":"a"}`, map[string]string{s3_constants.AmzUserMetaPrefix + "Team": "a"}, ""},
	} {
		for _, policyOf := range []string{"bucket", "user"} {
			for _, versioning := range []string{"", s3_constants.VersioningEnabled} {
				t.Run(tc.name+", policy of the "+policyOf+", versioning="+versioning, func(t *testing.T) {
					addr := startFakeFiler(t, newStampingFiler(t))
					s3a := newPutTestServer(t, addr)
					s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
					s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)
					s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: versioning, Ownership: s3_constants.OwnershipObjectWriter})
					s3a.iam = &IdentityAccessManagement{}

					// The handlers run without authentication, so what is refused can go on.
					iam := &IdentityAccessManagement{isAuthEnabled: true, policyEngine: NewBucketPolicyEngine()}
					iam.policyEngine.UploadConditions = s3a.uploadConditions
					bob := &iam_pb.Identity{Name: "bob"}
					config := &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{bob}}
					policy := func(principal string) string {
						return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow",` + principal + `"Action":"s3:*","Resource":"arn:aws:s3:::b/*"},
							{"Effect":"Deny",` + principal + `"Action":"s3:PutObject","Resource":"arn:aws:s3:::b/*","Condition":{` + tc.condition + `}}]}`
					}
					if policyOf == "bucket" {
						require.NoError(t, iam.policyEngine.engine.SetBucketPolicy("b", policy(`"Principal":"*",`)))
					} else {
						bob.PolicyNames = []string{"p"}
						config.Policies = []*iam_pb.Policy{{Name: "p", Content: policy("")}}
					}
					require.NoError(t, iam.ReplaceS3ApiConfiguration(config))

					for _, with := range []bool{true, false} {
						key, want := "without", s3err.ErrAccessDenied
						if with {
							key, want = "with", s3err.ErrNone
						}
						send := func(what, method, query, body string, handler http.HandlerFunc, headers map[string]string) *httptest.ResponseRecorder {
							r := objectRequest(method, key, query, body)
							for k, v := range headers {
								r.Header.Set(k, v)
							}
							assert.Equal(t, want, iam.authorizeRequest(r, iam.lookupByIdentityName("bob"), s3_constants.ACTION_WRITE), "%s %s the headers", what, key)
							w := httptest.NewRecorder()
							handler(w, r)
							require.Equal(t, http.StatusOK, w.Code, w.Body.String())
							return w
						}
						var headers map[string]string
						query := "uploads"
						if with {
							headers, query = tc.headers, query+tc.query
						}
						var out InitiateMultipartUploadResult
						require.NoError(t, xml.Unmarshal(send("the upload", http.MethodPost, query, "", s3a.NewMultipartUploadHandler, headers).Body.Bytes(), &out))
						part := send("a part", http.MethodPut, "partNumber=1&uploadId="+*out.UploadId, "content", s3a.PutObjectPartHandler, nil)
						body := `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>` + part.Header()["ETag"][0] + `</ETag></Part></CompleteMultipartUpload>`
						send("the completion", http.MethodPost, "uploadId="+*out.UploadId, body, s3a.CompleteMultipartUploadHandler, nil)
						// Again, as if the answer had been lost. The upload is gone by now, and the
						// object can have other tags and metadata.
						w := httptest.NewRecorder()
						s3a.PutObjectTaggingHandler(w, objectRequest(http.MethodPut, key, "tagging", tagSetBody("team", "b")))
						require.Equal(t, http.StatusOK, w.Code, w.Body.String())
						if tc.name == "metadata" && versioning == "" {
							r := objectRequest(http.MethodPut, key, "", "")
							r.Header.Set("X-Amz-Copy-Source", "/b/"+key)
							r.Header.Set("X-Amz-Metadata-Directive", "REPLACE")
							r.Header.Set(s3_constants.AmzUserMetaPrefix+"Team", map[bool]string{true: "b", false: "a"}[with])
							w = httptest.NewRecorder()
							s3a.CopyObjectHandler(w, r)
							require.Equal(t, http.StatusOK, w.Code, w.Body.String())
						}
						send("the completion again", http.MethodPost, "uploadId="+*out.UploadId, body, s3a.CompleteMultipartUploadHandler, nil)
					}
				})
			}
		}
	}
}

// An upload that an earlier version created does not have its headers.
func TestConditionsOfAnUploadWithoutItsHeaders(t *testing.T) {
	const sse = "s3:x-amz-server-side-encryption"
	for name, tc := range map[string]struct {
		extended map[string][]byte
		want     map[string][]string
	}{
		"plain":   {nil, map[string][]string{}},
		"SSE-S3":  {map[string][]byte{s3_constants.SeaweedFSSSES3Encryption: []byte("AES256")}, map[string][]string{sse: {"AES256"}}},
		"SSE-KMS": {map[string][]byte{s3_constants.SeaweedFSSSEKMSKeyID: []byte("k")}, map[string][]string{sse: {"aws:kms"}}},
		"headers that cannot be read": {map[string][]byte{s3_constants.SeaweedFSUploadHeaders: []byte("X-Amz-Acl=%"), s3_constants.SeaweedFSSSES3Encryption: []byte("AES256")},
			map[string][]string{sse: {"AES256"}}},
		"metadata": {map[string][]byte{"X-Amz-Meta-Team": []byte("a")}, map[string][]string{"s3:x-amz-meta-team": {"a"}}},
	} {
		assert.Equal(t, tc.want, uploadEntryConditions(&filer_pb.Entry{Extended: tc.extended}, ""), name)
	}
}

// What is left of a retention gets less with every day. A part that comes later, and a
// completion that is sent again, are judged by what it was when the upload was created.
func TestConditionsOfAnUploadWithARetention(t *testing.T) {
	created := time.Now()
	uploadID := new(S3ApiServer).generateUploadID("k") + "_" + strings.ReplaceAll(uuid.Must(uuid.NewV7()).String(), "-", "")
	headers := http.Header{}
	headers.Set(s3_constants.AmzObjectLockMode, "GOVERNANCE")
	retainUntil := created.Add(30*24*time.Hour - time.Hour).UTC().Format(time.RFC3339)
	headers.Set(s3_constants.AmzObjectLockRetainUntilDate, retainUntil)
	for name, tc := range map[string]struct {
		uploadID string
		crtime   time.Time
	}{
		"the upload":                    {uploadID, created},
		"the object, two days later":    {uploadID, created.Add(48 * time.Hour)},
		"an upload id without the time": {"id", created},
	} {
		conditions := uploadEntryConditions(&filer_pb.Entry{
			Attributes: &filer_pb.FuseAttributes{Crtime: tc.crtime.Unix()},
			Extended:   map[string][]byte{s3_constants.SeaweedFSUploadHeaders: []byte(encodeUploadHeaders(headers))},
		}, tc.uploadID)
		assert.Equal(t, []string{"GOVERNANCE"}, conditions["s3:object-lock-mode"], name)
		assert.Equal(t, []string{retainUntil}, conditions["s3:object-lock-retain-until-date"], name)
		assert.Equal(t, []string{"30"}, conditions["s3:object-lock-remaining-retention-days"], name)
	}
}

// The entry of an upload has the values of a repeated metadata header as one.
func TestConditionsOfAnUploadWithRepeatedMetadata(t *testing.T) {
	r := objectRequest(http.MethodPost, "k", "uploads", "")
	r.Header[s3_constants.AmzUserMetaPrefix+"Team"] = []string{"a", "b"}
	r.Header.Set(s3_constants.AmzUserMetaPrefix+"Site", "x")
	extended, errCode := ParseS3Metadata(r, nil, false)
	require.Equal(t, s3err.ErrNone, errCode)
	if headers := encodeUploadHeaders(r.Header); headers != "" {
		extended[s3_constants.SeaweedFSUploadHeaders] = []byte(headers)
	}
	creation, conditions := policy_engine.RequestConditionValues(r), uploadEntryConditions(&filer_pb.Entry{Extended: extended}, "")
	for _, key := range []string{"s3:x-amz-meta-team", "s3:x-amz-meta-site"} {
		require.NotEmpty(t, creation[key])
		assert.Equal(t, creation[key], conditions[key], key)
	}
}
