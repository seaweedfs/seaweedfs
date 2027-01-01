package s3api

import (
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
)

func TestParseS3MetadataIgnoresInternalAclHeaders(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "http://s3/b/o?uploads", nil)
	req.Header.Set(s3_constants.ExtAmzAclKey, `[{"Grantee":{"Type":"Group","URI":"http://acs.amazonaws.com/groups/global/AllUsers"},"Permission":"READ"}]`)
	req.Header.Set(s3_constants.ExtAmzOwnerKey, "forged-owner")
	req.Header.Set("X-Amz-Meta-Color", "red")

	metadata, code := ParseS3Metadata(req, nil, false)
	require.Equal(t, s3err.ErrNone, code)
	require.NotContains(t, metadata, s3_constants.ExtAmzAclKey)
	require.NotContains(t, metadata, s3_constants.ExtAmzOwnerKey)
	require.Equal(t, "red", string(metadata["X-Amz-Meta-Color"]))
}

// Multipart initiation previously trusted the internal Seaweed-X-Amz-*
// headers, so a caller could forge ownership or a public ACL onto the
// completed object without s3:PutObjectAcl. Initiate must run the same ACL
// validation as PUT and store only the validated grants.
func TestNewMultipartUploadInitiateACL(t *testing.T) {
	const bucket, object, writer, bucketOwner = "mpu-bucket", "dir/blob.bin", "mpu-writer", "bucket-owner"
	forgedACL := `[{"Grantee":{"Type":"Group","URI":"http://acs.amazonaws.com/groups/global/AllUsers"},"Permission":"READ"}]`

	setup := func(t *testing.T, writeAcp bool) (*S3ApiServer, *ambiguousPutFiler) {
		volume := startFakeVolumeServer(t)
		f := &ambiguousPutFiler{volume: volume, apply: true, entries: map[string]*filer_pb.Entry{}}
		s3a := newPutTestServer(t, startFakeFiler(t, f))
		s3a.iam = NewIdentityAccessManagementWithStore(s3a.option, nil, "memory")
		t.Cleanup(s3a.iam.Shutdown)
		s3a.iam.isAuthEnabled = true
		account := &Account{Id: writer, DisplayName: writer}
		identity := &Identity{Name: "mpu-acl-test", Account: account, IsStatic: true,
			Actions:     []Action{"Write:" + bucket + "/*"},
			Credentials: []*Credential{{AccessKey: routingTestAccessKey, SecretKey: routingTestSecretKey}}}
		if writeAcp {
			identity.Actions = append(identity.Actions, Action("WriteAcp:"+bucket+"/*"))
		}
		s3a.iam.accessKeyIdent[routingTestAccessKey] = identity
		s3a.iam.nameToIdentity[identity.Name] = identity
		s3a.iam.accounts[writer] = account
		s3a.iam.accounts[bucketOwner] = &Account{Id: bucketOwner, DisplayName: bucketOwner}
		bucketEntry := &filer_pb.Entry{Name: bucket, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{},
			Extended: map[string][]byte{s3_constants.ExtAmzOwnerKey: []byte(bucketOwner)}}
		bucketEntry.Extended[s3_constants.ExtOwnershipKey] = []byte(s3_constants.OwnershipObjectWriter)
		f.entries["/buckets/"+bucket] = bucketEntry
		s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
		s3a.bucketConfigCache.Set(bucket, &BucketConfig{Name: bucket, Owner: bucketOwner, Ownership: s3_constants.OwnershipObjectWriter})
		return s3a, f
	}

	initiate := func(t *testing.T, s3a *S3ApiServer, headers map[string]string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "http://s3/"+bucket+"/"+object+"?uploads", nil)
		req = mux.SetURLVars(req, map[string]string{"bucket": bucket, "object": object})
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		signRoutingTestRequest(t, req, "", "s3")
		rr := httptest.NewRecorder()
		s3a.iam.Auth(s3a.NewMultipartUploadHandler, s3_constants.ACTION_WRITE)(rr, req)
		return rr
	}

	uploadEntry := func(t *testing.T, f *ambiguousPutFiler) *filer_pb.Entry {
		t.Helper()
		f.mu.Lock()
		defer f.mu.Unlock()
		prefix := "/buckets/" + bucket + "/" + s3_constants.MultipartUploadsFolder + "/"
		for key, entry := range f.entries {
			if strings.HasPrefix(key, prefix) {
				return entry
			}
		}
		t.Fatalf("no upload entry recorded under %s", prefix)
		return nil
	}

	t.Run("forged internal headers are ignored", func(t *testing.T) {
		s3a, f := setup(t, false)
		rr := initiate(t, s3a, map[string]string{
			s3_constants.ExtAmzAclKey:   forgedACL,
			s3_constants.ExtAmzOwnerKey: "forged-owner",
		})
		require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
		entry := uploadEntry(t, f)
		require.Equal(t, writer, string(entry.Extended[s3_constants.ExtAmzOwnerKey]))
		require.NotEqual(t, forgedACL, string(entry.Extended[s3_constants.ExtAmzAclKey]))
		for _, grant := range GetAcpGrants(entry.Extended) {
			require.Nil(t, grant.Grantee.URI)
		}
	})

	t.Run("the initiator stays known when the bucket owner owns the object", func(t *testing.T) {
		s3a, f := setup(t, false)
		config, _ := s3a.bucketConfigCache.Get(bucket)
		config.Ownership = s3_constants.OwnershipBucketOwnerEnforced
		rr := initiate(t, s3a, nil)
		require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
		entry := uploadEntry(t, f)
		require.Equal(t, bucketOwner, string(entry.Extended[s3_constants.ExtAmzOwnerKey]))
		require.Equal(t, writer, string(entry.Extended[s3_constants.ExtMultipartInitiator]))
	})

	t.Run("explicit acl requires write acp", func(t *testing.T) {
		s3a, f := setup(t, false)
		rr := initiate(t, s3a, map[string]string{s3_constants.AmzCannedAcl: "public-read"})
		require.Equal(t, http.StatusForbidden, rr.Code, rr.Body.String())
		require.Empty(t, f.entries["/buckets/"+bucket+"/"+s3_constants.MultipartUploadsFolder])
	})

	t.Run("explicit acl lands on upload entry", func(t *testing.T) {
		s3a, f := setup(t, true)
		rr := initiate(t, s3a, map[string]string{s3_constants.AmzCannedAcl: "public-read"})
		require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
		grants := GetAcpGrants(uploadEntry(t, f).Extended)
		var publicRead bool
		for _, grant := range grants {
			if grant.Grantee.URI != nil && *grant.Grantee.URI == "http://acs.amazonaws.com/groups/global/AllUsers" && grant.Permission != nil && *grant.Permission == "READ" {
				publicRead = true
			}
		}
		require.True(t, publicRead, "public-read grants should persist on the upload entry: %s", string(uploadEntry(t, f).Extended[s3_constants.ExtAmzAclKey]))
	})

	// Presigners put the ACL into the query. It counts there, so a policy has to see it.
	t.Run("policy against public ACLs", func(t *testing.T) {
		for _, denied := range []string{`"s3:PutObject"`, `"s3:PutObjectAcl"`, `"s3:PutObject","s3:PutObjectAcl"`} {
			for _, where := range []string{"header", "query"} {
				s3a, f := setup(t, true)
				s3a.iam.policyEngine = NewBucketPolicyEngine()
				require.NoError(t, s3a.iam.policyEngine.engine.SetBucketPolicy(bucket, `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*",
					"Action":[`+denied+`],"Resource":"arn:aws:s3:::`+bucket+`/*","Condition":{"StringEquals":{"s3:x-amz-acl":"public-read"}}}]}`))
				for acl, want := range map[string]int{"private": http.StatusOK, "public-read": http.StatusForbidden} {
					req := httptest.NewRequest(http.MethodPost, "http://s3/"+bucket+"/"+object+"?uploads", nil)
					if where == "header" {
						req.Header.Set(s3_constants.AmzCannedAcl, acl)
					} else {
						req.URL.RawQuery += "=&x-amz-acl=" + acl
					}
					req = mux.SetURLVars(req, map[string]string{"bucket": bucket, "object": object})
					signRoutingTestRequest(t, req, "", "s3")
					rr := httptest.NewRecorder()
					s3a.iam.Auth(s3a.NewMultipartUploadHandler, s3_constants.ACTION_WRITE)(rr, req)
					require.Equal(t, want, rr.Code, "Deny of %s, %s in the %s: %s", denied, acl, where, rr.Body.String())
				}
				for _, grant := range GetAcpGrants(uploadEntry(t, f).Extended) {
					require.Nil(t, grant.Grantee.URI)
				}
			}
		}
	})

	t.Run("policy on the tags of the stored object", func(t *testing.T) {
		for _, condition := range []string{`"StringEquals":{"s3:ExistingObjectTag/class":"private"}`, `"StringNotEquals":{"s3:ExistingObjectTag/class":"public"}`} {
			for class, want := range map[string]int{"public": http.StatusOK, "private": http.StatusForbidden} {
				for _, write := range []string{"PutObject", "CopyObject", "CreateMultipartUpload"} {
					s3a, f := setup(t, true)
					s3a.iam.policyEngine = NewBucketPolicyEngine()
					s3a.policyEngine = s3a.iam.policyEngine
					s3a.iam.objectEntryForPolicy = s3a.objectEntryForPolicy
					require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy(bucket, `{"Version":"2012-10-17","Statement":[
						{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::`+bucket+`/*"},
						{"Effect":"Deny","Principal":"*","Action":"s3:PutObjectAcl","Resource":"arn:aws:s3:::`+bucket+`/*","Condition":{`+condition+`}}]}`))
					f.mu.Lock()
					for name, tag := range map[string]string{object: class, "dir/source": "public"} {
						f.entries["/buckets/"+bucket+"/"+name] = &filer_pb.Entry{Name: path.Base(name), Content: []byte("x"),
							Attributes: &filer_pb.FuseAttributes{FileSize: 1, Mtime: 1},
							Extended:   map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "class": []byte(tag)}}
					}
					f.mu.Unlock()

					method, query, handler := http.MethodPut, "", s3a.PutObjectHandler
					switch write {
					case "CopyObject":
						handler = s3a.CopyObjectHandler
					case "CreateMultipartUpload":
						method, query, handler = http.MethodPost, "?uploads", s3a.NewMultipartUploadHandler
					}
					req := httptest.NewRequest(method, "http://s3/"+bucket+"/"+object+query, nil)
					req = mux.SetURLVars(req, map[string]string{"bucket": bucket, "object": object})
					req.Header.Set(s3_constants.AmzCannedAcl, "public-read")
					if write == "CopyObject" {
						req.Header.Set("X-Amz-Copy-Source", bucket+"/dir/source")
					}
					signRoutingTestRequest(t, req, "", "s3")
					rr := httptest.NewRecorder()
					s3a.iam.Auth(handler, s3_constants.ACTION_WRITE)(rr, req)
					require.Equal(t, want, rr.Code, "%s of an object with the tag %s, Deny on %s: %s", write, class, condition, rr.Body.String())
				}
			}
		}
	})

	t.Run("blocked public acl is refused", func(t *testing.T) {
		s3a, f := setup(t, true)
		config, _ := s3a.bucketConfigCache.Get(bucket)
		config.PublicAccessBlock = &PublicAccessBlockConfiguration{BlockPublicAcls: true}
		rr := initiate(t, s3a, map[string]string{s3_constants.AmzCannedAcl: "public-read"})
		require.Equal(t, http.StatusForbidden, rr.Code, rr.Body.String())
		require.Contains(t, rr.Body.String(), "AccessDenied")
		f.mu.Lock()
		defer f.mu.Unlock()
		for key := range f.entries {
			require.False(t, strings.HasPrefix(key, "/buckets/"+bucket+"/"+s3_constants.MultipartUploadsFolder+"/"), key)
		}
	})
}
