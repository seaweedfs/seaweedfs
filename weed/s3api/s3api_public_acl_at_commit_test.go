package s3api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func blockPublicACLs(s3a *S3ApiServer, bucket, versioning string) {
	s3a.bucketConfigCache.Set(bucket, &BucketConfig{Name: bucket, Versioning: versioning,
		PublicAccessBlock: &PublicAccessBlockConfiguration{BlockPublicAcls: true}})
}

// A bucket that blocks public ACLs while the data of an upload arrives gets no public object.
func TestUploadWithPublicACLFollowsBlockAtCommit(t *testing.T) {
	for _, versioning := range []string{"", s3_constants.VersioningSuspended, s3_constants.VersioningEnabled} {
		for _, object := range []string{"o", "o/"} {
			for _, routed := range []bool{true, false} {
				for acl, want := range map[string]int{"public-read": http.StatusForbidden, "private": http.StatusOK} {
					t.Run(fmt.Sprintf("%s versioning=%s routed=%v %s", object, versioning, routed, acl), func(t *testing.T) {
						s3a, filer, _ := newHeaderTestServer(t, versioning)
						body := changeStored(s3a, filer, duringBody, "update", routed, func() {
							blockPublicACLs(s3a, "b", versioning)
							if versioning == s3_constants.VersioningEnabled && !routed {
								// This filer does not make the parents of an entry.
								filer.entries["/buckets/b/o.versions"] = &filer_pb.Entry{Name: "o.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
							}
						})
						s3a.newObjectWriteLock = func(string, string) (objectWriteLock, error) { return noopObjectWriteLock{}, nil }
						r := putBodyRequest(object, body, len("update"))
						r.Header.Set(s3_constants.AmzCannedAcl, acl)
						rr := httptest.NewRecorder()

						s3a.PutObjectHandler(rr, r)

						require.Equal(t, want, rr.Code, rr.Body.String())
						filer.mu.Lock()
						defer filer.mu.Unlock()
						for path, entry := range filer.entries {
							require.False(t, hasPublicGrant(GetAcpGrants(entry.Extended)), path)
						}
					})
				}
			}
		}
	}
}

func TestCopyWithPublicACLFollowsBlockAtCommit(t *testing.T) {
	for acl, want := range map[string]int{"public-read": http.StatusForbidden, "private": http.StatusOK} {
		t.Run(acl, func(t *testing.T) {
			filer := &ambiguousPutFiler{volume: startFakeVolumeServer(t), entries: map[string]*filer_pb.Entry{}, apply: true}
			s3a, _ := replacingCopyServer(t, filer)
			changeStored(s3a, filer, atWriteLock, "", false, func() { blockPublicACLs(s3a, keepAliveDst, "") })
			r := copyObjectRequest("/" + keepAliveSrc + "/" + keepAliveObject)
			r.Header.Set(s3_constants.AmzCannedAcl, acl)
			rr := httptest.NewRecorder()

			s3a.CopyObjectHandler(rr, r)

			require.Equal(t, want, rr.Code, rr.Body.String())
			if want != http.StatusOK {
				require.NotContains(t, filer.entries, "/buckets/"+keepAliveDst+"/"+keepAliveObject)
			}
		})
	}
}

// A copy of an object onto itself changes its metadata in place.
func TestSelfCopyWithPublicACLFollowsBlockAtCommit(t *testing.T) {
	for _, object := range []string{"o", "o/"} {
		for acl, want := range map[string]int{"public-read": http.StatusForbidden, "private": http.StatusOK} {
			t.Run(object+" "+acl, func(t *testing.T) {
				s3a, filer, _ := newHeaderTestServer(t, "")
				filer.entries["/buckets/b/o"] = storedObjectEntry("o")
				if object == "o/" {
					filer.entries["/buckets/b/o"] = storedMarkerEntry("o")
				}
				kept := proto.Clone(filer.entries["/buckets/b/o"]).(*filer_pb.Entry)
				changeStored(s3a, filer, atWriteLock, "", false, func() { blockPublicACLs(s3a, "b", "") })
				r := putBodyRequest(object, nil, 0)
				r.Header.Set("X-Amz-Copy-Source", "/b/"+object)
				r.Header.Set("X-Amz-Metadata-Directive", "REPLACE")
				r.Header.Set(s3_constants.AmzCannedAcl, acl)
				rr := httptest.NewRecorder()

				s3a.CopyObjectHandler(rr, r)

				require.Equal(t, want, rr.Code, rr.Body.String())
				if want != http.StatusOK {
					requireEntryKept(t, filer, "/buckets/b/o", kept)
				}
			})
		}
	}
}

func TestPutObjectAclFollowsBlockAtCommit(t *testing.T) {
	for uri, want := range map[string]int{s3_constants.GranteeGroupAllUsers: http.StatusForbidden, s3_constants.GranteeGroupLogDelivery: http.StatusOK} {
		t.Run(uri, func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, "")
			stored := storedObjectEntry("o")
			stored.Extended = map[string][]byte{s3_constants.ExtAmzOwnerKey: []byte(s3_constants.AccountAdminId)}
			filer.entries["/buckets/b/o"] = stored
			kept := proto.Clone(stored).(*filer_pb.Entry)
			acl := `<AccessControlPolicy><Owner><ID>admin</ID></Owner><AccessControlList><Grant>` +
				`<Grantee xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="Group"><URI>` + uri + `</URI></Grantee>` +
				`<Permission>READ</Permission></Grant></AccessControlList></AccessControlPolicy>`
			body := changeStored(s3a, filer, duringBody, acl, true, func() { blockPublicACLs(s3a, "b", "") })
			r := httptest.NewRequest(http.MethodPut, "/b/o?acl", body)
			r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "o"})
			rr := httptest.NewRecorder()

			s3a.PutObjectAclHandler(rr, r)

			require.Equal(t, want, rr.Code, rr.Body.String())
			if want != http.StatusOK {
				requireEntryKept(t, filer, "/buckets/b/o", kept)
			}
		})
	}
}

// The ACL of a multipart upload was checked when it was started.
func TestCompleteMultipartUploadFollowsBlockOfPublicACLs(t *testing.T) {
	for _, versioning := range []string{"", s3_constants.VersioningSuspended, s3_constants.VersioningEnabled} {
		for acl, want := range map[string]s3err.ErrorCode{publicReadACL: s3err.ErrAccessDenied, "[]": s3err.ErrNone} {
			t.Run(fmt.Sprintf("versioning=%s %v", versioning, want), func(t *testing.T) {
				f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
				s3a := newCompleteTestServer(t, f)
				f.entries[s3a.genUploadsFolder("b")]["u1"].Extended[s3_constants.ExtAmzAclKey] = []byte(acl)
				blockPublicACLs(s3a, "b", versioning)

				_, code := completeU1(s3a)

				require.Equal(t, want, code)
				require.Equal(t, want != s3err.ErrNone, f.entries[s3a.genUploadsFolder("b")]["u1"] != nil, "a refused upload is kept")
			})
		}
	}
}
