package s3api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

const allUsersGroup = "http://acs.amazonaws.com/groups/global/AllUsers"

// aclInBucketB reads the ACL of object in bucket b, or, given a canned ACL,
// writes it.
func aclInBucketB(s3a *S3ApiServer, identity *Identity, object, cannedAcl string) *httptest.ResponseRecorder {
	if cannedAcl == "" {
		return sendInBucketB(s3a, identity, http.MethodGet, "/b/"+object+"?acl", "", nil, (*S3ApiServer).GetObjectAclHandler)
	}
	return sendInBucketB(s3a, identity, http.MethodPut, "/b/"+object+"?acl", "", map[string]string{s3_constants.AmzCannedAcl: cannedAcl}, (*S3ApiServer).PutObjectAclHandler)
}

func attributesInBucketB(s3a *S3ApiServer, object string) *httptest.ResponseRecorder {
	return sendInBucketB(s3a, nil, http.MethodGet, "/b/"+object+"?attributes", "", map[string]string{s3_constants.AmzObjectAttributes: "ETag,ObjectSize"}, (*S3ApiServer).GetObjectAttributesHandler)
}

// storedEntry returns a copy of the entry the filer holds at key.
func storedEntry(filer *ambiguousPutFiler, key string) *filer_pb.Entry {
	filer.mu.Lock()
	defer filer.mu.Unlock()
	if entry := filer.entries[key]; entry != nil {
		return proto.Clone(entry).(*filer_pb.Entry)
	}
	return nil
}

// childOfP is a key under "p/", which keeps the object p on the directory p.
func childOfP() *filer_pb.Entry {
	return &filer_pb.Entry{Name: "child", Content: []byte("c"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 1}}
}

// Once keys are nested under "p/", the object p is kept on the directory's own
// entry, and so is its ACL; the ACL requests of "p/" read and wrote it. "p/" now
// reads as a directory without an ACL of its own, the way its HEAD answers, and
// an ACL written for it is refused, as a "p/" marker written there is.
func TestAclOfDirectoryKeyLeavesTheObjectItsEntryHolds(t *testing.T) {
	for _, tt := range []struct {
		name  string
		entry func() *filer_pb.Entry
	}{
		{name: "prefix object", entry: prefixObjectEntry},
		{name: "file promoted to a directory", entry: promotedFileEntry},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, "")
			filer.mu.Lock()
			filer.entries["/buckets/b/p"] = tt.entry()
			filer.entries["/buckets/b/p/child"] = childOfP()
			filer.mu.Unlock()
			rr := aclInBucketB(s3a, nil, "p", "public-read")
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			objectP := storedEntry(filer, "/buckets/b/p")

			rr = aclInBucketB(s3a, nil, "p/", "")
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			require.NotContains(t, rr.Body.String(), allUsersGroup, "p/ answered with the ACL of the object p")
			require.Equal(t, 1, strings.Count(rr.Body.String(), "<Grant>"), "p/ answered with more than its owner's grant")
			require.Contains(t, rr.Body.String(), "<Permission>FULL_CONTROL</Permission>")

			rr = aclInBucketB(s3a, nil, "p/", "private")
			requireS3Error(t, rr, s3err.ErrExistingObjectIsFile)
			require.Equal(t, objectP.String(), storedEntry(filer, "/buckets/b/p").String(), "the object p changed")

			rr = aclInBucketB(s3a, nil, "p", "")
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			require.Contains(t, rr.Body.String(), allUsersGroup)
		})
	}
}

// A key without the slash names no object on a bare directory, so GET of it is
// NoSuchKey; its ACL requests read and wrote the ACL of the marker "m/" instead.
// A versioned bucket already answered NoSuchKey.
func TestAclOfAKeyOverABareDirectoryIsNoSuchKey(t *testing.T) {
	for _, versioning := range []string{"", s3_constants.VersioningSuspended, s3_constants.VersioningEnabled} {
		t.Run("versioning "+versioning, func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, versioning)
			filer.mu.Lock()
			filer.entries["/buckets/b/m"] = taggedMarker()
			filer.mu.Unlock()
			rr := aclInBucketB(s3a, nil, "m/", "public-read")
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			marker := storedEntry(filer, "/buckets/b/m")

			requireS3Error(t, aclInBucketB(s3a, nil, "m", ""), s3err.ErrNoSuchKey)
			requireS3Error(t, aclInBucketB(s3a, nil, "m", "private"), s3err.ErrNoSuchKey)

			require.Equal(t, marker.String(), storedEntry(filer, "/buckets/b/m").String(), "the marker changed")
			rr = aclInBucketB(s3a, nil, "m/", "")
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			require.Contains(t, rr.Body.String(), allUsersGroup)
		})
	}
}

// In a versioned bucket, "p/" over the object p is not a key: the version
// resolution finds no marker there, and the ACL requests answer NoSuchKey.
func TestAclOfDirectoryKeyOverAnObjectInAVersionedBucket(t *testing.T) {
	for _, versioning := range []string{s3_constants.VersioningSuspended, s3_constants.VersioningEnabled} {
		t.Run("versioning "+versioning, func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, versioning)
			filer.mu.Lock()
			filer.entries["/buckets/b/p"] = prefixObjectEntry()
			filer.entries["/buckets/b/p/child"] = childOfP()
			filer.mu.Unlock()
			rr := aclInBucketB(s3a, nil, "p", "public-read")
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			objectP := storedEntry(filer, "/buckets/b/p")

			requireS3Error(t, aclInBucketB(s3a, nil, "p/", ""), s3err.ErrNoSuchKey)
			requireS3Error(t, aclInBucketB(s3a, nil, "p/", "private"), s3err.ErrNoSuchKey)

			require.Equal(t, objectP.String(), storedEntry(filer, "/buckets/b/p").String(), "the object p changed")
		})
	}
}

// The entry an ACL write reads is written back with the new ACL, and read again
// when it changed in between. What it holds then is checked against the key
// again: an object stored on the marker's entry is not given the ACL of "m/",
// nor is a marker that replaced the object m given the ACL of m.
func TestPutAclOfAKeyWhoseEntryChangesMeanwhile(t *testing.T) {
	objectM := func() *filer_pb.Entry {
		entry := prefixObjectEntry()
		entry.Name = "m"
		return entry
	}
	for _, tt := range []struct {
		name          string
		key           string
		before, after func() *filer_pb.Entry
		want          s3err.ErrorCode
	}{
		{name: "object stored on the marker", key: "m/", before: taggedMarker, after: objectM, want: s3err.ErrExistingObjectIsFile},
		{name: "marker in place of the object", key: "m", before: objectM, after: taggedMarker, want: s3err.ErrNoSuchKey},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, "")
			filer.mu.Lock()
			filer.entries["/buckets/b/m"] = tt.before()
			filer.entries["/buckets/b/m/x"] = childOfP()
			landed := false
			filer.beforeUpdate = func() {
				if !landed {
					landed = true
					filer.entries["/buckets/b/m"] = tt.after()
				}
			}
			filer.mu.Unlock()

			rr := aclInBucketB(s3a, nil, tt.key, "public-read")

			requireS3Error(t, rr, tt.want)
			require.True(t, landed)
			require.Equal(t, tt.after().String(), storedEntry(filer, "/buckets/b/m").String(), "the entry written meanwhile was given the ACL")
		})
	}
}

// The policy a request is checked against again with the object's tags sees the
// tags of the key asked: those of the object p do not decide for "p/".
func TestAclOfDirectoryKeyIsNotDecidedByTheObjectsTags(t *testing.T) {
	s3a, filer, _ := newHeaderTestServer(t, "")
	s3a.policyEngine = NewBucketPolicyEngine()
	require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", `{
		"Version": "2012-10-17",
		"Statement": [
			{"Effect": "Allow", "Principal": "*", "Action": "s3:*", "Resource": ["arn:aws:s3:::b", "arn:aws:s3:::b/*"]},
			{"Effect": "Deny", "Principal": "*", "Action": ["s3:GetObjectAcl", "s3:PutObjectAcl"], "Resource": "arn:aws:s3:::b/*",
			 "Condition": {"StringEquals": {"s3:ExistingObjectTag/classification": ["secret"]}}}
		]
	}`))
	secret := prefixObjectEntry()
	secret.Extended[S3TAG_PREFIX+"classification"] = []byte("secret")
	filer.mu.Lock()
	filer.entries["/buckets/b/p"] = secret
	filer.entries["/buckets/b/p/child"] = childOfP()
	filer.mu.Unlock()
	identity := &Identity{Name: "writer", PrincipalArn: "arn:aws:iam::123456789012:user/writer"}

	requireS3Error(t, aclInBucketB(s3a, identity, "p", ""), s3err.ErrAccessDenied)
	rr := aclInBucketB(s3a, identity, "p/", "")
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	requireS3Error(t, aclInBucketB(s3a, identity, "p/", "private"), s3err.ErrExistingObjectIsFile)
	require.Equal(t, secret.String(), storedEntry(filer, "/buckets/b/p").String())
}

// GetObjectAttributes of "p/" reported the ETag and size of the object p its
// directory holds. It now answers as HEAD of "p/" does in a bucket without
// versioning, and, as a versioned bucket's GET of the key's ACL or tags does,
// finds no "p/" there.
func TestObjectAttributesOfDirectoryKeyLeaveTheObjectItsEntryHolds(t *testing.T) {
	for _, versioning := range []string{"", s3_constants.VersioningSuspended, s3_constants.VersioningEnabled} {
		t.Run("versioning "+versioning, func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, versioning)
			filer.mu.Lock()
			filer.entries["/buckets/b/p"] = prefixObjectEntry()
			filer.entries["/buckets/b/p/child"] = childOfP()
			filer.mu.Unlock()

			rr := attributesInBucketB(s3a, "p/")
			if versioning != "" {
				requireS3Error(t, rr, s3err.ErrNoSuchKey)
			} else {
				require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
				require.Contains(t, rr.Body.String(), "<ObjectSize>0</ObjectSize>")
				head := sendInBucketB(s3a, nil, http.MethodHead, "/b/p/", "", nil, (*S3ApiServer).HeadObjectHandler)
				require.Equal(t, http.StatusOK, head.Code)
				require.Contains(t, rr.Body.String(), "<ETag>"+strings.Trim(head.Header().Get("ETag"), `"`)+"</ETag>")
			}
			require.NotContains(t, rr.Body.String(), "5a0c26b4b7c3d1e0c0f0b1f2d1e0a9b8", "p/ answered with the ETag of the object p")

			rr = attributesInBucketB(s3a, "p")
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			require.Contains(t, rr.Body.String(), "<ETag>5a0c26b4b7c3d1e0c0f0b1f2d1e0a9b8</ETag>")
			require.Contains(t, rr.Body.String(), "<ObjectSize>8</ObjectSize>")
		})
	}
}

// A key without the slash names no object on a bare directory: GetObjectAttributes
// of it is NoSuchKey, as its GET is, rather than the attributes of the marker.
func TestObjectAttributesOfAKeyOverABareDirectoryAreNoSuchKey(t *testing.T) {
	for _, versioning := range []string{"", s3_constants.VersioningSuspended, s3_constants.VersioningEnabled} {
		t.Run("versioning "+versioning, func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, versioning)
			filer.mu.Lock()
			filer.entries["/buckets/b/m"] = taggedMarker()
			filer.mu.Unlock()

			requireS3Error(t, attributesInBucketB(s3a, "m"), s3err.ErrNoSuchKey)
			rr := attributesInBucketB(s3a, "m/")
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			require.Contains(t, rr.Body.String(), "<ObjectSize>0</ObjectSize>")
		})
	}
}
