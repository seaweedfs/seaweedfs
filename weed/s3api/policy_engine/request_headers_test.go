package policy_engine

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// A header gives its condition key a value only on the operations that use it.
func TestHeaderConditionValues(t *testing.T) {
	acl := []string{"s3:x-amz-acl", "s3:x-amz-grant-read"}
	customerKey := []string{"s3:x-amz-server-side-encryption-customer-algorithm"}
	upload := slices.Concat(acl, customerKey, []string{"s3:x-amz-meta-team", "s3:x-amz-server-side-encryption",
		"s3:x-amz-server-side-encryption-aws-kms-key-id", "s3:x-amz-storage-class", "s3:x-amz-tagging", "s3:x-amz-website-redirect-location"})
	source := []string{CopySourceKey, CopySourceHeaderKey, "s3:x-amz-metadata-directive", "s3:x-amz-tagging-directive"}
	// what a copy takes from its source unless told to replace it
	copied := []string{"s3:x-amz-meta-team", "s3:x-amz-tagging"}
	keepsCopied := slices.DeleteFunc(slices.Concat(upload, source), func(key string) bool { return slices.Contains(copied, key) })
	create := []string{"s3:x-amz-object-ownership"}
	always := []string{"s3:x-amz-content-sha256", "s3:x-amz-expected-bucket-owner"}

	for _, tc := range []struct {
		name, method, object, query string
		copy                        bool // with X-Amz-Copy-Source
		want                        []string
	}{
		{"PutObject", http.MethodPut, "o", "", false, upload},
		{"presigned PutObject", http.MethodPut, "o", "?X-Amz-Algorithm=a&x-id=PutObject", false, upload},
		{"CopyObject", http.MethodPut, "o", "", true, keepsCopied},
		{"CopyObject with new metadata and tags", http.MethodPut, "o", "", true, slices.Concat(upload, source)},
		{"CreateMultipartUpload", http.MethodPost, "o", "?uploads", true, upload},
		{"upload of a mount", http.MethodPost, "o", "?" + s3_constants.MountSSES3CollectionQuery + "=c", false, upload},
		{"UploadPart", http.MethodPut, "o", "?partNumber=1&uploadId=u", false, customerKey},
		{"UploadPartCopy", http.MethodPut, "o", "?partNumber=1&uploadId=u", true, slices.Concat(customerKey, source)},
		{"UploadPart with acl", http.MethodPut, "o", "?acl&partNumber=1&uploadId=u", false, customerKey},
		{"UploadPartCopy with acl", http.MethodPut, "o", "?acl&partNumber=1&uploadId=u", true, slices.Concat(customerKey, source)},
		{"CompleteMultipartUpload", http.MethodPost, "o", "?uploadId=u", true, nil},
		{"PutObjectAcl", http.MethodPut, "o", "?acl", true, acl},
		{"PutObjectTagging", http.MethodPut, "o", "?tagging", true, nil},
		{"PutObjectTagging with acl", http.MethodPut, "o", "?acl&tagging", true, nil},
		{"RenameObject", http.MethodPut, "o", "?renameObject", true, nil},
		{"GetObject", http.MethodGet, "o", "", true, nil},
		{"HeadObject", http.MethodHead, "o", "", true, nil},
		{"DeleteObject", http.MethodDelete, "o", "", true, nil},
		{"CreateBucket", http.MethodPut, "", "", true, slices.Concat(acl, create)},
		{"presigned CreateBucket", http.MethodPut, "", "?AWSAccessKeyId=k&Expires=1&Signature=s", true, slices.Concat(acl, create)},
		{"PutBucketAcl", http.MethodPut, "", "?acl", true, acl},
		{"PutBucketPolicy", http.MethodPut, "", "?policy", true, nil},
		{"ListObjects", http.MethodGet, "", "", true, nil},
		{"DeleteObjects", http.MethodPost, "", "?delete", true, nil},
		{"DeleteBucket", http.MethodDelete, "", "", true, nil},
	} {
		r := httptest.NewRequest(tc.method, "/b/"+tc.object+tc.query, nil)
		for _, key := range slices.Concat(upload, source, create, always) {
			if header := strings.TrimPrefix(key, "s3:"); !strings.Contains(header, "/") {
				r.Header.Set(header, "id=x")
			}
		}
		if strings.HasSuffix(tc.name, "with new metadata and tags") {
			r.Header.Set(s3_constants.AmzUserMetaDirective, "REPLACE")
			r.Header.Set(s3_constants.AmzObjectTaggingDirective, "REPLACE")
		}
		if r.Header.Del("X-Amz-Copy-Source"); tc.copy {
			r.Header.Set("X-Amz-Copy-Source", "src/o")
		}
		routed := mux.SetURLVars(r, map[string]string{"bucket": "b", "object": tc.object})
		virtualHost := routed.Clone(routed.Context())
		virtualHost.URL.Path = "/" + tc.object
		for from, r := range map[string]*http.Request{"path": r, "route": routed, "virtual host": virtualHost} {
			var got []string
			for key := range RequestConditionValues(r) {
				if strings.HasPrefix(key, "s3:x-amz-") {
					got = append(got, key)
				}
			}
			assert.ElementsMatch(t, slices.Concat(tc.want, always), got, "%s, object from the %s", tc.name, from)
			_, grants := OriginalGrantConditionsFromRequest(r)["s3:x-amz-grant-read"]
			assert.Equal(t, slices.Contains(tc.want, "s3:x-amz-grant-read"), grants, "%s, grants as sent, object from the %s", tc.name, from)
		}
	}
}
