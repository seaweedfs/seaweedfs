package s3api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// An operation naming a version that does not exist answers NoSuchVersion, and
// NoSuchKey when it names no version.
func TestUnknownVersionIsNoSuchVersion(t *testing.T) {
	s3a, _, _ := newHeaderTestServer(t, s3_constants.VersioningEnabled)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled,
		ObjectLockConfig: &ObjectLockConfiguration{ObjectLockEnabled: s3_constants.ObjectLockEnabled}})

	for _, tt := range []struct {
		name, method, query, body string
		handler                   http.HandlerFunc
	}{
		{"GetObjectTagging", http.MethodGet, "tagging", "", s3a.GetObjectTaggingHandler},
		{"PutObjectTagging", http.MethodPut, "tagging", `<Tagging><TagSet><Tag><Key>k</Key><Value>v</Value></Tag></TagSet></Tagging>`, s3a.PutObjectTaggingHandler},
		{"DeleteObjectTagging", http.MethodDelete, "tagging", "", s3a.DeleteObjectTaggingHandler},
		{"GetObjectAcl", http.MethodGet, "acl", "", s3a.GetObjectAclHandler},
		{"PutObjectAcl", http.MethodPut, "acl", "", s3a.PutObjectAclHandler},
		{"GetObjectAttributes", http.MethodGet, "attributes", "", s3a.GetObjectAttributesHandler},
		{"GetObjectRetention", http.MethodGet, "retention", "", s3a.GetObjectRetentionHandler},
		{"GetObjectLegalHold", http.MethodGet, "legal-hold", "", s3a.GetObjectLegalHoldHandler},
		{"PutObjectLegalHold", http.MethodPut, "legal-hold", `<LegalHold><Status>ON</Status></LegalHold>`, s3a.PutObjectLegalHoldHandler},
		{"PutObjectRetention", http.MethodPut, "retention", `<Retention><Mode>GOVERNANCE</Mode><RetainUntilDate>2999-01-01T00:00:00Z</RetainUntilDate></Retention>`, s3a.PutObjectRetentionHandler},
		{"CopyObject", http.MethodPut, "", "", s3a.CopyObjectHandler},
		{"UploadPartCopy", http.MethodPut, "partNumber=1&uploadId=" + s3a.generateUploadID("o"), "", s3a.CopyObjectPartHandler},
	} {
		for versionId, want := range map[string]string{"0123456789abcdef0123456789abcdef": "NoSuchVersion", "null": "NoSuchVersion", "": "NoSuchKey"} {
			t.Run(tt.name+"/versionId="+versionId, func(t *testing.T) {
				query, source := tt.query, "b/missing"
				if versionId != "" {
					source += "?versionId=" + versionId
					if !strings.Contains(tt.name, "Copy") {
						query += "&versionId=" + versionId
					}
				}
				r := objectRequest(tt.method, "o", query, tt.body)
				if tt.name == "GetObjectAttributes" {
					r.Header.Set(s3_constants.AmzObjectAttributes, "ETag")
				}
				if strings.Contains(tt.name, "Copy") {
					r.Header.Set("X-Amz-Copy-Source", source)
				}
				w := httptest.NewRecorder()
				tt.handler(w, mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "o"}))
				require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
				require.Contains(t, w.Body.String(), "<Code>"+want+"</Code>")
			})
		}
	}
}

// A delete marker is a version that exists, and keeps its own answer.
func TestDeleteMarkerVersionIsNotNoSuchVersion(t *testing.T) {
	s3a, filer, _ := newHeaderTestServer(t, s3_constants.VersioningEnabled)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled,
		ObjectLockConfig: &ObjectLockConfiguration{ObjectLockEnabled: s3_constants.ObjectLockEnabled}})
	const versionId = "0123456789abcdef0123456789abcdef"
	name := s3a.getVersionFileName(versionId)
	filer.mu.Lock()
	filer.entries["/buckets/b/o.versions/"+name] = &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{},
		Extended: map[string][]byte{s3_constants.ExtDeleteMarkerKey: []byte("true"), s3_constants.ExtVersionIdKey: []byte(versionId)}}
	filer.mu.Unlock()

	for _, handler := range []http.HandlerFunc{s3a.GetObjectTaggingHandler, s3a.GetObjectRetentionHandler, s3a.GetObjectLegalHoldHandler} {
		w := httptest.NewRecorder()
		handler(w, objectRequest(http.MethodGet, "o", "versionId="+versionId, ""))
		require.Contains(t, w.Body.String(), "<Code>NoSuchKey</Code>")
	}
}
