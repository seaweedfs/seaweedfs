package policy_engine

import (
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

func TestObjectLockConditionValues(t *testing.T) {
	now := time.Date(2026, 1, 10, 12, 0, 0, 0, time.UTC)
	days := func(n time.Duration) time.Time { return now.Add(n * 24 * time.Hour) }
	lockOf := func(retainUntil, remaining string) map[string][]string {
		return map[string][]string{
			objectLockModeKey:          {"GOVERNANCE"},
			objectLockRetainUntilKey:   {retainUntil},
			objectLockRemainingDaysKey: {remaining},
			objectLockLegalHoldKey:     {"ON"},
		}
	}
	none := map[string][]string{}
	for _, tc := range []struct {
		name, method, target string
		header               map[string]string
		retainUntil          time.Time
		body                 *RequestObjectLock
		want                 map[string][]string
	}{
		{name: "PutObject", method: http.MethodPut, target: "/b/o", retainUntil: days(10), want: lockOf("2026-01-20T12:00:00Z", "10")},
		{name: "a second of the ten days has passed", method: http.MethodPut, target: "/b/o", retainUntil: days(10).Add(-time.Second), want: lockOf("2026-01-20T11:59:59Z", "10")},
		{name: "a second more than ten days", method: http.MethodPut, target: "/b/o", retainUntil: days(10).Add(time.Second), want: lockOf("2026-01-20T12:00:01Z", "11")},
		{name: "a thousand years", method: http.MethodPut, target: "/b/o", retainUntil: now.AddDate(1000, 0, 0), want: lockOf("3026-01-10T12:00:00Z", "365242")},
		{name: "in the past", method: http.MethodPut, target: "/b/o", retainUntil: days(-2), want: lockOf("2026-01-08T12:00:00Z", "-2")},
		{name: "another time zone", method: http.MethodPut, target: "/b/o", retainUntil: days(1).In(time.FixedZone("", 3600)), want: lockOf("2026-01-11T12:00:00Z", "1")},
		{name: "CopyObject", method: http.MethodPut, target: "/b/o", header: map[string]string{"X-Amz-Copy-Source": "/b/src"}, retainUntil: days(1), want: lockOf("2026-01-11T12:00:00Z", "1")},
		{name: "CreateMultipartUpload", method: http.MethodPost, target: "/b/o?uploads", retainUntil: days(1), want: lockOf("2026-01-11T12:00:00Z", "1")},
		// These do not store the headers.
		{name: "UploadPart", method: http.MethodPut, target: "/b/o?partNumber=1&uploadId=u", retainUntil: days(1), want: none},
		{name: "CompleteMultipartUpload", method: http.MethodPost, target: "/b/o?uploadId=u", retainUntil: days(1), want: none},
		{name: "upload of a mount", method: http.MethodPost, target: "/b/o?" + s3_constants.MountSSES3CollectionQuery + "=b", retainUntil: days(1), want: none},
		{name: "GetObject", method: http.MethodGet, target: "/b/o", retainUntil: days(1), want: none},
		{name: "PutObjectRetention with headers", method: http.MethodPut, target: "/b/o?retention", retainUntil: days(1), want: none},

		{name: "PutObjectRetention", method: http.MethodPut, target: "/b/o?retention", retainUntil: days(1),
			body: &RequestObjectLock{Mode: "COMPLIANCE", RetainUntilDate: days(100)},
			want: map[string][]string{objectLockModeKey: {"COMPLIANCE"}, objectLockRetainUntilKey: {"2026-04-20T12:00:00Z"}, objectLockRemainingDaysKey: {"100"}}},
		{name: "PutObjectLegalHold", method: http.MethodPut, target: "/b/o?legal-hold",
			body: &RequestObjectLock{LegalHold: "OFF"},
			want: map[string][]string{objectLockLegalHoldKey: {"OFF"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(tc.method, tc.target, nil)
			for k, v := range tc.header {
				r.Header.Set(k, v)
			}
			r.Header.Set(s3_constants.AmzObjectLockMode, "GOVERNANCE")
			r.Header.Set(s3_constants.AmzObjectLockRetainUntilDate, tc.retainUntil.Format(time.RFC3339))
			r.Header.Set(s3_constants.AmzObjectLockLegalHold, "ON")
			r = r.WithContext(WithRequestTime(r.Context(), now))
			if tc.body != nil {
				r = r.WithContext(WithRequestObjectLock(r.Context(), *tc.body))
			}
			values := RequestConditionValues(r)
			maps.DeleteFunc(values, func(key string, _ []string) bool {
				return key != objectLockModeKey && key != objectLockRetainUntilKey && key != objectLockRemainingDaysKey && key != objectLockLegalHoldKey
			})
			assert.Equal(t, tc.want, values)
		})
	}
}

// Only a request that selects a version by its query has a value for s3:VersionId.
func TestVersionIdConditionValue(t *testing.T) {
	for _, tc := range []struct {
		method, target string
		want           []string
	}{
		{http.MethodGet, "/b/o?versionId=v1", []string{"v1"}},
		{http.MethodHead, "/b/o?versionId=v1", []string{"v1"}},
		{http.MethodDelete, "/b/o?versionId=v1", []string{"v1"}},
		{http.MethodPut, "/b/o?tagging&versionId=v1", []string{"v1"}},
		{http.MethodPut, "/b/o?acl&versionId=v1", []string{"v1"}},
		{http.MethodPut, "/b/o?retention&versionId=v1", []string{"v1"}},
		{http.MethodPut, "/b/o?legal-hold&versionId=v1", []string{"v1"}},
		{http.MethodGet, "/b/o", nil},
		{http.MethodPut, "/b/o?versionId=v1", nil}, // PutObject and CopyObject
		{http.MethodPost, "/b/o?uploads&versionId=v1", nil},
		{http.MethodPut, "/b/o?partNumber=1&uploadId=u&tagging&versionId=v1", nil},
		{http.MethodPut, "/b/o?partNumber=x&uploadId=u&tagging&versionId=v1", []string{"v1"}}, // PutObjectTagging
		{http.MethodPut, "/b/o?renameObject&acl&versionId=v1", nil},
		{http.MethodPut, "/b/o?renameObject&tagging&versionId=v1", []string{"v1"}}, // PutObjectTagging
		{http.MethodGet, "/b/o?part&uploadId=u&partNumber=1&versionId=v1", nil},
		{http.MethodDelete, "/b/o?uploadId=u&versionId=v1", nil},
		{http.MethodPost, "/b?delete&versionId=v1", nil},
	} {
		r := httptest.NewRequest(tc.method, tc.target, nil)
		assert.Equal(t, tc.want, RequestConditionValues(r)["s3:VersionId"], tc.method+" "+tc.target)
		r = r.WithContext(WithRequestVersionId(r.Context(), "v2"))
		assert.Equal(t, []string{"v2"}, RequestConditionValues(r)["s3:VersionId"], "a key of the body")
	}
}
