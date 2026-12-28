package s3api

import (
	"encoding/xml"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/s3api/lifecycle_xml"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetBucketLifecycleConfigurationHandlerUsesStoredLifecycleConfig(t *testing.T) {
	const bucket = "cleanup-test-net"
	const lifecycleXML = `<?xml version="1.0" encoding="UTF-8"?><LifecycleConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Rule><Filter></Filter><ID>rotation</ID><Expiration><Days>1</Days></Expiration><Status>Enabled</Status></Rule></LifecycleConfiguration>`

	s3a := newTestS3ApiServerWithMemoryIAM(t, nil)
	s3a.option = &S3ApiServerOption{BucketsPath: "/buckets"}
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set(bucket, &BucketConfig{
		Name:                       bucket,
		LifecycleXML:               []byte(lifecycleXML),
		LifecycleTransitionMinSize: "varies_by_storage_class",
	})

	req := httptest.NewRequest(http.MethodGet, "/"+bucket+"?lifecycle", nil)
	req = mux.SetURLVars(req, map[string]string{"bucket": bucket})
	resp := httptest.NewRecorder()

	s3a.GetBucketLifecycleConfigurationHandler(resp, req)

	require.Equal(t, http.StatusOK, resp.Code)
	assert.Equal(t, "varies_by_storage_class", resp.Header().Get(bucketLifecycleTransitionMinimumObjectSizeHeader))
	assert.Equal(t, lifecycleXML, resp.Body.String())
}

func TestGetBucketLifecycleConfigurationHandlerDefaultsTransitionMinimumObjectSize(t *testing.T) {
	const bucket = "cleanup-test-net"
	const lifecycleXML = `<?xml version="1.0" encoding="UTF-8"?><LifecycleConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Rule><Filter></Filter><ID>rotation</ID><Expiration><Days>1</Days></Expiration><Status>Enabled</Status></Rule></LifecycleConfiguration>`

	s3a := newTestS3ApiServerWithMemoryIAM(t, nil)
	s3a.option = &S3ApiServerOption{BucketsPath: "/buckets"}
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set(bucket, &BucketConfig{
		Name:         bucket,
		LifecycleXML: []byte(lifecycleXML),
	})

	req := httptest.NewRequest(http.MethodGet, "/"+bucket+"?lifecycle", nil)
	req = mux.SetURLVars(req, map[string]string{"bucket": bucket})
	resp := httptest.NewRecorder()

	s3a.GetBucketLifecycleConfigurationHandler(resp, req)

	require.Equal(t, http.StatusOK, resp.Code)
	assert.Equal(t, defaultLifecycleTransitionMinimumObjectSize, resp.Header().Get(bucketLifecycleTransitionMinimumObjectSizeHeader))
	assert.Equal(t, lifecycleXML, resp.Body.String())
}

func TestPutBucketLifecycleConfigurationHandlerRejectsOversizedBody(t *testing.T) {
	const bucket = "cleanup-test-net"

	s3a := newTestS3ApiServerWithMemoryIAM(t, nil)
	s3a.option = &S3ApiServerOption{BucketsPath: "/buckets"}
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set(bucket, &BucketConfig{Name: bucket})

	req := httptest.NewRequest(http.MethodPut, "/"+bucket+"?lifecycle", strings.NewReader(strings.Repeat("x", maxBucketLifecycleConfigurationSize+1)))
	req = mux.SetURLVars(req, map[string]string{"bucket": bucket})
	resp := httptest.NewRecorder()

	s3a.PutBucketLifecycleConfigurationHandler(resp, req)

	require.Equal(t, s3err.GetAPIError(s3err.ErrEntityTooLarge).HTTPStatusCode, resp.Code)
	assert.Contains(t, resp.Body.String(), "<Code>EntityTooLarge</Code>")
}

func TestPutBucketLifecycleConfigurationHandlerMapsReadErrorsToInvalidRequest(t *testing.T) {
	const bucket = "cleanup-test-net"

	s3a := newTestS3ApiServerWithMemoryIAM(t, nil)
	s3a.option = &S3ApiServerOption{BucketsPath: "/buckets"}
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set(bucket, &BucketConfig{Name: bucket})

	req := httptest.NewRequest(http.MethodPut, "/"+bucket+"?lifecycle", nil)
	req = mux.SetURLVars(req, map[string]string{"bucket": bucket})
	req.Body = failingReadCloser{err: errors.New("read failed")}
	resp := httptest.NewRecorder()

	s3a.PutBucketLifecycleConfigurationHandler(resp, req)

	require.Equal(t, s3err.GetAPIError(s3err.ErrInvalidRequest).HTTPStatusCode, resp.Code)
	assert.Contains(t, resp.Body.String(), "<Code>InvalidRequest</Code>")
}

type failingReadCloser struct {
	err error
}

func (f failingReadCloser) Read(_ []byte) (int, error) {
	return 0, f.err
}

func (f failingReadCloser) Close() error {
	return nil
}

func TestValidateLifecycleRules(t *testing.T) {
	const expire = `<Expiration><Days>1</Days></Expiration>`
	rule := func(id, status, action string) string {
		return "<Rule><ID>" + id + "</ID><Status>" + status + "</Status><Filter/>" + action + "</Rule>"
	}
	enabled := func(action string) string { return rule("a", "Enabled", action) }
	filtered := func(filter string) string { return "<Rule><Status>Enabled</Status>" + filter + expire + "</Rule>" }
	const tagA, tagB = `<Tag><Key>a</Key><Value>1</Value></Tag>`, `<Tag><Key>b</Key><Value>2</Value></Tag>`

	for _, tc := range []struct {
		name, rules string
		want        s3err.ErrorCode
	}{
		{"days", enabled(expire), s3err.ErrNone},
		{"date", enabled(`<Expiration><Date>2030-01-01T00:00:00Z</Date></Expiration>`), s3err.ErrNone},
		{"delete marker", enabled(`<Expiration><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker></Expiration>`), s3err.ErrNone},
		{"noncurrent", enabled(`<NoncurrentVersionExpiration><NoncurrentDays>1</NoncurrentDays></NoncurrentVersionExpiration>`), s3err.ErrNone},
		{"abort upload", enabled(`<AbortIncompleteMultipartUpload><DaysAfterInitiation>1</DaysAfterInitiation></AbortIncompleteMultipartUpload>`), s3err.ErrNone},
		{"disabled", rule("a", "Disabled", expire), s3err.ErrNone},
		{"two rules without id", rule("", "Enabled", expire) + rule("", "Enabled", expire), s3err.ErrNone},
		{"no rules", "", s3err.ErrMalformedXML},
		{"status case", rule("a", "enabled", expire), s3err.ErrMalformedXML},
		{"duplicate id", enabled(expire) + enabled(expire), s3err.ErrInvalidArgument},
		{"longest id", rule(strings.Repeat("a", 255), "Enabled", expire), s3err.ErrNone},
		{"id too long", rule(strings.Repeat("a", 256), "Enabled", expire), s3err.ErrInvalidArgument},
		{"longest id of two-byte characters", rule(strings.Repeat("é", 255), "Enabled", expire), s3err.ErrNone},
		{"no action", enabled(""), s3err.ErrInvalidRequest},
		{"zero days", enabled(`<Expiration><Days>0</Days></Expiration>`), s3err.ErrInvalidArgument},
		{"negative days", enabled(`<Expiration><Days>-1</Days></Expiration>`), s3err.ErrInvalidArgument},
		{"zero days with a delete marker", enabled(`<Expiration><Days>0</Days><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker></Expiration>`), s3err.ErrInvalidArgument},
		{"date not at midnight", enabled(`<Expiration><Date>2030-01-01T12:00:00Z</Date></Expiration>`), s3err.ErrInvalidArgument},
		{"date at midnight in another zone", enabled(`<Expiration><Date>2030-01-01T00:00:00+08:00</Date></Expiration>`), s3err.ErrInvalidArgument},
		{"days with a delete marker", enabled(`<Expiration><Days>1</Days><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker></Expiration>`), s3err.ErrInvalidArgument},
		{"date with a delete marker", enabled(`<Expiration><Date>2030-01-01T00:00:00Z</Date><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker></Expiration>`), s3err.ErrInvalidArgument},
		{"days with a false delete marker", enabled(`<Expiration><Days>1</Days><ExpiredObjectDeleteMarker>false</ExpiredObjectDeleteMarker></Expiration>`), s3err.ErrNone},
		{"days and date", enabled(`<Expiration><Days>1</Days><Date>2030-01-01T00:00:00Z</Date></Expiration>`), s3err.ErrMalformedXML},
		{"zero noncurrent days", enabled(`<NoncurrentVersionExpiration><NoncurrentDays>0</NoncurrentDays></NoncurrentVersionExpiration>`), s3err.ErrInvalidArgument},
		{"noncurrent versions to keep", enabled(`<NoncurrentVersionExpiration><NewerNoncurrentVersions>1</NewerNoncurrentVersions></NoncurrentVersionExpiration>`), s3err.ErrNone},
		{"most noncurrent versions to keep", enabled(`<NoncurrentVersionExpiration><NoncurrentDays>1</NoncurrentDays><NewerNoncurrentVersions>100</NewerNoncurrentVersions></NoncurrentVersionExpiration>`), s3err.ErrNone},
		{"too many noncurrent versions to keep", enabled(`<NoncurrentVersionExpiration><NoncurrentDays>1</NoncurrentDays><NewerNoncurrentVersions>101</NewerNoncurrentVersions></NoncurrentVersionExpiration>`), s3err.ErrInvalidArgument},
		{"negative noncurrent versions to keep", enabled(`<NoncurrentVersionExpiration><NewerNoncurrentVersions>-1</NewerNoncurrentVersions></NoncurrentVersionExpiration>`), s3err.ErrInvalidArgument},
		{"zero days after initiation", enabled(`<AbortIncompleteMultipartUpload><DaysAfterInitiation>0</DaysAfterInitiation></AbortIncompleteMultipartUpload>`), s3err.ErrInvalidArgument},

		{"empty filter", filtered(`<Filter></Filter>`), s3err.ErrNone},
		{"empty filter prefix", filtered(`<Filter><Prefix/></Filter>`), s3err.ErrNone},
		{"rule prefix without a filter", filtered(`<Prefix>logs/</Prefix>`), s3err.ErrNone},
		{"one tag", filtered(`<Filter>` + tagA + `</Filter>`), s3err.ErrNone},
		{"size above zero", filtered(`<Filter><ObjectSizeGreaterThan>0</ObjectSizeGreaterThan></Filter>`), s3err.ErrNone},
		{"and", filtered(`<Filter><And><Prefix>logs/</Prefix>` + tagA + tagB + `<ObjectSizeGreaterThan>1</ObjectSizeGreaterThan><ObjectSizeLessThan>9</ObjectSizeLessThan></And></Filter>`), s3err.ErrNone},
		{"prefix and tag without and", filtered(`<Filter><Prefix>logs/</Prefix>` + tagA + `</Filter>`), s3err.ErrMalformedXML},
		{"two tags without and", filtered(`<Filter>` + tagA + tagB + `</Filter>`), s3err.ErrMalformedXML},
		{"prefix next to and", filtered(`<Filter><Prefix>logs/</Prefix><And>` + tagA + `</And></Filter>`), s3err.ErrMalformedXML},
		{"size bounds without and", filtered(`<Filter><ObjectSizeGreaterThan>1</ObjectSizeGreaterThan><ObjectSizeLessThan>9</ObjectSizeLessThan></Filter>`), s3err.ErrMalformedXML},
		{"two filters", filtered(`<Filter><Prefix>logs/</Prefix></Filter><Filter></Filter>`), s3err.ErrMalformedXML},
		{"negative size", filtered(`<Filter><ObjectSizeGreaterThan>-1</ObjectSizeGreaterThan></Filter>`), s3err.ErrMalformedXML},
		{"size below zero", filtered(`<Filter><ObjectSizeLessThan>0</ObjectSizeLessThan></Filter>`), s3err.ErrMalformedXML},
		{"size below zero in and", filtered(`<Filter><And><Prefix>logs/</Prefix><ObjectSizeLessThan>0</ObjectSizeLessThan></And></Filter>`), s3err.ErrMalformedXML},
		{"empty size range", filtered(`<Filter><And><ObjectSizeGreaterThan>9</ObjectSizeGreaterThan><ObjectSizeLessThan>9</ObjectSizeLessThan></And></Filter>`), s3err.ErrMalformedXML},
		{"rule prefix beside an empty filter prefix", filtered(`<Prefix>logs/</Prefix><Filter><Prefix></Prefix></Filter>`), s3err.ErrNone},
		{"empty rule prefix beside a filter prefix", filtered(`<Prefix/><Filter><Prefix>logs/</Prefix></Filter>`), s3err.ErrNone},
		{"rule prefix beside a filter prefix", filtered(`<Prefix>logs/a/</Prefix><Filter><Prefix>a/</Prefix></Filter>`), s3err.ErrMalformedXML},
		{"rule prefix beside a tag filter", filtered(`<Prefix>logs/</Prefix><Filter>` + tagA + `</Filter>`), s3err.ErrMalformedXML},
		{"rule prefix beside a lower bound of 0", filtered(`<Prefix>logs/</Prefix><Filter><ObjectSizeGreaterThan>0</ObjectSizeGreaterThan></Filter>`), s3err.ErrMalformedXML},
		{"two prefixes in and", filtered(`<Filter><And><Prefix>logs/</Prefix><Prefix></Prefix></And></Filter>`), s3err.ErrMalformedXML},
		{"two lower bounds in and", filtered(`<Filter><And><ObjectSizeGreaterThan>9</ObjectSizeGreaterThan><ObjectSizeGreaterThan>1</ObjectSizeGreaterThan></And></Filter>`), s3err.ErrMalformedXML},
		{"two upper bounds in and", filtered(`<Filter><And><ObjectSizeLessThan>9</ObjectSizeLessThan><ObjectSizeLessThan>99</ObjectSizeLessThan></And></Filter>`), s3err.ErrMalformedXML},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var config lifecycle_xml.Lifecycle
			require.NoError(t, xml.Unmarshal([]byte("<LifecycleConfiguration>"+tc.rules+"</LifecycleConfiguration>"), &config))
			assert.Equal(t, tc.want, validateLifecycleRules(config.Rules))
		})
	}
}

// The admin UI and the rules GET returns are written in the canonical form.
func TestValidateLifecycleRulesTakesCanonicalFilters(t *testing.T) {
	for name, rule := range map[string]s3lifecycle.Rule{
		"no filter":   {},
		"prefix":      {Prefix: "logs/"},
		"one tag":     {FilterTags: map[string]string{"a": "1"}},
		"one bound":   {FilterSizeLessThan: 9},
		"everything":  {Prefix: "logs/", FilterTags: map[string]string{"a": "1", "b": "2"}, FilterSizeGreaterThan: 1, FilterSizeLessThan: 9},
		"size range":  {FilterSizeGreaterThan: 1, FilterSizeLessThan: 9},
		"prefix, tag": {Prefix: "logs/", FilterTags: map[string]string{"a": "1"}},
		"no empties":  {FilterSizeGreaterThanZero: true},
		"and empties": {Prefix: "logs/", FilterSizeGreaterThanZero: true},
	} {
		rule.ID, rule.Status, rule.ExpirationDays = "r", s3lifecycle.StatusEnabled, 1
		body, err := lifecycle_xml.MarshalCanonical([]*s3lifecycle.Rule{&rule})
		require.NoError(t, err, name)
		var config lifecycle_xml.Lifecycle
		require.NoError(t, xml.Unmarshal(body, &config), name)
		assert.Equal(t, s3err.ErrNone, validateLifecycleRules(config.Rules), "%s: %s", name, body)
	}
}

func TestPutBucketLifecycleConfigurationHandlerRejectsInvalidRules(t *testing.T) {
	const bucket = "cleanup-test-net"

	s3a := newTestS3ApiServerWithMemoryIAM(t, nil)
	s3a.option = &S3ApiServerOption{BucketsPath: "/buckets"}
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set(bucket, &BucketConfig{Name: bucket})

	body := "<LifecycleConfiguration><Rule><Status>Enabled</Status><Filter/></Rule></LifecycleConfiguration>"
	req := httptest.NewRequest(http.MethodPut, "/"+bucket+"?lifecycle", strings.NewReader(body))
	req = mux.SetURLVars(req, map[string]string{"bucket": bucket})
	resp := httptest.NewRecorder()

	s3a.PutBucketLifecycleConfigurationHandler(resp, req)

	require.Equal(t, http.StatusBadRequest, resp.Code, "body: %s", resp.Body.String())
	assert.Contains(t, resp.Body.String(), "<Code>InvalidRequest</Code>")
}
