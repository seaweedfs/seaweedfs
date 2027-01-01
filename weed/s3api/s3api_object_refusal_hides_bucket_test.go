package s3api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func readInBucket(s3a *S3ApiServer, method, bucket, object, query string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, "/"+bucket+"/"+object+"?"+query, nil)
	r = mux.SetURLVars(r, map[string]string{"bucket": bucket, "object": object})
	handler := s3a.GetObjectHandler
	if method == http.MethodHead {
		handler = s3a.HeadObjectHandler
	}
	rr := httptest.NewRecorder()
	s3a.AuthWithPublicRead(handler, s3_constants.ACTION_READ)(rr, r)
	return rr
}

// Bucket "b" exists and never had versioning, "gone" does not exist.
func TestRefusedVersionIdReadHidesBucket(t *testing.T) {
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		for _, object := range []string{"private", "missing"} {
			for _, query := range []string{"versionId=x", "versionId=x&tagging", "versionId=x&acl", "versionId=x&extract=zip"} {
				if method == http.MethodGet && (query == "versionId=x&tagging" || query == "versionId=x&acl") {
					continue // routed to other handlers
				}
				s3a, f := newAnonymousReadTestServer(t)
				f.entries["/buckets/b/private"] = anonymousReadEntry([]byte(`[]`))
				for _, bucket := range []string{"b", "gone"} {
					require.Equal(t, 403, readInBucket(s3a, method, bucket, object, query).Code, "%s %s/%s?%s", method, bucket, object, query)
				}
			}
		}
	}
}

func TestAnonymousDirectoryKeyReadOfMissingBucket(t *testing.T) {
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		for _, query := range []string{"", "versionId=x", "versionId=null"} {
			s3a, f := newAnonymousReadTestServer(t)
			for _, bucket := range []string{"b", "gone"} {
				require.Equal(t, 403, readInBucket(s3a, method, bucket, "dir/", query).Code, "%s %s?%s", method, bucket, query)
			}
			s3a.iam.identityAnonymous = &Identity{Name: s3_constants.AccountAnonymousId, Actions: []Action{s3_constants.ACTION_READ}}
			require.Equal(t, 404, readInBucket(s3a, method, "gone", "dir/", query).Code, "%s ?%s", method, query)

			f.lookupErr = status.Error(codes.Unavailable, "filer is down")
			require.Equal(t, 500, readInBucket(s3a, method, "other", "dir/", query).Code, "%s ?%s", method, query)
		}
	}
}

func TestPermittedVersionIdReadOfUnversionedBucket(t *testing.T) {
	const allow = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObjectVersion","Resource":"arn:aws:s3:::b/*"}]}`
	const deny = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:GetObjectVersion","Resource":"arn:aws:s3:::b/*"}]}`
	for _, tc := range []struct {
		name         string
		publicBucket bool
		policy       string
		identity     *Identity
		want         int
	}{
		{"public bucket", true, "", nil, 400},
		{"policy allows the version", false, allow, nil, 400},
		{"anonymous identity reads", false, "", &Identity{Name: s3_constants.AccountAnonymousId, Actions: []Action{s3_constants.ACTION_READ}}, 400},
		{"policy denies the version", true, deny, nil, 403},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a, _ := newAnonymousReadTestServer(t)
			config, _ := s3a.getBucketConfig("b")
			config.IsPublicRead = tc.publicBucket
			s3a.iam.identityAnonymous = tc.identity
			if tc.policy != "" {
				require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", tc.policy))
			}
			for _, method := range []string{http.MethodGet, http.MethodHead} {
				for _, object := range []string{"k", "dir/"} {
					require.Equal(t, tc.want, readInBucket(s3a, method, "b", object, "versionId=x").Code, "%s %s", method, object)
				}
			}
		})
	}
}
