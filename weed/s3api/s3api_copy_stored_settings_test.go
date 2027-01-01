package s3api

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// A policy for s3:PutObject decides on a copy with the tags, the metadata and the storage
// class that the copy has, also those that it takes from its source.
func TestCopyIsDecidedOnWhatItStores(t *testing.T) {
	util_http.InitGlobalHttpClient()
	const (
		allow     = `{"Effect":"Allow","Principal":"*","Action":["s3:GetObject","s3:PutObject","s3:PutObjectTagging"],"Resource":"arn:aws:s3:::vault/*"`
		denyWrite = allow + `},{"Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::vault/copy*","Condition":`
		denyTag   = denyWrite + `{"StringEquals":{"s3:RequestObjectTag/classification":"public"}}`
		denyKeys  = denyWrite + `{"ForAnyValue:StringEquals":{"s3:RequestObjectTagKeys":"classification"}}`
		denyMeta  = denyWrite + `{"StringEquals":{"s3:x-amz-meta-team":"red"}}`
		denyClass = denyWrite + `{"StringEquals":{"s3:x-amz-storage-class":"STANDARD_IA"}}`
		needMeta  = allow + `,"Condition":{"StringEquals":{"s3:x-amz-meta-team":"blue"}}`
	)
	replaceTags := map[string]string{s3_constants.AmzObjectTaggingDirective: DirectiveReplace}
	replaceMeta := map[string]string{s3_constants.AmzUserMetaDirective: DirectiveReplace, "X-Amz-Meta-Team": "blue"}
	for _, tc := range []struct {
		name, policy, source, key string
		headers                   map[string]string
		defaultClass              string
		want                      int
	}{
		{name: "tag", policy: denyTag, source: "full", want: http.StatusForbidden},
		{name: "tag, onto a directory marker", policy: denyTag, source: "full", key: "copy/", want: http.StatusForbidden},
		{name: "tag keys", policy: denyKeys, source: "full", want: http.StatusForbidden},
		{name: "tag, source without tags", policy: denyTag, source: "plain", want: http.StatusOK},
		{name: "tag, dropped", policy: denyTag, source: "full", headers: replaceTags, want: http.StatusOK},
		{name: "metadata", policy: denyMeta, source: "full", want: http.StatusForbidden},
		{name: "metadata, source without any", policy: denyMeta, source: "plain", want: http.StatusOK},
		{name: "metadata, replaced", policy: denyMeta, source: "full", headers: replaceMeta, want: http.StatusOK},
		{name: "storage class", policy: denyClass, source: "full", want: http.StatusForbidden},
		{name: "storage class, source without one", policy: denyClass, source: "plain", want: http.StatusOK},
		{name: "storage class, set by the copy", policy: denyClass, source: "full", headers: map[string]string{s3_constants.AmzStorageClass: "STANDARD"}, want: http.StatusOK},
		{name: "storage class, default of the bucket", policy: denyClass, source: "full", defaultClass: "STANDARD", want: http.StatusOK},
		{name: "metadata the policy asks for", policy: needMeta, source: "plain", headers: replaceMeta, want: http.StatusOK},
		{name: "metadata the policy asks for, sent and not stored", policy: needMeta, source: "plain", headers: map[string]string{"X-Amz-Meta-Team": "blue"}, want: http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			full := taggedEntry("full", "public")
			full.Extended["X-Amz-Meta-Team"] = []byte("red")
			full.Extended[s3_constants.AmzStorageClass] = []byte("STANDARD_IA")
			filer := &ambiguousPutFiler{volume: startFakeVolumeServer(t), apply: true, entries: map[string]*filer_pb.Entry{
				"/buckets/source/full":  full,
				"/buckets/source/plain": taggedEntry("plain", ""),
			}}
			addr := startFakeFiler(t, filer)
			s3a := newPutTestServer(t, addr)
			s3a.policyEngine = NewBucketPolicyEngine()
			s3a.iam = &IdentityAccessManagement{isAuthEnabled: true, policyEngine: s3a.policyEngine}
			s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
			s3a.bucketConfigCache.Set("vault", &BucketConfig{Name: "vault", DefaultStorageClass: tc.defaultClass})
			s3a.bucketConfigCache.Set("source", &BucketConfig{Name: "source"})
			s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
			s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)
			require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("vault", `{"Version":"2012-10-17","Statement":[`+tc.policy+`}]}`))
			bob := &Identity{Name: "bob", Account: &AccountAdmin, Actions: []Action{"Read:source"}}

			key := tc.key
			if key == "" {
				key = "copy"
			}
			r := httptest.NewRequest(http.MethodPut, "/vault/"+key, nil)
			r.Header.Set("X-Amz-Copy-Source", "/source/"+tc.source)
			for name, value := range tc.headers {
				r.Header.Set(name, value)
			}
			r = mux.SetURLVars(r, map[string]string{"bucket": "vault", "object": key})
			r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), bob))
			if code := s3a.iam.authorizeRequest(r, bob, s3_constants.ACTION_WRITE); code != s3err.ErrNone {
				require.Equal(t, tc.want, s3err.GetAPIError(code).HTTPStatusCode)
				return
			}
			rec := httptest.NewRecorder()
			s3a.CopyObjectHandler(rec, r)

			require.Equal(t, tc.want, rec.Code, rec.Body.String())
			filer.mu.Lock()
			defer filer.mu.Unlock()
			assert.Equal(t, tc.want == http.StatusOK, filer.entries["/buckets/vault/copy"] != nil)
		})
	}
}
