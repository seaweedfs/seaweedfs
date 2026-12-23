package s3api

import (
	"context"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

func TestNormalizeQuotaUnit(t *testing.T) {
	tests := []struct {
		input string
		want  string
		err   bool
	}{
		{"", "B", false},
		{"B", "B", false},
		{"b", "B", false},
		{"KB", "KB", false},
		{"kb", "KB", false},
		{"MB", "MB", false},
		{"mb", "MB", false},
		{"GB", "GB", false},
		{"gb", "GB", false},
		{"TB", "TB", false},
		{"tb", "TB", false},
		{"PB", "", true},
		{"invalid", "", true},
	}
	for _, tc := range tests {
		t.Run(tc.input, func(t *testing.T) {
			got, err := normalizeQuotaUnit(tc.input)
			if tc.err && err == nil {
				t.Errorf("expected error for %q, got nil", tc.input)
			}
			if !tc.err && err != nil {
				t.Errorf("unexpected error for %q: %v", tc.input, err)
			}
			if got != tc.want {
				t.Errorf("normalizeQuotaUnit(%q) = %q, want %q", tc.input, got, tc.want)
			}
		})
	}
}

func TestConvertQuotaToBytes(t *testing.T) {
	tests := []struct {
		size    int64
		unit    string
		want    int64
		wantErr bool
	}{
		{0, "B", 0, false},
		{0, "GB", 0, false},
		{1024, "B", 1024, false},
		{1, "KB", 1024, false},
		{1, "MB", 1024 * 1024, false},
		{1, "GB", 1024 * 1024 * 1024, false},
		{1, "TB", 1024 * 1024 * 1024 * 1024, false},
		{2, "GB", 2 * 1024 * 1024 * 1024, false},
		{-1, "GB", 0, false},
		// Overflow: 8388608 TB = 2^23 * 2^40 = 2^63 which overflows int64
		{8388608, "TB", 0, true},
		// MaxInt64 KB overflows
		{math.MaxInt64, "KB", 0, true},
		// MaxInt64 B does not overflow
		{math.MaxInt64, "B", math.MaxInt64, false},
	}
	for _, tc := range tests {
		t.Run(tc.unit, func(t *testing.T) {
			got, err := convertQuotaToBytes(tc.size, tc.unit)
			if tc.wantErr && err == nil {
				t.Errorf("expected error for %d %s, got %d", tc.size, tc.unit, got)
			}
			if !tc.wantErr && err != nil {
				t.Errorf("unexpected error for %d %s: %v", tc.size, tc.unit, err)
			}
			if got != tc.want {
				t.Errorf("convertQuotaToBytes(%d, %q) = %d, want %d", tc.size, tc.unit, got, tc.want)
			}
		})
	}
}

func TestPutBucketQuotaHandler_InvalidBody(t *testing.T) {
	s3a := &S3ApiServer{}
	req := httptest.NewRequest(http.MethodPut, "/test-bucket?seaweedfs-quota", strings.NewReader("not json"))
	req = mux.SetURLVars(req, map[string]string{"bucket": "test-bucket"})
	rr := httptest.NewRecorder()
	s3a.PutBucketQuotaHandler(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for malformed body, got %d", rr.Code)
	}
}

func TestPutBucketQuotaHandler_TrailingData(t *testing.T) {
	s3a := &S3ApiServer{}
	body := `{"quota_size":100,"quota_unit":"GB","quota_enabled":true} garbage`
	req := httptest.NewRequest(http.MethodPut, "/test-bucket?seaweedfs-quota", strings.NewReader(body))
	req = mux.SetURLVars(req, map[string]string{"bucket": "test-bucket"})
	rr := httptest.NewRecorder()
	s3a.PutBucketQuotaHandler(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for trailing data, got %d: %s", rr.Code, rr.Body.String())
	}
}

func TestPutBucketQuotaHandler_EnabledWithZeroSize(t *testing.T) {
	s3a := &S3ApiServer{}
	body := `{"quota_size":0,"quota_unit":"GB","quota_enabled":true}`
	req := httptest.NewRequest(http.MethodPut, "/test-bucket?seaweedfs-quota", strings.NewReader(body))
	req = mux.SetURLVars(req, map[string]string{"bucket": "test-bucket"})
	rr := httptest.NewRecorder()
	s3a.PutBucketQuotaHandler(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for enabled quota with size=0, got %d", rr.Code)
	}
}

func TestPutBucketQuotaHandler_InvalidUnit(t *testing.T) {
	s3a := &S3ApiServer{}
	body := `{"quota_size":100,"quota_unit":"PB","quota_enabled":true}`
	req := httptest.NewRequest(http.MethodPut, "/test-bucket?seaweedfs-quota", strings.NewReader(body))
	req = mux.SetURLVars(req, map[string]string{"bucket": "test-bucket"})
	rr := httptest.NewRecorder()
	s3a.PutBucketQuotaHandler(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for invalid unit, got %d", rr.Code)
	}
}

func TestPutBucketQuotaHandler_NoBucket(t *testing.T) {
	s3a := &S3ApiServer{}
	body := `{"quota_size":100,"quota_unit":"GB","quota_enabled":true}`
	req := httptest.NewRequest(http.MethodPut, "/?seaweedfs-quota", strings.NewReader(body))
	req = mux.SetURLVars(req, map[string]string{"bucket": ""})
	rr := httptest.NewRecorder()
	s3a.PutBucketQuotaHandler(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for missing bucket, got %d", rr.Code)
	}
}

func TestGetBucketQuotaHandler_NoBucket(t *testing.T) {
	s3a := &S3ApiServer{}
	req := httptest.NewRequest(http.MethodGet, "/?seaweedfs-quota", nil)
	req = mux.SetURLVars(req, map[string]string{"bucket": ""})
	rr := httptest.NewRecorder()
	s3a.GetBucketQuotaHandler(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for missing bucket, got %d", rr.Code)
	}
}

func TestPutBucketQuotaKeepsConcurrentBucketSetting(t *testing.T) {
	entry := &filer_pb.Entry{Name: "quota-race", IsDirectory: true, Extended: map[string][]byte{}}
	rr, stored := bucketRequestOverRace(t, entry, http.MethodPut, `{"quota_size":1,"quota_unit":"MB","quota_enabled":true}`,
		func(s3a *S3ApiServer) http.HandlerFunc { return s3a.PutBucketQuotaHandler },
		func(e *filer_pb.Entry) {
			e.Extended[s3_constants.ExtVersioningKey] = []byte(s3_constants.VersioningEnabled)
		})
	require.Equal(t, http.StatusNoContent, rr.Code, rr.Body.String())
	require.Equal(t, int64(1<<20), stored.Quota)
	require.Equal(t, s3_constants.VersioningEnabled, string(stored.Extended[s3_constants.ExtVersioningKey]))
}

// laggingBucketFiler has its own store, which the owner's last write has not
// reached. It forwards an update to the owner, as a filer does.
type laggingBucketFiler struct {
	*ambiguousPutFiler
	owner *racingBucketEntryFiler
}

func (f *laggingBucketFiler) UpdateEntry(ctx context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	return f.owner.UpdateEntry(ctx, req)
}

func TestPutBucketQuotaThroughALaggingFiler(t *testing.T) {
	const bucket, key = "quota-lag", "/buckets/quota-lag"
	versioned := map[string][]byte{s3_constants.ExtVersioningKey: []byte(s3_constants.VersioningEnabled)}
	owner := &racingBucketEntryFiler{ambiguousPutFiler: &ambiguousPutFiler{entries: map[string]*filer_pb.Entry{
		key: {Name: bucket, IsDirectory: true, Extended: versioned}}}}
	lagging := &laggingBucketFiler{owner: owner, ambiguousPutFiler: &ambiguousPutFiler{entries: map[string]*filer_pb.Entry{
		key: {Name: bucket, IsDirectory: true}}}}
	ownerAddr := startFakeFiler(t, owner)
	s3a := newPutTestServer(t, startFakeFiler(t, lagging))
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, ownerAddr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{ownerAddr}, 1)

	r := httptest.NewRequest(http.MethodPut, "/"+bucket, strings.NewReader(`{"quota_size":1,"quota_unit":"MB","quota_enabled":true}`))
	rr := httptest.NewRecorder()
	s3a.PutBucketQuotaHandler(rr, mux.SetURLVars(r, map[string]string{"bucket": bucket}))
	require.Equal(t, http.StatusNoContent, rr.Code, rr.Body.String())
	require.Equal(t, int64(1<<20), owner.entries[key].Quota)
	require.Equal(t, s3_constants.VersioningEnabled, string(owner.entries[key].Extended[s3_constants.ExtVersioningKey]))
}

func TestBucketQuotaErrorCodes(t *testing.T) {
	const bucket = "quota-bucket"
	entry := &filer_pb.Entry{Name: bucket, IsDirectory: true}
	filerError := status.Error(codes.Internal, "filer store unavailable")
	get := func(s3a *S3ApiServer) http.HandlerFunc { return s3a.GetBucketQuotaHandler }
	put := func(s3a *S3ApiServer) http.HandlerFunc { return s3a.PutBucketQuotaHandler }

	for _, tc := range []struct {
		name     string
		method   string
		handler  func(*S3ApiServer) http.HandlerFunc
		filer    *fakeLookupFiler
		wantCode int
		want     string
	}{
		{"put on a missing bucket", http.MethodPut, put, &fakeLookupFiler{lookupErr: filer_pb.ErrNotFound}, http.StatusNotFound, "NoSuchBucket"},
		{"put on a bucket deleted meanwhile", http.MethodPut, put, &fakeLookupFiler{entry: entry, updateErr: status.Error(codes.NotFound, "not found")}, http.StatusNotFound, "NoSuchBucket"},
		{"put while the lookup fails", http.MethodPut, put, &fakeLookupFiler{lookupErr: filerError}, http.StatusInternalServerError, "InternalError"},
		{"put while the update fails", http.MethodPut, put, &fakeLookupFiler{entry: entry, updateErr: filerError}, http.StatusInternalServerError, "InternalError"},
		{"get on a missing bucket", http.MethodGet, get, &fakeLookupFiler{lookupErr: filer_pb.ErrNotFound}, http.StatusNotFound, "NoSuchBucket"},
		{"get while the lookup fails", http.MethodGet, get, &fakeLookupFiler{lookupErr: filerError}, http.StatusInternalServerError, "InternalError"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, body := writeSubresource(t, tc.filer, tc.method, bucket, `{"quota_size":1,"quota_unit":"MB","quota_enabled":true}`, tc.handler)
			require.Equal(t, tc.wantCode, code, body)
			require.Contains(t, body, tc.want)
		})
	}
}

func TestPutBucketQuotaStoresNothingOnceAborted(t *testing.T) {
	const bucket, key = "quota-revoked", "/buckets/quota-revoked"
	filerImpl := &ambiguousPutFiler{entries: map[string]*filer_pb.Entry{key: {Name: bucket, IsDirectory: true}}}
	s3a := newPutTestServer(t, startFakeFiler(t, filerImpl))
	s3a.iam = newRevokeIAM(t, revokeIdentity("bob", revokeKeyB, revokeSecretB, "Admin"))
	s3a.iam.policyEngine = NewBucketPolicyEngine()
	require.NoError(t, s3a.iam.policyEngine.engine.SetBucketPolicy(bucket,
		`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:*","Resource":["arn:aws:s3:::quota-revoked","arn:aws:s3:::quota-revoked/*"]}]}`))

	r := mux.SetURLVars(httptest.NewRequest(http.MethodPut, "/"+bucket+"?seaweedfs-quota",
		strings.NewReader(`{"quota_size":1,"quota_unit":"MB","quota_enabled":true}`)), map[string]string{"bucket": bucket})
	r.Header.Set(s3_constants.AmzAuthType, "SigV4")
	r = r.WithContext(s3_constants.SetAccessKeyIdInContext(r.Context(), revokeKeyB))
	s3a.iam.abortWhenRevoked(func(w http.ResponseWriter, r *http.Request) {
		filerImpl.beforeLookup = func(string) {
			s3a.iam.revalidateBucketInFlight(bucket)
			select {
			case <-r.Context().Done():
			case <-time.After(5 * time.Second):
				t.Error("a request denied during its lookup was not aborted")
			}
		}
		s3a.PutBucketQuotaHandler(w, r)
	}, s3a.iam.lookupByIdentityName("bob"), s3_constants.ACTION_PUT_BUCKET_QUOTA, s3a.iam.inFlightGeneration())(httptest.NewRecorder(), r)
	require.Zero(t, filerImpl.entries[key].Quota, "an aborted request must not store its quota")
}

func TestPutBucketQuotaStopsFailoverOnceAborted(t *testing.T) {
	const bucket, key = "quota-failover", "/buckets/quota-failover"
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := &ambiguousPutFiler{entries: map[string]*filer_pb.Entry{key: {Name: bucket, IsDirectory: true}},
		beforeUpdate: cancel, updateErr: status.Error(codes.Unavailable, "connection reset"), updateFailKey: key}
	second := &ambiguousPutFiler{entries: map[string]*filer_pb.Entry{key: {Name: bucket, IsDirectory: true}}}
	s3a := newPutTestServer(t, startFakeFiler(t, first), startFakeFiler(t, second))

	r := httptest.NewRequest(http.MethodPut, "/"+bucket, strings.NewReader(`{"quota_size":1,"quota_unit":"MB","quota_enabled":true}`))
	s3a.PutBucketQuotaHandler(httptest.NewRecorder(), mux.SetURLVars(r.WithContext(ctx), map[string]string{"bucket": bucket}))
	require.Len(t, first.updateConds, 1)
	require.Empty(t, second.updateConds, "an aborted request must not retry its write on another filer")
	require.Zero(t, second.entries[key].Quota)
}
