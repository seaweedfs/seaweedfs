package iceberg

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type stubVendor struct {
	credentials *VendedCredentials
	err         error
	gotBucket   string
	gotPrefix   string
	gotcaller   string
	gotReadOnly bool
	gotSeconds  int64
}

func (v *stubVendor) VendTableCredentials(_ context.Context, principal, bucket, prefix string, readOnly bool, requestedSeconds int64) (*VendedCredentials, error) {
	v.gotcaller, v.gotBucket, v.gotPrefix, v.gotReadOnly, v.gotSeconds = principal, bucket, prefix, readOnly, requestedSeconds
	return v.credentials, v.err
}

func vendingServer(vendor CredentialVendor) *Server {
	s := &Server{s3Endpoint: "http://s3.example:8333"}
	s.SetCredentialVendor(vendor)
	return s
}

func TestBuildFileIOConfigVendingVendsScopedCredentials(t *testing.T) {
	expiry := time.Now().Add(time.Hour).Truncate(time.Millisecond)
	vendor := &stubVendor{credentials: &VendedCredentials{
		AccessKeyID:     "ASIAEXAMPLE",
		SecretAccessKey: "secret",
		SessionToken:    "token",
		Expiration:      expiry,
	}}
	s := vendingServer(vendor)

	r := httptest.NewRequest("GET", "/v1/namespaces/ns/tables/t", nil)
	r.Header.Set(accessDelegationHeader, "vended-credentials")

	config, storageCredentials := s.buildFileIOConfig(r, "s3://warehouse/ns/t", nil)

	if vendor.gotBucket != "warehouse" || vendor.gotPrefix != "ns/t" {
		t.Errorf("vendor called with bucket=%q prefix=%q, want warehouse and ns/t", vendor.gotBucket, vendor.gotPrefix)
	}
	if config["s3.access-key-id"] != "ASIAEXAMPLE" || config["s3.secret-access-key"] != "secret" || config["s3.session-token"] != "token" {
		t.Errorf("config missing vended credentials: %v", config)
	}
	if config["s3.endpoint"] != "http://s3.example:8333" {
		t.Errorf("config missing the endpoint the credentials are for: %v", config)
	}
	if len(storageCredentials) != 1 {
		t.Fatalf("storage-credentials = %d entries, want 1", len(storageCredentials))
	}
	if storageCredentials[0].Prefix != "s3://warehouse/ns/t" {
		t.Errorf("storage credential prefix = %q", storageCredentials[0].Prefix)
	}
	if storageCredentials[0].Config["s3.session-token"] != "token" {
		t.Errorf("storage credential is missing the session token: %v", storageCredentials[0].Config)
	}
}

// Without a vendor the response must stay silent about the endpoint too: a
// client that asked for vended credentials would otherwise drop its own and
// start sending unsigned requests.
func TestBuildFileIOConfigVendingWithoutVendorSaysNothing(t *testing.T) {
	s := &Server{s3Endpoint: "http://s3.example:8333"}
	r := httptest.NewRequest("GET", "/v1/namespaces/ns/tables/t", nil)
	r.Header.Set(accessDelegationHeader, "vended-credentials")

	config, storageCredentials := s.buildFileIOConfig(r, "s3://warehouse/ns/t", nil)
	if len(config) != 0 || storageCredentials != nil {
		t.Errorf("config = %v, storage-credentials = %v, want both empty", config, storageCredentials)
	}
}

func TestBuildFileIOConfigVendingFallsBackWhenVendingFails(t *testing.T) {
	s := vendingServer(&stubVendor{err: errors.New("no role configured")})
	r := httptest.NewRequest("GET", "/v1/namespaces/ns/tables/t", nil)
	r.Header.Set(accessDelegationHeader, "vended-credentials")

	config, storageCredentials := s.buildFileIOConfig(r, "s3://warehouse/ns/t", nil)
	if len(config) != 0 || storageCredentials != nil {
		t.Errorf("config = %v, storage-credentials = %v, want both empty", config, storageCredentials)
	}
}

// The vend stays read-only unless the caller proved write authority: a nil
// or false canWrite must reach the vendor as readOnly.
func TestBuildFileIOConfigVendingReadOnlyUnlessCanWrite(t *testing.T) {
	vendor := &stubVendor{credentials: &VendedCredentials{AccessKeyID: "ASIAEXAMPLE"}}
	s := vendingServer(vendor)

	r := httptest.NewRequest("GET", "/v1/namespaces/ns/tables/t", nil)
	r.Header.Set(accessDelegationHeader, "vended-credentials")

	s.buildFileIOConfig(r, "s3://warehouse/ns/t", nil)
	if !vendor.gotReadOnly {
		t.Error("vendCredentials() passed readOnly=false for a nil canWrite, want readOnly=true")
	}
	s.buildFileIOConfig(r, "s3://warehouse/ns/t", func() (bool, bool) { return true, false })
	if !vendor.gotReadOnly {
		t.Error("vendCredentials() passed readOnly=false for canWrite=false, want readOnly=true")
	}
	s.buildFileIOConfig(r, "s3://warehouse/ns/t", func() (bool, bool) { return true, true })
	if vendor.gotReadOnly {
		t.Error("vendCredentials() passed readOnly=true for canWrite=true, want readOnly=false")
	}
}

// A client that did not ask for delegation keeps the plain endpoint config and
// must never be handed credentials.
func TestBuildFileIOConfigVendingWithoutDelegationHeader(t *testing.T) {
	vendor := &stubVendor{credentials: &VendedCredentials{AccessKeyID: "ASIAEXAMPLE"}}
	s := vendingServer(vendor)

	r := httptest.NewRequest("GET", "/v1/namespaces/ns/tables/t", nil)
	config, storageCredentials := s.buildFileIOConfig(r, "s3://warehouse/ns/t", nil)

	if _, vended := config["s3.access-key-id"]; vended {
		t.Errorf("credentials vended without the delegation header: %v", config)
	}
	if config["s3.endpoint"] != "http://s3.example:8333" {
		t.Errorf("config = %v, want the endpoint", config)
	}
	if storageCredentials != nil {
		t.Errorf("storage-credentials = %v, want none", storageCredentials)
	}
	if vendor.gotBucket != "" {
		t.Errorf("vendor was called for a request that did not ask for delegation")
	}
}

// The credential duration header reaches the vendor as a positive whole number
// of seconds; anything else is no request at all (0: the configured lifetime),
// never an error, so a client that never sends it sees no change.
func TestCredentialDurationHeaderReachesTheVendor(t *testing.T) {
	for _, tc := range []struct {
		header string
		set    bool
		want   int64
	}{
		{"", false, 0},
		{"60", true, 60},
		{" 120 ", true, 120},
		{"7200", true, 7200},
		{"", true, 0},
		{"0", true, 0},
		{"000", true, 0},
		{"-60", true, 0},
		{"+60", true, 0},
		{"60s", true, 0},
		{"6e1", true, 0},
		{"60.5", true, 0},
		{"0x3c", true, 0},
		{"9223372036854775808", true, 0},
		{"99999999999999999999999", true, 0},
	} {
		vendor := &stubVendor{credentials: &VendedCredentials{AccessKeyID: "ASIAEXAMPLE", SecretAccessKey: "secret", SessionToken: "token"}}
		s := vendingServer(vendor)
		r := httptest.NewRequest("GET", "/v1/namespaces/ns/tables/t", nil)
		r.Header.Set(accessDelegationHeader, "vended-credentials")
		if tc.set {
			r.Header.Set(credentialDurationHeader, tc.header)
		}
		config, _ := s.buildFileIOConfig(r, "s3://warehouse/ns/t", nil)
		if config["s3.session-token"] != "token" {
			t.Fatalf("header %q: nothing vended: %v", tc.header, config)
		}
		if vendor.gotSeconds != tc.want {
			t.Errorf("header %q (set=%v): vendor asked for %d s, want %d", tc.header, tc.set, vendor.gotSeconds, tc.want)
		}
	}
}

// A load or view answer that carries vended credentials is never stored by a
// cache; one without them keeps its usual caching.
func TestVendedLoadAnswerIsNoStore(t *testing.T) {
	for _, tc := range []struct {
		name        string
		delegate    bool
		wantNoStore bool
	}{
		{"vended", true, true},
		{"not vended", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vendor := &stubVendor{credentials: &VendedCredentials{
				AccessKeyID: "ASIAEXAMPLE", SecretAccessKey: "secret", SessionToken: "token",
			}}
			s := vendingServer(vendor)
			r := httptest.NewRequest("GET", "/v1/namespaces/ns/tables/t", nil)
			if tc.delegate {
				r.Header.Set(accessDelegationHeader, "vended-credentials")
			}
			config, storageCredentials := s.buildFileIOConfig(r, "s3://warehouse/ns/t", nil)
			if tc.delegate && config["s3.session-token"] != "token" {
				t.Fatalf("nothing vended: %v", config)
			}
			if !tc.delegate && config["s3.endpoint"] == "" {
				t.Fatalf("no FileIO config built: %v", config)
			}
			table := LoadTableResult{Config: config, StorageCredentials: storageCredentials}
			for _, result := range []interface{}{
				table,
				&table,
				LoadTableResult{StorageCredentials: storageCredentials},
				ViewResponse{Config: config},
			} {
				w := httptest.NewRecorder()
				writeLoadResult(w, 200, result)
				if got := w.Header().Get("Cache-Control") == "no-store"; got != tc.wantNoStore {
					t.Errorf("%T: Cache-Control = %q, want no-store=%v", result, w.Header().Get("Cache-Control"), tc.wantNoStore)
				}
				if got := w.Header().Get("Vary"); !strings.Contains(got, accessDelegationHeader) {
					t.Errorf("%T: Vary = %q, want it to name %q", result, got, accessDelegationHeader)
				}
			}
		})
	}
}
