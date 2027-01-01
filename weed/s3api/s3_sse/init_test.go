package s3_sse

import (
	"bytes"
	"context"
	"encoding/hex"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// legacyKEKFiler serves /etc/s3/sse_kek, as a filer S3 once stored its KEK
// on does, and counts the lookups.
type legacyKEKFiler struct {
	filer_pb.SeaweedFilerClient
	kek     []byte // nil: no file
	lookups atomic.Int32
}

func (f *legacyKEKFiler) LookupDirectoryEntry(_ context.Context, in *filer_pb.LookupDirectoryEntryRequest, _ ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.lookups.Add(1)
	if f.kek == nil || in.Directory != SSES3KEKDirectory || in.Name != SSES3KEKFileName {
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: SSES3KEKFileName, Content: []byte(hex.EncodeToString(f.kek))}}, nil
}

func (f *legacyKEKFiler) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(f)
}
func (f *legacyKEKFiler) AdjustedUrl(l *filer_pb.Location) string { return l.Url }
func (f *legacyKEKFiler) GetDataCenter() string                   { return "" }

// freshGlobalKM gives the test a new global key manager with no SSE-S3 key
// configured.
func freshGlobalKM(t *testing.T) *SSES3KeyManager {
	t.Helper()
	t.Setenv("WEED_S3_SSE_KEK", "")
	t.Setenv("WEED_S3_SSE_KEY", "")
	previous := SetGlobalSSES3KeyManagerForTest(NewSSES3KeyManager())
	t.Cleanup(func() { SetGlobalSSES3KeyManagerForTest(previous) })
	return GetSSES3KeyManager()
}

type configMap map[string]string

func (m configMap) GetString(key string) string { return m[key] }

func TestHasExplicitSSES3Config(t *testing.T) {
	for _, c := range []struct {
		cfg  configMap
		want bool
	}{
		{configMap{}, false},
		{configMap{SSES3KEKConfigKey: "00"}, true},
		{configMap{SSES3KeyConfigKey: "secret"}, true},
		{configMap{SSES3KEKPassphraseConfigKey: "pass"}, false},
	} {
		if got := HasExplicitSSES3Config(c.cfg); got != c.want {
			t.Errorf("HasExplicitSSES3Config(%v) = %v, want %v", c.cfg, got, c.want)
		}
	}
}

// Without s3.sse.kek or s3.sse.key, a gateway leaves SSE-S3 disabled even
// after S3 in the same process loaded /etc/s3/sse_kek into the global manager.
func TestNewSSES3KeyManagerFromConfigDisabledWithoutConfig(t *testing.T) {
	globalKM := freshGlobalKM(t)
	legacy := &legacyKEKFiler{kek: bytes.Repeat([]byte{7}, 32)}
	km, err := NewSSES3KeyManagerFromConfig(nil)
	if err != nil || km != nil {
		t.Fatalf("NewSSES3KeyManagerFromConfig = %v, %v; want nil, nil", km, err)
	}
	if globalKM.IsConfigured() {
		t.Fatal("global key manager was configured")
	}

	// S3 (or replication) in the same process loads the legacy file
	if err := globalKM.InitializeWithFiler(legacy); err != nil || !globalKM.IsConfigured() {
		t.Fatalf("S3 init from the legacy file: %v", err)
	}
	km, err = NewSSES3KeyManagerFromConfig(nil)
	if err != nil || km != nil {
		t.Fatalf("NewSSES3KeyManagerFromConfig after S3 loaded legacy KEK = %v, %v; want nil, nil", km, err)
	}
}

func TestNewSSES3KeyManagerFromConfigValidAndInvalid(t *testing.T) {
	globalKM := freshGlobalKM(t)
	kek := bytes.Repeat([]byte{9}, 32)

	t.Setenv("WEED_S3_SSE_KEK", hex.EncodeToString(kek))
	km, err := NewSSES3KeyManagerFromConfig(nil)
	if err != nil || km == nil || !km.IsConfigured() {
		t.Fatalf("NewSSES3KeyManagerFromConfig(kek) = %v, %v", km, err)
	}
	if globalKM.IsConfigured() {
		t.Fatal("gateway key manager mutated globalSSES3KeyManager")
	}
	km.mu.RLock()
	got := bytes.Clone(km.superKey)
	km.mu.RUnlock()
	if !bytes.Equal(got, kek) {
		t.Fatal("private key manager did not install the configured KEK")
	}

	t.Setenv("WEED_S3_SSE_KEK", "")
	t.Setenv("WEED_S3_SSE_KEY", "any secret")
	derived, err := NewSSES3KeyManagerFromConfig(nil)
	if err != nil || derived == nil || !derived.IsConfigured() {
		t.Fatalf("NewSSES3KeyManagerFromConfig(key) = %v, %v", derived, err)
	}
	if globalKM.IsConfigured() {
		t.Fatal("gateway key manager mutated globalSSES3KeyManager")
	}

	for name, cfg := range map[string]configMap{
		"not hex":      {SSES3KEKConfigKey: "not hex"},
		"wrong length": {SSES3KEKConfigKey: hex.EncodeToString(bytes.Repeat([]byte{1}, 16))},
		"both set":     {SSES3KEKConfigKey: hex.EncodeToString(kek), SSES3KeyConfigKey: "secret"},
	} {
		if km, err := NewSSES3KeyManagerFromConfig(cfg); err == nil || km != nil {
			t.Errorf("%s: got %v, %v; want nil, error", name, km, err)
		}
	}
}

// If s3.sse.kek disagrees with /etc/s3/sse_kek, a co-hosted gateway building
// its private key manager must not populate globalSSES3KeyManager in either
// startup order: S3 rejects the key and leaves the global manager unconfigured.
func TestGatewayKeyManagerDoesNotActivateRejectedS3Key(t *testing.T) {
	oldKEK := bytes.Repeat([]byte{1}, 32)
	newKEK := bytes.Repeat([]byte{2}, 32)
	legacy := &legacyKEKFiler{kek: oldKEK}

	for _, order := range []string{"gateway_then_s3", "s3_then_gateway"} {
		t.Run(order, func(t *testing.T) {
			globalKM := freshGlobalKM(t)
			t.Setenv("WEED_S3_SSE_KEK", hex.EncodeToString(newKEK))

			if order == "gateway_then_s3" {
				if km, err := NewSSES3KeyManagerFromConfig(nil); err != nil || km == nil {
					t.Fatalf("gateway init: %v, %v", km, err)
				}
				if globalKM.IsConfigured() {
					t.Fatal("gateway activated globalSSES3KeyManager before S3 checked filer")
				}
				if err := globalKM.InitializeWithFiler(legacy); err == nil {
					t.Fatal("S3 accepted mismatched KEK")
				}
			} else {
				if err := globalKM.InitializeWithFiler(legacy); err == nil {
					t.Fatal("S3 accepted mismatched KEK")
				}
				if km, err := NewSSES3KeyManagerFromConfig(nil); err != nil || km == nil {
					t.Fatalf("gateway init: %v, %v", km, err)
				}
			}
			if globalKM.IsConfigured() {
				t.Fatal("globalSSES3KeyManager is configured after S3 rejected mismatched KEK")
			}
		})
	}
}

// Loading the key again does not take it from those who decrypt meanwhile.
func TestKeyStaysWhileItIsLoadedAgain(t *testing.T) {
	km := freshGlobalKM(t)
	legacy := &legacyKEKFiler{kek: bytes.Repeat([]byte{7}, 32)}
	if err := km.InitializeWithFiler(legacy); err != nil {
		t.Fatal(err)
	}
	loaded := make(chan struct{})
	go func() {
		defer close(loaded)
		for range 1000 {
			if err := km.InitializeWithFiler(legacy); err != nil {
				t.Error(err)
			}
		}
	}()
	for {
		if !km.IsConfigured() {
			t.Error("the key is gone while it is loaded")
		}
		select {
		case <-loaded:
			return
		default:
		}
	}
}
