package s3_sse

import (
	"bytes"
	"context"
	"encoding/hex"
	"sync"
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

// freshInit gives the test a new global key manager and forgets earlier
// Initialize calls, with no SSE-S3 key configured.
func freshInit(t *testing.T) *SSES3KeyManager {
	t.Helper()
	t.Setenv("WEED_S3_SSE_KEK", "")
	t.Setenv("WEED_S3_SSE_KEY", "")
	previous := SetGlobalSSES3KeyManagerForTest(NewSSES3KeyManager())
	resetInit := func() {
		initState.Lock()
		initState.fromFiler, initState.kms = false, false
		initState.Unlock()
	}
	resetInit()
	t.Cleanup(func() {
		SetGlobalSSES3KeyManagerForTest(previous)
		resetInit()
	})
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
// when the filer holds the legacy KEK file or S3 in the same process already
// loaded that file into the key manager; it never asks the filer for it.
func TestInitializeWithoutConfiguredKEKLeavesSSEDisabled(t *testing.T) {
	km := freshInit(t)
	legacy := &legacyKEKFiler{kek: bytes.Repeat([]byte{7}, 32)}
	res, err := Initialize(InitOptions{FilerClient: legacy})
	if err != nil {
		t.Fatalf("Initialize = %v, want nil", err)
	}
	if res.SSES3 {
		t.Fatal("Initialize enabled SSE-S3 without s3.sse.kek or s3.sse.key")
	}
	if legacy.lookups.Load() != 0 || km.IsConfigured() {
		t.Fatalf("gateway init read the legacy KEK (%d lookups, configured %v)", legacy.lookups.Load(), km.IsConfigured())
	}

	// S3 (or replication) in the same process loads the legacy file
	if err := km.InitializeWithFiler(legacy); err != nil || !km.IsConfigured() {
		t.Fatalf("S3 init from the legacy file: %v", err)
	}
	res, err = Initialize(InitOptions{})
	if err != nil {
		t.Fatalf("Initialize after S3 loaded the legacy KEK = %v, want nil", err)
	}
	if res.SSES3 {
		t.Fatal("Initialize enabled SSE-S3 from the legacy KEK S3 loaded")
	}
}

func TestInitializeFromConfiguredKEK(t *testing.T) {
	km := freshInit(t)
	kek := bytes.Repeat([]byte{9}, 32)
	t.Setenv("WEED_S3_SSE_KEK", hex.EncodeToString(kek))
	for i := 0; i < 2; i++ { // idempotent
		res, err := Initialize(InitOptions{})
		if err != nil || !res.SSES3 {
			t.Fatalf("Initialize #%d = %+v, %v; want SSES3=true, nil", i, res, err)
		}
	}
	km.mu.RLock()
	got := bytes.Clone(km.superKey)
	km.mu.RUnlock()
	if !bytes.Equal(got, kek) {
		t.Fatal("Initialize did not install the configured KEK")
	}

	derived := freshInit(t)
	t.Setenv("WEED_S3_SSE_KEY", "any secret")
	if res, err := Initialize(InitOptions{}); err != nil || !res.SSES3 || !derived.IsConfigured() {
		t.Fatalf("Initialize from s3.sse.key = %+v, %v", res, err)
	}

	freshInit(t)
	t.Setenv("WEED_S3_SSE_KEK", "not hex")
	if _, err := Initialize(InitOptions{}); err == nil {
		t.Fatal("an invalid s3.sse.kek was accepted")
	}

	freshInit(t)
	t.Setenv("WEED_S3_SSE_KEK", hex.EncodeToString(kek))
	t.Setenv("WEED_S3_SSE_KEY", "any secret")
	if _, err := Initialize(InitOptions{}); err == nil {
		t.Fatal("setting both s3.sse.kek and s3.sse.key was accepted")
	}
}

// A KEK already loaded in the process that differs from the configured one
// is an error, not a silent switch.
func TestInstallConfiguredKEKConflict(t *testing.T) {
	km := freshInit(t)
	km.SetSuperKeyForTest(bytes.Repeat([]byte{1}, 32))
	if err := km.InstallConfiguredKEK(bytes.Repeat([]byte{2}, 32)); err == nil {
		t.Fatal("a different KEK replaced the loaded one")
	}
	if err := km.InstallConfiguredKEK(bytes.Repeat([]byte{1}, 32)); err != nil {
		t.Fatalf("the same KEK: %v", err)
	}
}

// Replication keeps resolving the KEK as S3 does, the legacy file included.
func TestInitializeAllowFilerKEK(t *testing.T) {
	km := freshInit(t)
	legacy := &legacyKEKFiler{kek: bytes.Repeat([]byte{5}, 32)}
	res, err := Initialize(InitOptions{FilerClient: legacy, AllowFilerKEK: true, LoadKMS: true})
	if err != nil || !res.SSES3 {
		t.Fatalf("Initialize = %+v, %v; want SSES3=true, nil", res, err)
	}
	if !km.IsConfigured() {
		t.Fatal("replication init did not load the filer KEK")
	}
	lookups := legacy.lookups.Load()
	if res, err := Initialize(InitOptions{FilerClient: legacy, AllowFilerKEK: true, LoadKMS: true}); err != nil || !res.SSES3 || legacy.lookups.Load() != lookups {
		t.Fatalf("second replication init = %+v, %v, %d more lookups", res, err, legacy.lookups.Load()-lookups)
	}
}

// weed server -s3 -webdav with [s3.sse] set: S3 and the gateway initialize
// the key manager at the same time while requests decrypt. Run with -race.
func TestConcurrentInitializeIsRaceFree(t *testing.T) {
	km := freshInit(t)
	kek := bytes.Repeat([]byte{3}, 32)
	t.Setenv("WEED_S3_SSE_KEK", hex.EncodeToString(kek))
	legacy := &legacyKEKFiler{kek: kek}
	meta, err := func() ([]byte, error) {
		km.SetSuperKeyForTest(kek)
		defer km.SetSuperKeyForTest(nil)
		key := newSSES3Key(t)
		return SerializeSSES3Metadata(key)
	}()
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(4)
		go func() {
			defer wg.Done()
			if err := km.InitializeWithFiler(legacy); err != nil {
				t.Error(err)
			}
		}()
		go func() {
			defer wg.Done()
			if res, err := Initialize(InitOptions{}); err != nil || !res.SSES3 {
				t.Errorf("Initialize = %+v, %v; want SSES3=true, nil", res, err)
			}
		}()
		go func() {
			defer wg.Done()
			km.SetKEKPassphrase("")
		}()
		// requests: they never take initMu, so nothing but mu orders them
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				_, _ = DeserializeSSES3Metadata(meta, km)
				_ = km.IsConfigured()
			}
		}()
	}
	wg.Wait()
	if _, err := DeserializeSSES3Metadata(meta, km); err != nil {
		t.Fatalf("after concurrent init: %v", err)
	}
}
