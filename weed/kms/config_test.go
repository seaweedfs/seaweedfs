package kms

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// closeTracker is a KMSProvider that records whether it was closed.
type closeTracker struct {
	KMSProvider
	closed bool
}

func (c *closeTracker) Close() error {
	c.closed = true
	return nil
}

// TestAddKMSProviderReplacesTheInstance checks a configuration reload: the provider gets a
// new instance of its own and the old one is closed, while a reload that fails keeps the
// current instance open and in use.
func TestAddKMSProviderReplacesTheInstance(t *testing.T) {
	var created []*closeTracker
	fail := false
	RegisterProvider("replace-test", func(util.Configuration) (KMSProvider, error) {
		if fail {
			return nil, errors.New("bad configuration")
		}
		p := &closeTracker{KMSProvider: newCountingKMSProvider()}
		created = append(created, p)
		return p, nil
	})
	mgr := &KMSManager{
		providers: make(map[string]KMSProvider),
		configs:   make(map[string]*KMSConfig),
		bucketKMS: make(map[string]string),
	}
	add := func() error { return mgr.AddKMSProvider("p", &KMSConfig{Provider: "replace-test"}) }
	current := func() KMSProvider {
		p, err := mgr.GetKMSProviderByName("p")
		if err != nil {
			t.Fatalf("GetKMSProviderByName: %v", err)
		}
		return p
	}

	if err := add(); err != nil {
		t.Fatalf("AddKMSProvider: %v", err)
	}
	if err := add(); err != nil {
		t.Fatalf("AddKMSProvider again: %v", err)
	}
	if len(created) != 2 || !created[0].closed || created[1].closed || current() != created[1] {
		t.Fatalf("after a reload: %d instances, first closed %v, second closed %v; want a new open instance in use",
			len(created), created[0].closed, created[len(created)-1].closed)
	}

	fail = true
	if err := add(); err == nil {
		t.Fatal("AddKMSProvider with a failing configuration succeeded")
	}
	if created[1].closed || current() != created[1] {
		t.Fatal("a failed reload closed or replaced the provider in use")
	}
}

// TestAddKMSProviderDoesNotBlockLookups checks that creating a provider, which may wait on
// a remote login, does not hold up lookups of the providers already configured.
func TestAddKMSProviderDoesNotBlockLookups(t *testing.T) {
	RegisterProvider("lookup-test", func(util.Configuration) (KMSProvider, error) {
		return newCountingKMSProvider(), nil
	})
	started, release := make(chan struct{}), make(chan struct{})
	RegisterProvider("slow-test", func(util.Configuration) (KMSProvider, error) {
		close(started)
		<-release
		return newCountingKMSProvider(), nil
	})
	mgr := &KMSManager{
		providers: make(map[string]KMSProvider),
		configs:   make(map[string]*KMSConfig),
		bucketKMS: make(map[string]string),
	}
	if err := mgr.AddKMSProvider("ready", &KMSConfig{Provider: "lookup-test"}); err != nil {
		t.Fatalf("AddKMSProvider: %v", err)
	}

	added := make(chan error, 1)
	go func() { added <- mgr.AddKMSProvider("slow", &KMSConfig{Provider: "slow-test"}) }()
	<-started
	looked := make(chan error, 1)
	go func() {
		_, err := mgr.GetKMSProviderByName("ready")
		looked <- err
	}()
	select {
	case err := <-looked:
		if err != nil {
			t.Fatalf("GetKMSProviderByName: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("a lookup waited for a provider being created")
	}

	close(release)
	if err := <-added; err != nil {
		t.Fatalf("AddKMSProvider (slow): %v", err)
	}
}

type stalledDescribe struct {
	KMSProvider
	started, release chan struct{}
}

func (s *stalledDescribe) DescribeKey(ctx context.Context, req *DescribeKeyRequest) (*DescribeKeyResponse, error) {
	close(s.started)
	<-s.release
	return nil, &KMSError{Code: ErrCodeNotFoundException}
}

func TestHealthCheckDoesNotBlockChanges(t *testing.T) {
	RegisterProvider("health-test", func(util.Configuration) (KMSProvider, error) {
		return newCountingKMSProvider(), nil
	})
	stalled := &stalledDescribe{KMSProvider: newCountingKMSProvider(), started: make(chan struct{}), release: make(chan struct{})}
	mgr := &KMSManager{
		providers: map[string]KMSProvider{"remote": stalled},
		configs:   make(map[string]*KMSConfig),
		bucketKMS: make(map[string]string),
	}

	checked := make(chan struct{})
	go func() {
		mgr.GetKMSHealth(context.Background())
		close(checked)
	}()
	<-stalled.started
	added := make(chan error, 1)
	go func() { added <- mgr.AddKMSProvider("other", &KMSConfig{Provider: "health-test"}) }()
	select {
	case err := <-added:
		if err != nil {
			t.Fatalf("AddKMSProvider: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("a provider change waited for a health check")
	}

	close(stalled.release)
	<-checked
}

type describeCounter struct {
	KMSProvider
	calls int
}

func (d *describeCounter) DescribeKey(ctx context.Context, req *DescribeKeyRequest) (*DescribeKeyResponse, error) {
	d.calls++
	return nil, &KMSError{Code: ErrCodeNotFoundException}
}

func TestLoadingAProviderChecksOnlyThatProvider(t *testing.T) {
	var created []*describeCounter
	RegisterProvider("load-check-test", func(util.Configuration) (KMSProvider, error) {
		p := &describeCounter{KMSProvider: newCountingKMSProvider()}
		created = append(created, p)
		return p, nil
	})
	loader := &ConfigLoader{manager: &KMSManager{
		providers: make(map[string]KMSProvider),
		configs:   make(map[string]*KMSConfig),
		bucketKMS: make(map[string]string),
	}}
	providers := make(map[string]interface{})
	for _, name := range []string{"a", "b", "c"} {
		providers[name] = map[string]interface{}{"type": "load-check-test", "cache_enabled": false}
	}

	if err := loader.loadKMSProviders(providers); err != nil {
		t.Fatalf("loadKMSProviders: %v", err)
	}
	if len(created) != 3 {
		t.Fatalf("created %d providers, want 3", len(created))
	}
	for i, p := range created {
		if p.calls != 1 {
			t.Errorf("provider %d was checked %d times, want once", i, p.calls)
		}
	}
}

func TestHealthChecksDoNotWaitForEachOther(t *testing.T) {
	release := make(chan struct{})
	a := &stalledDescribe{KMSProvider: newCountingKMSProvider(), started: make(chan struct{}), release: release}
	b := &stalledDescribe{KMSProvider: newCountingKMSProvider(), started: make(chan struct{}), release: release}
	mgr := &KMSManager{
		providers: map[string]KMSProvider{"a": a, "b": b},
		configs:   make(map[string]*KMSConfig),
		bucketKMS: make(map[string]string),
	}

	done := make(chan map[string]error, 1)
	go func() { done <- mgr.GetKMSHealth(context.Background()) }()
	for _, s := range []*stalledDescribe{a, b} {
		select {
		case <-s.started:
		case <-time.After(time.Second):
			close(release)
			t.Fatal("a provider's health check waited for another's")
		}
	}
	close(release)
	if health := <-done; len(health) != 2 || health["a"] != nil || health["b"] != nil {
		t.Fatalf("health = %v, want both providers healthy", health)
	}
}
