package kms

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/spf13/viper"
)

// closeTracker is a KMSProvider that records whether it was closed.
type closeTracker struct {
	KMSProvider
	closed bool
}

func newCloseTracker() *closeTracker {
	return &closeTracker{KMSProvider: newCountingKMSProvider()}
}

func (c *closeTracker) isClosed() bool {
	return c.closed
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

func TestDefaultProviderComesFromTheConfig(t *testing.T) {
	created := map[string]*closeTracker{}
	RegisterProvider("pick-test", func(c util.Configuration) (KMSProvider, error) {
		p := newCloseTracker()
		created[c.GetString("name")] = p
		return p, nil
	})
	provider := func(name string) map[string]interface{} {
		return map[string]interface{}{"type": "pick-test", "name": name, "cache_enabled": false}
	}
	defer LoadKMSFromConfig(nil)

	if err := LoadKMSFromConfig(map[string]interface{}{
		"providers": map[string]interface{}{"pick-a": provider("pick-a")},
	}); err != nil {
		t.Fatal(err)
	}
	if err := LoadKMSFromConfig(map[string]interface{}{
		"providers": map[string]interface{}{"pick-c": provider("pick-c"), "pick-b": provider("pick-b")},
	}); err != nil {
		t.Fatal(err)
	}
	if GetGlobalKMS() != created["pick-b"] || GetKMSManager().GetBucketKMSProvider("any") != "pick-b" {
		t.Fatal("S3 doesn't use the first provider by name in the config it loaded")
	}
}

func TestUnlistedDefaultProviderKeepsThePreviousProviders(t *testing.T) {
	RegisterProvider("default-test", func(util.Configuration) (KMSProvider, error) {
		return newCloseTracker(), nil
	})
	provider := map[string]interface{}{"type": "default-test", "cache_enabled": false}
	defer SetGlobalKMSProvider(nil)
	defer GetKMSManager().RemoveKMSProvider("default-old")
	defer GetKMSManager().RemoveKMSProvider("default-new")

	if err := LoadKMSFromConfig(map[string]interface{}{
		"providers": map[string]interface{}{"default-old": provider},
	}); err != nil {
		t.Fatal(err)
	}
	previous := GetGlobalKMS()
	err := LoadKMSFromConfig(map[string]interface{}{
		"default_provider": "default-old",
		"providers":        map[string]interface{}{"default-new": provider},
	})
	if err == nil {
		t.Fatal("a default_provider that isn't listed under providers was accepted")
	}
	if _, err := GetKMSManager().GetKMSProviderByName("default-old"); err != nil {
		t.Fatal("a reload with an unlisted default_provider dropped the previous provider")
	}
	if GetGlobalKMS() != previous {
		t.Fatal("a reload with an unlisted default_provider changed the global provider")
	}
}

func TestDefaultProviderThatFailsKeepsTheGlobalProviderOpen(t *testing.T) {
	RegisterProvider("failing-default-test", func(c util.Configuration) (KMSProvider, error) {
		if c.GetBool("fail") {
			return nil, errors.New("bad configuration")
		}
		return newCloseTracker(), nil
	})
	provider := func(fail bool) map[string]interface{} {
		return map[string]interface{}{"type": "failing-default-test", "fail": fail, "cache_enabled": false}
	}
	defer SetGlobalKMSProvider(nil)
	defer GetKMSManager().RemoveKMSProvider("failing-a")
	defer GetKMSManager().RemoveKMSProvider("failing-b")

	if err := LoadKMSFromConfig(map[string]interface{}{
		"providers": map[string]interface{}{"failing-b": provider(false)},
	}); err != nil {
		t.Fatal(err)
	}
	previous := GetGlobalKMS().(*closeTracker)
	if err := LoadKMSFromConfig(map[string]interface{}{
		"providers": map[string]interface{}{"failing-a": provider(true), "failing-b": provider(false)},
	}); err == nil {
		t.Fatal("a load whose default provider fails succeeded")
	}
	if GetGlobalKMS() != previous || previous.closed {
		t.Fatal("a load whose default provider fails left S3 on a closed provider")
	}
}

// TestOnlyTheGlobalProviderFailsAReload checks that another provider that fails to load
// keeps its previous instance, or is left out without one, while the global provider failing,
// or a configuration that doesn't parse, changes nothing.
func TestOnlyTheGlobalProviderFailsAReload(t *testing.T) {
	created := map[string]*closeTracker{}
	RegisterProvider("atomic-test", func(c util.Configuration) (KMSProvider, error) {
		if c.GetString("version") == "broken" {
			return nil, errors.New("bad configuration")
		}
		p := newCloseTracker()
		created[c.GetString("version")] = p
		return p, nil
	})
	provider := func(version string) map[string]interface{} {
		return map[string]interface{}{"type": "atomic-test", "version": version, "cache_enabled": false}
	}
	onBucket := map[string]interface{}{"bucket": map[string]interface{}{"provider": "atomic-b"}}
	bucketProvider := func() KMSProvider {
		p, _ := GetKMSManager().GetKMSProvider("bucket")
		return p
	}
	defer LoadKMSFromConfig(nil)

	if err := LoadKMSFromConfig(map[string]interface{}{
		"default_provider": "atomic-a",
		"providers": map[string]interface{}{
			"atomic-a": provider("a1"), "atomic-b": provider("b1"), "atomic-c": provider("broken"), "": provider("unnamed"),
		},
		"buckets": onBucket,
	}); err != nil {
		t.Fatalf("a provider S3 doesn't use failed the load: %v", err)
	}
	if _, err := GetKMSManager().GetKMSProviderByName("atomic-c"); err == nil {
		t.Fatal("a provider that failed to load is listed")
	}
	if _, err := GetKMSManager().GetKMSProviderByName(""); err == nil || created["unnamed"] != nil {
		t.Fatal("a provider with an empty name was loaded")
	}

	if err := LoadKMSFromConfig(map[string]interface{}{
		"default_provider": "atomic-a",
		"providers":        map[string]interface{}{"atomic-a": provider("a2"), "atomic-b": provider("broken")},
		"buckets":          onBucket,
	}); err != nil {
		t.Fatalf("a provider S3 doesn't use failed the reload: %v", err)
	}
	if GetGlobalKMS() != created["a2"] {
		t.Fatal("the reload didn't apply the provider that loaded")
	}
	if bucketProvider() != created["b1"] || created["b1"].isClosed() {
		t.Fatal("the provider that failed didn't keep its previous instance")
	}
	if !created["a1"].isClosed() {
		t.Fatal("the replaced instance wasn't closed")
	}

	for name, cfg := range map[string]map[string]interface{}{
		"the global provider fails": {
			"default_provider": "atomic-a",
			"providers":        map[string]interface{}{"atomic-a": provider("broken"), "atomic-b": provider("b3")},
			"buckets":          onBucket,
		},
		"a configuration that doesn't parse": {
			"default_provider": "atomic-a",
			"providers":        map[string]interface{}{"atomic-a": provider("a4")},
			"buckets":          "atomic-b",
		},
	} {
		if err := LoadKMSFromConfig(cfg); err == nil {
			t.Fatalf("%s: the reload was accepted", name)
		}
		if GetGlobalKMS() != created["a2"] {
			t.Fatalf("%s: the reload changed the global provider", name)
		}
		if bucketProvider() != created["b1"] {
			t.Fatalf("%s: the reload changed the bucket's provider", name)
		}
	}
	if created["b3"] != nil || created["a4"] != nil {
		t.Fatal("a reload that failed created a provider")
	}

	if err := LoadKMSFromConfig(map[string]interface{}{
		"default_provider": "atomic-a",
		"providers":        map[string]interface{}{"atomic-a": provider("a5")},
		"buckets":          onBucket,
	}); err != nil {
		t.Fatalf("a bucket on an unlisted provider failed the reload: %v", err)
	}
	if bucketProvider() != created["a5"] {
		t.Fatal("a bucket on an unlisted provider didn't fall back to the default one")
	}
	if !created["b1"].isClosed() {
		t.Fatal("the instance of the unlisted provider wasn't closed")
	}
}

// TestAnInvalidEntryFailsLikeAProviderThatDoesntBuild checks that an invalid provider entry
// fails the load only when it's the global provider, and that an invalid bucket entry is
// skipped.
func TestAnInvalidEntryFailsLikeAProviderThatDoesntBuild(t *testing.T) {
	RegisterProvider("entry-test", func(util.Configuration) (KMSProvider, error) {
		return newCloseTracker(), nil
	})
	valid := map[string]interface{}{"type": "entry-test", "cache_enabled": false}
	defer LoadKMSFromConfig(nil)

	if err := LoadKMSFromConfig(map[string]interface{}{
		"default_provider": "entry-a",
		"providers":        map[string]interface{}{"entry-a": valid, "entry-b": valid},
	}); err != nil {
		t.Fatal(err)
	}
	previous, _ := GetKMSManager().GetKMSProviderByName("entry-b")

	for _, invalid := range []interface{}{"entry-test", map[string]interface{}{"cache_enabled": false}} {
		if err := LoadKMSFromConfig(map[string]interface{}{
			"default_provider": "entry-a",
			"providers":        map[string]interface{}{"entry-a": valid, "entry-b": invalid},
			"buckets": map[string]interface{}{
				"on-b":         map[string]interface{}{"provider": "entry-b"},
				"not-a-table":  "entry-b",
				"not-a-string": map[string]interface{}{"provider": 1},
				"":             map[string]interface{}{"provider": "entry-b"},
			},
		}); err != nil {
			t.Fatalf("an invalid entry S3 doesn't use failed the reload: %v", err)
		}
		if p, _ := GetKMSManager().GetKMSProvider("on-b"); p != previous {
			t.Fatal("a provider with an invalid entry didn't keep its previous instance")
		}
		a, _ := GetKMSManager().GetKMSProviderByName("entry-a")
		for _, bucket := range []string{"not-a-table", "not-a-string"} {
			if p, _ := GetKMSManager().GetKMSProvider(bucket); p != a {
				t.Fatalf("the invalid bucket entry %s wasn't skipped", bucket)
			}
		}
		if name := GetKMSManager().GetBucketKMSProvider(""); name != "entry-a" {
			t.Fatalf("the bucket entry without a name was mapped to %s", name)
		}

		global := GetGlobalKMS()
		if err := LoadKMSFromConfig(map[string]interface{}{
			"default_provider": "entry-a",
			"providers":        map[string]interface{}{"entry-a": invalid, "entry-b": valid},
		}); err == nil {
			t.Fatal("an invalid entry for the global provider was accepted")
		}
		if GetGlobalKMS() != global {
			t.Fatal("a reload with an invalid entry for the global provider changed it")
		}
	}
}

func TestViperConfigMatchesMixedCaseProviderNames(t *testing.T) {
	RegisterProvider("case-test", func(util.Configuration) (KMSProvider, error) {
		return newCountingKMSProvider(), nil
	})
	v := viper.New()
	v.SetConfigType("toml")
	if err := v.ReadConfig(strings.NewReader(`
[kms]
default_provider = "MyVault"

[kms.providers.MyVault]
type = "case-test"
cache_enabled = false

[kms.buckets.logs]
provider = "MyVault"
`)); err != nil {
		t.Fatal(err)
	}
	defer LoadKMSFromConfig(nil)

	if err := NewConfigLoader(v).LoadConfigurations(); err != nil {
		t.Fatal(err)
	}
	if got := GetKMSManager().GetBucketKMSProvider("logs"); got != "myvault" {
		t.Fatalf("bucket logs uses %q, want myvault", got)
	}
	if GetGlobalKMS() == nil {
		t.Fatal("the default provider isn't global")
	}
}

func TestReloadWithoutProvidersDropsThem(t *testing.T) {
	RegisterProvider("drop-test", func(util.Configuration) (KMSProvider, error) {
		return newCloseTracker(), nil
	})
	defer SetGlobalKMSProvider(nil)
	defer GetKMSManager().RemoveKMSProvider("drop-p")

	if err := LoadKMSFromConfig(map[string]interface{}{
		"providers": map[string]interface{}{"drop-p": map[string]interface{}{"type": "drop-test", "cache_enabled": false}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := LoadKMSFromConfig(map[string]interface{}{}); err != nil {
		t.Fatal(err)
	}
	if _, err := GetKMSManager().GetKMSProviderByName("drop-p"); err == nil {
		t.Fatal("a reload without providers kept the provider")
	}
	if GetGlobalKMS() != nil {
		t.Fatal("a reload without providers kept the global provider")
	}
	if err := LoadKMSFromConfig(map[string]interface{}{"providers": "drop-p"}); err == nil {
		t.Fatal("providers that aren't a map were accepted")
	}
}

func TestConfigKeysDifferingInCaseReadTheSameValue(t *testing.T) {
	config := map[string]interface{}{"KEYID": "upper", "KeyId": "mixed", "keyId": "lower"}
	for i := 0; i < 50; i++ {
		if got := (&configAdapter{config: config}).GetString("keyid"); got != "upper" {
			t.Fatalf("read %q, want upper from KEYID, the first in sorted order", got)
		}
	}
}

func TestTypedSettings(t *testing.T) {
	c := &configAdapter{config: map[string]interface{}{
		"toml_int": int64(5), "json_int": float64(5), "fraction": 1.5, "word": "five",
		"list": []interface{}{"a", "b"}, "mixed": []interface{}{"a", 1}, "unset": nil,
	}}
	for _, key := range []string{"toml_int", "json_int"} {
		if got, err := typed[int](c, key); err != nil || got != 5 {
			t.Errorf("%s = %d, %v, want 5", key, got, err)
		}
	}
	if got, err := typed[[]string](c, "list"); err != nil || strings.Join(got, ",") != "a,b" {
		t.Errorf("list = %v, %v", got, err)
	}
	for _, key := range []string{"missing", "unset"} {
		if got, err := typed[string](c, key); err != nil || got != "" {
			t.Errorf("%s = %q, %v, want no value and no error", key, got, err)
		}
	}
	if _, err := typed[int](c, "fraction"); err == nil {
		t.Error("a fraction read as an int")
	}
	if _, err := typed[int](c, "word"); err == nil {
		t.Error("a string read as an int")
	}
	if _, err := typed[[]string](c, "mixed"); err == nil {
		t.Error("a list holding a number read as strings")
	}
	if _, err := typed[bool](c, "word"); err == nil {
		t.Error("a string read as a bool")
	}
}

func TestSettingOfTheWrongTypeFailsTheProvider(t *testing.T) {
	var built []*closeTracker
	RegisterProvider("typed-test", func(c util.Configuration) (KMSProvider, error) {
		c.GetInt("size")
		p := newCloseTracker()
		built = append(built, p)
		return p, nil
	})
	defer LoadKMSFromConfig(nil)

	if err := LoadKMSFromConfig(map[string]interface{}{"providers": map[string]interface{}{
		"typed": map[string]interface{}{"type": "typed-test", "size": int64(3)},
	}}); err != nil {
		t.Fatalf("an int64 setting, as TOML gives, failed the load: %v", err)
	}
	err := LoadKMSFromConfig(map[string]interface{}{"providers": map[string]interface{}{
		"typed": map[string]interface{}{"type": "typed-test", "size": "three"},
	}})
	if err == nil || !strings.Contains(err.Error(), "size") {
		t.Fatalf("a string setting read as an int = %v, want an error naming size", err)
	}
	if len(built) != 2 {
		t.Fatalf("built %d providers, want 2", len(built))
	}
	if !built[1].isClosed() {
		t.Fatal("the provider that read a setting of the wrong type wasn't closed")
	}
	if built[0].isClosed() {
		t.Fatal("the rejected load closed the installed provider")
	}
}

func TestCacheSettings(t *testing.T) {
	config, err := kmsProviderConfig("p", map[string]interface{}{"type": "t", "max_cache_size": int64(7), "cache_ttl": "5m"})
	if err != nil {
		t.Fatal(err)
	}
	if !config.CacheEnabled || config.MaxCacheSize != 7 || config.CacheTTL != 5*time.Minute {
		t.Fatalf("cache settings = %v, %d, %s", config.CacheEnabled, config.MaxCacheSize, config.CacheTTL)
	}
	config, err = kmsProviderConfig("p", map[string]interface{}{"type": "t", "cache_enabled": nil, "Cache_TTL": nil, "max_cache_size": nil})
	if err != nil {
		t.Fatalf("null cache settings: %v", err)
	}
	if !config.CacheEnabled || config.MaxCacheSize != DefaultDataKeyCacheSize || config.CacheTTL != time.Hour {
		t.Fatalf("null cache settings = %v, %d, %s, want the defaults", config.CacheEnabled, config.MaxCacheSize, config.CacheTTL)
	}
	for name, setting := range map[string]map[string]interface{}{
		"cache_ttl not a duration": {"cache_ttl": "an hour"},
		"cache_ttl not a string":   {"cache_ttl": 60},
		"cache_enabled not a bool": {"cache_enabled": "yes"},
		"max_cache_size a string":  {"max_cache_size": "7"},
	} {
		setting["type"] = "t"
		if _, err := kmsProviderConfig("p", setting); err == nil {
			t.Errorf("%s: accepted", name)
		}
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

func TestALoadChecksEachProviderOnce(t *testing.T) {
	var created []*describeCounter
	RegisterProvider("load-check-test", func(util.Configuration) (KMSProvider, error) {
		p := &describeCounter{KMSProvider: newCountingKMSProvider()}
		created = append(created, p)
		return p, nil
	})
	loader := &ConfigLoader{manager: &KMSManager{
		providers: make(map[string]KMSProvider),
		bucketKMS: make(map[string]string),
	}}
	settings := &kmsSettings{providers: make(map[string]interface{}), names: []string{"a", "b", "c"}}
	for _, name := range settings.names {
		settings.providers[name] = map[string]interface{}{"type": "load-check-test", "cache_enabled": false}
	}
	defer SetGlobalKMSProvider(nil)

	if err := loader.load(settings); err != nil {
		t.Fatalf("load: %v", err)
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

func TestGlobalProviderWithoutADefaultIsTheFirstByName(t *testing.T) {
	RegisterProvider("first-by-name-test", func(util.Configuration) (KMSProvider, error) {
		return newCountingKMSProvider(), nil
	})
	defer LoadKMSFromConfig(nil)
	loader := &ConfigLoader{manager: GetKMSManager()}
	for i := 0; i < 20; i++ {
		settings := &kmsSettings{providers: make(map[string]interface{}), names: []string{"a", "b", "c"}}
		for _, name := range settings.names {
			settings.providers[name] = map[string]interface{}{"type": "first-by-name-test", "cache_enabled": false}
		}
		if err := loader.load(settings); err != nil {
			t.Fatalf("load: %v", err)
		}
		want, err := loader.manager.GetKMSProviderByName("a")
		if err != nil {
			t.Fatal(err)
		}
		if GetGlobalKMS() != want {
			t.Fatalf("load %d: the global provider isn't a", i)
		}
	}
}
