package kms

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/spf13/viper"
)

// closeTracker is a KMSProvider that records whether it was closed.
type closeTracker struct {
	KMSProvider
	once   sync.Once
	closed chan struct{}
}

func newCloseTracker() *closeTracker {
	return &closeTracker{KMSProvider: newCountingKMSProvider(), closed: make(chan struct{})}
}

func (c *closeTracker) Close() error {
	c.once.Do(func() { close(c.closed) })
	return nil
}

func (c *closeTracker) isClosed() bool {
	select {
	case <-c.closed:
		return true
	default:
		return false
	}
}

func waitClosed(t *testing.T, c *closeTracker) {
	t.Helper()
	select {
	case <-c.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("the replaced provider was never closed")
	}
}

func setReplacedProviderGrace(t *testing.T, grace time.Duration) {
	previous := replacedProviderGrace
	replacedProviderGrace = grace
	t.Cleanup(func() { replacedProviderGrace = previous })
}

// TestAddKMSProviderReplacesTheInstance checks a configuration reload: the provider gets a
// new instance of its own and the old one is closed, while a reload that fails keeps the
// current instance open and in use.
func TestAddKMSProviderReplacesTheInstance(t *testing.T) {
	setReplacedProviderGrace(t, 0)
	var created []*closeTracker
	fail := false
	RegisterProvider("replace-test", func(util.Configuration) (KMSProvider, error) {
		if fail {
			return nil, errors.New("bad configuration")
		}
		p := newCloseTracker()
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
	if len(created) != 2 || created[1].isClosed() || current() != created[1] {
		t.Fatalf("after a reload: %d instances, last closed %v; want a new open instance in use",
			len(created), created[len(created)-1].isClosed())
	}
	waitClosed(t, created[0])

	fail = true
	if err := add(); err == nil {
		t.Fatal("AddKMSProvider with a failing configuration succeeded")
	}
	if created[1].isClosed() || current() != created[1] {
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

func TestReloadKeepsTheGlobalProviderOpen(t *testing.T) {
	setReplacedProviderGrace(t, 0)
	var created []*closeTracker
	fail := false
	RegisterProvider("reload-test", func(util.Configuration) (KMSProvider, error) {
		if fail {
			return nil, errors.New("bad configuration")
		}
		p := newCloseTracker()
		created = append(created, p)
		return p, nil
	})
	const name = "reload-test-provider"
	cfg := map[string]interface{}{
		"default_provider": name,
		"providers": map[string]interface{}{
			name: map[string]interface{}{"type": "reload-test", "cache_enabled": false},
		},
	}
	defer SetGlobalKMSProvider(nil)
	defer GetKMSManager().RemoveKMSProvider(name)
	load := func() {
		t.Helper()
		if err := LoadKMSFromConfig(cfg); err != nil {
			t.Fatalf("LoadKMSFromConfig: %v", err)
		}
	}

	load()
	if err := GetKMSManager().AddKMSProvider(name, &KMSConfig{Provider: "reload-test"}); err != nil {
		t.Fatal(err)
	}
	if GetGlobalKMS() != created[1] {
		t.Fatal("replacing the provider left the global one pointing at the replaced instance")
	}
	waitClosed(t, created[0])

	load()
	if GetGlobalKMS() != created[2] || created[2].isClosed() {
		t.Fatal("after a reload the global provider isn't the new open instance")
	}
	load()
	if len(created) != 4 || GetGlobalKMS() != created[3] {
		t.Fatal("a reload with an unchanged configuration kept the previous instance")
	}
	waitClosed(t, created[2])

	fail = true
	changed := map[string]interface{}{
		"default_provider": name,
		"providers": map[string]interface{}{
			name: map[string]interface{}{"type": "reload-test", "cache_enabled": false, "region": "other"},
		},
	}
	if err := LoadKMSFromConfig(changed); err == nil {
		t.Fatal("a reload that failed to create the provider reported no error")
	}
	if GetGlobalKMS() != created[3] || created[3].isClosed() {
		t.Fatal("a failed reload closed or replaced the global provider")
	}

	SetGlobalKMSProvider(created[3])
	SetGlobalKMSProvider(newCloseTracker())
	time.Sleep(50 * time.Millisecond)
	if created[3].isClosed() {
		t.Fatal("replacing the global provider closed the one the manager holds")
	}
	fail = false
	load()
	if GetGlobalKMS() != created[4] {
		t.Fatal("a reload didn't make the manager's provider global again")
	}

	if err := GetKMSManager().RemoveKMSProvider(name); err != nil {
		t.Fatal(err)
	}
	if p := GetGlobalKMS(); p != nil {
		t.Fatal("the global provider is still the removed one")
	}
}

func TestDefaultProviderComesFromTheConfig(t *testing.T) {
	setReplacedProviderGrace(t, 0)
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
	setReplacedProviderGrace(t, 0)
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
	setReplacedProviderGrace(t, 0)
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
	if GetGlobalKMS() != previous || previous.isClosed() {
		t.Fatal("a load whose default provider fails left S3 on a closed provider")
	}
}

// TestOnlyTheGlobalProviderFailsAReload checks that another provider that fails to load
// keeps its previous instance, or is left out without one, while the global provider failing,
// or a configuration that doesn't parse, changes nothing.
func TestOnlyTheGlobalProviderFailsAReload(t *testing.T) {
	setReplacedProviderGrace(t, 0)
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
	waitClosed(t, created["a1"])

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
	waitClosed(t, created["b1"])
}

// TestAnInvalidEntryFailsLikeAProviderThatDoesntBuild checks that an invalid provider entry
// fails the load only when it's the global provider, and that an invalid bucket entry is
// skipped.
func TestAnInvalidEntryFailsLikeAProviderThatDoesntBuild(t *testing.T) {
	setReplacedProviderGrace(t, 0)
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
	setReplacedProviderGrace(t, 0)
	RegisterProvider("case-test", func(util.Configuration) (KMSProvider, error) {
		return newCloseTracker(), nil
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
	setReplacedProviderGrace(t, 0)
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

func pendingRetirement(provider KMSProvider) bool {
	retiring.Lock()
	defer retiring.Unlock()
	_, pending := retiring.providers[provider]
	return pending
}

func heldRetirement(provider KMSProvider) bool {
	retiring.Lock()
	defer retiring.Unlock()
	r, pending := retiring.providers[provider]
	return pending && r.timer == nil
}

func cancelRetirement(provider KMSProvider) {
	retiring.Lock()
	defer retiring.Unlock()
	if r, pending := retiring.providers[provider]; pending {
		if r.timer != nil {
			r.timer.Stop()
		}
		delete(retiring.providers, provider)
	}
}

func TestRetirementIsHeldWhileTheProviderIsGlobal(t *testing.T) {
	setReplacedProviderGrace(t, time.Hour)
	defer SetGlobalKMSProvider(nil)
	retired, given := newCloseTracker(), newCloseTracker()
	defer cancelRetirement(retired)

	SetGlobalKMSProvider(retired)
	retireProvider(nil, "retired", retired)
	if !heldRetirement(retired) {
		t.Fatal("a provider retired while it's global isn't held")
	}
	SetGlobalKMSProvider(given)
	if !pendingRetirement(retired) || heldRetirement(retired) {
		t.Fatal("unsetting a held provider didn't start its retirement")
	}
	SetGlobalKMSProvider(retired)
	if !heldRetirement(retired) {
		t.Fatal("a retiring provider set again isn't held")
	}
	if pendingRetirement(given) || given.isClosed() {
		t.Fatal("unsetting a provider the caller owns retired or closed it")
	}
}

func TestHeldProviderIsNotClosedByATimerThatFired(t *testing.T) {
	setReplacedProviderGrace(t, time.Hour)
	p := newCloseTracker()
	defer cancelRetirement(p)
	defer SetGlobalKMSProvider(nil)

	retireProvider(nil, "p", p)
	retiring.Lock()
	fired := retiring.providers[p]
	retiring.Unlock()
	SetGlobalKMSProvider(p)
	// A timer that fired just before the hold stopped it runs its callback after the hold.
	fired.expire(p)

	if p.isClosed() {
		t.Fatal("a timer that fired before the provider was held closed it")
	}
	if !heldRetirement(p) {
		t.Fatal("a timer that fired before the provider was held dropped its retirement")
	}
}

func TestInitializedGlobalProviderClosesOnce(t *testing.T) {
	setReplacedProviderGrace(t, 0)
	var created []*closeCounter
	RegisterProvider("init-test", func(util.Configuration) (KMSProvider, error) {
		p := &closeCounter{KMSProvider: newCountingKMSProvider()}
		created = append(created, p)
		return p, nil
	})
	defer SetGlobalKMSProvider(nil)

	if err := InitializeGlobalKMS(&KMSConfig{Provider: "init-test"}); err != nil {
		t.Fatal(err)
	}
	owned := created[0]
	SetGlobalKMSProvider(nil)
	for deadline := time.Now().Add(5 * time.Second); owned.count() == 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the provider InitializeGlobalKMS created was never closed")
		}
	}
	SetGlobalKMSProvider(owned)
	SetGlobalKMSProvider(nil)
	time.Sleep(50 * time.Millisecond)
	if n := owned.count(); n != 1 {
		t.Fatalf("the provider was closed %d times, want 1", n)
	}
}

func TestReplacedInstanceSetAsGlobalStaysOpen(t *testing.T) {
	setReplacedProviderGrace(t, 0)
	var created []*closeTracker
	RegisterProvider("explicit-test", func(util.Configuration) (KMSProvider, error) {
		p := newCloseTracker()
		created = append(created, p)
		return p, nil
	})
	defer GetKMSManager().RemoveKMSProvider("explicit-p")
	defer SetGlobalKMSProvider(nil)
	config := &KMSConfig{Provider: "explicit-test"}

	if err := GetKMSManager().AddKMSProvider("explicit-p", config); err != nil {
		t.Fatal(err)
	}
	SetGlobalKMSProvider(created[0])
	if err := GetKMSManager().AddKMSProvider("explicit-p", config); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if created[0].isClosed() {
		t.Fatal("the manager closed the instance it replaced while it's the global provider")
	}
	if !heldRetirement(created[0]) {
		t.Fatal("an instance replaced while it's global isn't held")
	}
	SetGlobalKMSProvider(nil)
	waitClosed(t, created[0])
}

func TestLoadReleasesARetiredGlobalProvider(t *testing.T) {
	setReplacedProviderGrace(t, 0)
	var created []*closeTracker
	RegisterProvider("held-test", func(util.Configuration) (KMSProvider, error) {
		p := newCloseTracker()
		created = append(created, p)
		return p, nil
	})
	config := map[string]interface{}{
		"providers": map[string]interface{}{"held-p": map[string]interface{}{"type": "held-test", "cache_enabled": false}},
	}
	defer LoadKMSFromConfig(nil)

	if err := LoadKMSFromConfig(config); err != nil {
		t.Fatal(err)
	}
	SetGlobalKMSProvider(created[0])
	if err := GetKMSManager().RemoveKMSProvider("held-p"); err != nil {
		t.Fatal(err)
	}
	if !heldRetirement(created[0]) {
		t.Fatal("a provider removed while it's global isn't held")
	}
	if err := LoadKMSFromConfig(config); err != nil {
		t.Fatal(err)
	}
	if GetGlobalKMS() != created[1] {
		t.Fatal("the load didn't make the manager's provider global again")
	}
	waitClosed(t, created[0])
}

type closeCounter struct {
	KMSProvider
	mu     sync.Mutex
	closes int
}

func (c *closeCounter) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closes++
	return nil
}

func (c *closeCounter) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closes
}

func TestManagerCloseClearsAGlobalProviderItCloses(t *testing.T) {
	setReplacedProviderGrace(t, 0)
	defer SetGlobalKMSProvider(nil)
	for _, removed := range []bool{false, true} {
		provider := &closeCounter{KMSProvider: newCountingKMSProvider()}
		mgr := &KMSManager{providers: map[string]KMSProvider{"p": provider}, bucketKMS: make(map[string]string)}
		SetGlobalKMSProvider(provider)
		if removed {
			if err := mgr.RemoveKMSProvider("p"); err != nil {
				t.Fatal(err)
			}
		}

		if err := mgr.Close(); err != nil {
			t.Fatal(err)
		}
		if GetGlobalKMS() == provider {
			t.Fatal("the global provider is one the manager closed")
		}
		// A caller that kept the provider can still set it.
		SetGlobalKMSProvider(provider)
		SetGlobalKMSProvider(nil)
		time.Sleep(50 * time.Millisecond)
		if n := provider.count(); n != 1 {
			t.Fatalf("the provider was closed %d times, want 1", n)
		}
	}
}

func TestManagerCloseClosesRetiringProvidersOnce(t *testing.T) {
	setReplacedProviderGrace(t, time.Hour)
	removed := &closeCounter{KMSProvider: newCountingKMSProvider()}
	mgr := &KMSManager{providers: map[string]KMSProvider{"p": removed}, bucketKMS: make(map[string]string)}
	if err := mgr.RemoveKMSProvider("p"); err != nil {
		t.Fatal(err)
	}
	retireProvider(mgr, "p", removed)
	other := &closeCounter{KMSProvider: newCountingKMSProvider()}
	retireProvider(&KMSManager{}, "other", other)
	defer cancelRetirement(other)

	if err := mgr.Close(); err != nil {
		t.Fatal(err)
	}
	if n := removed.count(); n != 1 {
		t.Fatalf("a provider retired twice was closed %d times, want 1", n)
	}
	if other.count() != 0 || !pendingRetirement(other) {
		t.Fatal("a manager closed a provider another manager retired")
	}
}

func TestRemovedDefaultProviderAddedBackIsNotGlobal(t *testing.T) {
	setReplacedProviderGrace(t, 0)
	RegisterProvider("removed-test", func(util.Configuration) (KMSProvider, error) {
		return newCloseTracker(), nil
	})
	provider := map[string]interface{}{"type": "removed-test", "cache_enabled": false}
	defer LoadKMSFromConfig(nil)

	if err := LoadKMSFromConfig(map[string]interface{}{
		"default_provider": "removed-b",
		"providers":        map[string]interface{}{"removed-a": provider, "removed-b": provider},
	}); err != nil {
		t.Fatal(err)
	}
	if err := GetKMSManager().RemoveKMSProvider("removed-b"); err != nil {
		t.Fatal(err)
	}
	if GetGlobalKMS() != nil {
		t.Fatal("the removed default provider is still global")
	}
	if err := GetKMSManager().AddKMSProvider("removed-b", &KMSConfig{Provider: "removed-test"}); err != nil {
		t.Fatal(err)
	}
	if GetGlobalKMS() != nil {
		t.Fatal("a provider added under the removed default provider's name became global")
	}
}

func TestRemovedProviderStaysOpenForRequestsInFlight(t *testing.T) {
	setReplacedProviderGrace(t, time.Hour)
	removed := newCloseTracker()
	mgr := &KMSManager{
		providers: map[string]KMSProvider{"p": removed},
		bucketKMS: make(map[string]string),
	}
	defer mgr.Close()
	if err := mgr.RemoveKMSProvider("p"); err != nil {
		t.Fatal(err)
	}

	if removed.isClosed() {
		t.Fatal("a removed provider was closed while requests may still be using it")
	}
}

func TestReplacedProviderStaysOpenForRequestsInFlight(t *testing.T) {
	setReplacedProviderGrace(t, time.Hour)
	var created []*closeTracker
	RegisterProvider("grace-test", func(util.Configuration) (KMSProvider, error) {
		p := newCloseTracker()
		created = append(created, p)
		return p, nil
	})
	mgr := &KMSManager{
		providers: make(map[string]KMSProvider),
		bucketKMS: make(map[string]string),
	}
	defer mgr.Close()
	for i := 0; i < 2; i++ {
		if err := mgr.AddKMSProvider("p", &KMSConfig{Provider: "grace-test"}); err != nil {
			t.Fatal(err)
		}
	}
	if created[0].isClosed() {
		t.Fatal("a reload closed the replaced provider while requests may still be using it")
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
