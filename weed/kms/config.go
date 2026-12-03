package kms

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// KMSManager manages KMS provider instances and configurations
type KMSManager struct {
	// writeMu serializes the changes to providers, which can wait on a provider being created,
	// so a load can't swap back in an instance another change has already closed.
	writeMu    sync.Mutex
	mu         sync.RWMutex
	providers  map[string]KMSProvider // provider name -> provider instance
	bucketKMS  map[string]string      // bucket name -> provider name
	defaultKMS string                 // default KMS provider name, the one S3 uses
}

// KMSConfig represents a complete KMS provider configuration
type KMSConfig struct {
	Provider     string                 `json:"provider"`       // Provider type (aws, azure, gcp, local)
	Config       map[string]interface{} `json:"config"`         // Provider-specific configuration
	CacheEnabled bool                   `json:"cache_enabled"`  // Enable data key caching
	CacheTTL     time.Duration          `json:"cache_ttl"`      // Cache TTL (default: 1 hour)
	MaxCacheSize int                    `json:"max_cache_size"` // Maximum cached keys (default: 1000)
}

// BucketKMSConfig represents KMS configuration for a specific bucket
type BucketKMSConfig struct {
	Provider  string            `json:"provider"`   // KMS provider to use
	KeyID     string            `json:"key_id"`     // Default KMS key ID for this bucket
	BucketKey bool              `json:"bucket_key"` // Enable S3 Bucket Keys optimization
	Context   map[string]string `json:"context"`    // Additional encryption context
	Enabled   bool              `json:"enabled"`    // Whether KMS encryption is enabled
}

// configAdapter adapts KMSConfig.Config to util.Configuration interface
type configAdapter struct {
	config map[string]interface{}
	errs   []error
}

// GetConfigMap returns the underlying configuration map for direct access
func (c *configAdapter) GetConfigMap() map[string]interface{} {
	return c.config
}

// value matches the key ignoring case if it isn't found as given, as Viper lowercases the
// keys of a TOML configuration. Of keys that differ only in case the first in sorted order
// wins, so every load of the same configuration reads the same one.
func (c *configAdapter) value(key string) (interface{}, bool) {
	if val, ok := c.config[key]; ok {
		return val, true
	}
	match, found := "", false
	for k := range c.config {
		if strings.EqualFold(k, key) && (!found || k < match) {
			match, found = k, true
		}
	}
	if !found {
		return nil, false
	}
	return c.config[match], true
}

func (c *configAdapter) Get(key string) interface{} {
	val, _ := c.value(key)
	return val
}

// typed reads key as a T. TOML decodes integers as int64 and JSON as float64, so a whole
// number of either reads as an int.
func typed[T any](c *configAdapter, key string) (T, error) {
	var zero T
	val, ok := c.value(key)
	if !ok || val == nil {
		return zero, nil
	}
	if v, ok := val.(T); ok {
		return v, nil
	}
	switch v := val.(type) {
	case int64:
		if i, ok := any(int(v)).(T); ok && int64(int(v)) == v {
			return i, nil
		}
	case float64:
		if i, ok := any(int(v)).(T); ok && float64(int(v)) == v {
			return i, nil
		}
	case []interface{}:
		list := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok {
				list = append(list, s)
			}
		}
		if l, ok := any(list).(T); ok && len(list) == len(v) {
			return l, nil
		}
	}
	return zero, fmt.Errorf("%s: expected %T, got %T", key, zero, val)
}

// get is typed for the util.Configuration getters, which return no error. It keeps the error
// for checked, so a provider that read a setting of the wrong type fails to load rather than
// running without it.
func get[T any](c *configAdapter, key string) T {
	v, err := typed[T](c, key)
	if err != nil {
		c.errs = append(c.errs, err)
	}
	return v
}

// checked fails a provider built from c if it read a setting of the wrong type. c may be nil.
func (c *configAdapter) checked(provider KMSProvider, err error) (KMSProvider, error) {
	if c == nil || len(c.errs) == 0 {
		return provider, err
	}
	if err == nil && provider != nil {
		provider.Close()
	}
	return nil, errors.Join(append(c.errs, err)...)
}

func (c *configAdapter) GetString(key string) string { return get[string](c, key) }

func (c *configAdapter) GetBool(key string) bool { return get[bool](c, key) }

func (c *configAdapter) GetInt(key string) int { return get[int](c, key) }

func (c *configAdapter) GetStringSlice(key string) []string { return get[[]string](c, key) }

func (c *configAdapter) SetDefault(key string, value interface{}) {
	if c.config == nil {
		c.config = make(map[string]interface{})
	}
	if v, exists := c.value(key); !exists || v == nil {
		c.config[key] = value
	}
}

var (
	globalKMSManager *KMSManager
	globalKMSMutex   sync.RWMutex

	// Global KMS provider for legacy compatibility. Without it the global provider is the
	// manager's default one, looked up on each use as a reload replaces the instance.
	globalKMSProvider KMSProvider

	// replacedProviderGrace is how long a provider that's replaced or removed stays open, for
	// the requests that fetched it just before.
	replacedProviderGrace = time.Minute
)

// InitializeGlobalKMS initializes the global KMS provider
func InitializeGlobalKMS(config *KMSConfig) error {
	if config == nil || config.Provider == "" {
		return fmt.Errorf("KMS configuration is required")
	}

	// Adapt the config to util.Configuration interface
	var settings *configAdapter
	var providerConfig util.Configuration
	if config.Config != nil {
		settings = &configAdapter{config: config.Config}
		providerConfig = settings
	}

	provider, err := settings.checked(NewProvider(config.Provider, providerConfig))
	if err != nil {
		return err
	}
	setGlobalKMSProvider(wrapWithCacheIfEnabled(provider, config), true)
	return nil
}

// GetGlobalKMS returns the global KMS provider
func GetGlobalKMS() KMSProvider {
	globalKMSMutex.RLock()
	provider, manager := globalKMSProvider, globalKMSManager
	globalKMSMutex.RUnlock()

	if provider != nil || manager == nil {
		return provider
	}
	return manager.defaultProvider()
}

func (km *KMSManager) defaultProvider() KMSProvider {
	km.mu.RLock()
	defer km.mu.RUnlock()
	return km.providers[km.defaultKMS]
}

// IsKMSEnabled returns true if KMS is enabled globally
func IsKMSEnabled() bool {
	return GetGlobalKMS() != nil
}

// SetGlobalKMSProvider sets the global KMS provider.
// This is mainly for backward compatibility. The caller keeps ownership of provider. Passing nil
// hands the global provider back to the KMS manager's default provider.
func SetGlobalKMSProvider(provider KMSProvider) {
	setGlobalKMSProvider(provider, false)
}

// setGlobalKMSProvider closes only a provider whose retirement it held: one retired while it
// was global, or one InitializeGlobalKMS created. A caller can pass one its owner has already
// closed, so taking ownership of what it's given would close that one twice.
func setGlobalKMSProvider(provider KMSProvider, owned bool) {
	globalKMSMutex.Lock()
	defer globalKMSMutex.Unlock()
	previous := globalKMSProvider
	if provider == previous {
		return
	}
	globalKMSProvider = provider

	retiring.Lock()
	defer retiring.Unlock()
	if owned {
		retiring.providers[provider] = &retirement{name: "global"}
	} else {
		holdRetirement(provider)
	}
	releaseRetirement(previous)
}

func containsProvider(providers map[string]KMSProvider, provider KMSProvider) bool {
	for _, p := range providers {
		if p == provider {
			return true
		}
	}
	return false
}

// retiring holds the providers that are replaced or removed until their grace period ends, so
// each is closed once however often it's retired. One that's global is held, with no timer,
// until it isn't anymore.
var retiring = struct {
	sync.Mutex
	providers map[KMSProvider]*retirement
}{providers: make(map[KMSProvider]*retirement)}

type retirement struct {
	owner *KMSManager
	name  string
	timer *time.Timer // nil while held
}

func retireProvider(owner *KMSManager, name string, provider KMSProvider) {
	globalKMSMutex.RLock()
	defer globalKMSMutex.RUnlock()
	retiring.Lock()
	defer retiring.Unlock()
	if _, pending := retiring.providers[provider]; pending {
		return
	}
	r := &retirement{owner: owner, name: name}
	retiring.providers[provider] = r
	if provider != globalKMSProvider {
		r.start(provider)
	}
}

// start runs with retiring locked.
func (r *retirement) start(provider KMSProvider) {
	r.timer = time.AfterFunc(replacedProviderGrace, func() { r.expire(provider) })
}

// expire closes provider only if r is still its retirement, as a timer that fired can run after
// the retirement was held, canceled or closed.
func (r *retirement) expire(provider KMSProvider) {
	retiring.Lock()
	due := retiring.providers[provider] == r
	if due {
		delete(retiring.providers, provider)
	}
	retiring.Unlock()
	if due {
		if err := provider.Close(); err != nil {
			glog.Errorf("Failed to close KMS provider %s: %v", r.name, err)
		}
	}
}

// holdRetirement runs with globalKMSMutex and retiring locked. It replaces the retirement, so
// a timer that has fired already doesn't find it due.
func holdRetirement(provider KMSProvider) {
	if r, pending := retiring.providers[provider]; pending && r.timer != nil {
		r.timer.Stop()
		retiring.providers[provider] = &retirement{owner: r.owner, name: r.name}
	}
}

// releaseRetirement runs with globalKMSMutex and retiring locked.
func releaseRetirement(provider KMSProvider) {
	if r, pending := retiring.providers[provider]; pending && r.timer == nil {
		r.start(provider)
	}
}

// InitializeKMSManager initializes the global KMS manager
func InitializeKMSManager() *KMSManager {
	globalKMSMutex.Lock()
	defer globalKMSMutex.Unlock()

	if globalKMSManager == nil {
		globalKMSManager = &KMSManager{
			providers: make(map[string]KMSProvider),
			bucketKMS: make(map[string]string),
		}
		glog.V(1).Infof("KMS Manager initialized")
	}

	return globalKMSManager
}

// GetKMSManager returns the global KMS manager
func GetKMSManager() *KMSManager {
	globalKMSMutex.RLock()
	manager := globalKMSManager
	globalKMSMutex.RUnlock()

	if manager == nil {
		return InitializeKMSManager()
	}

	return manager
}

// AddKMSProvider adds a KMS provider configuration
func (km *KMSManager) AddKMSProvider(name string, config *KMSConfig) error {
	if name == "" {
		return fmt.Errorf("provider name cannot be empty")
	}

	if config == nil {
		return fmt.Errorf("KMS configuration cannot be nil")
	}

	km.writeMu.Lock()
	defer km.writeMu.Unlock()

	provider, err := newManagedProvider(config)
	if err != nil {
		return fmt.Errorf("failed to create KMS provider %s: %w", name, err)
	}

	km.mu.Lock()
	existingProvider, exists := km.providers[name]
	km.providers[name] = provider
	km.mu.Unlock()

	if exists {
		retireProvider(km, name, existingProvider)
	}

	glog.V(1).Infof("Added KMS provider %s (type: %s)", name, config.Provider)
	return nil
}

// newManagedProvider builds an instance of its own, as a cached registry instance would be the
// one a reload closes and then hands back. It runs without the manager's lock, so a slow
// provider doesn't hold up lookups.
func newManagedProvider(config *KMSConfig) (KMSProvider, error) {
	settings := &configAdapter{config: config.Config}
	provider, err := settings.checked(NewProvider(config.Provider, settings))
	if err != nil {
		return nil, err
	}

	// Wrap with a decrypted-data-key cache when enabled so repeated reads of
	// the same SSE-KMS object avoid a KMS round-trip per read.
	return wrapWithCacheIfEnabled(provider, config), nil
}

// load builds a new instance of every provider, so a configuration change always takes
// effect. Only the default provider, which S3 uses, failing fails the load; any other provider
// that fails keeps its previous instance.
func (km *KMSManager) load(s *kmsSettings) error {
	km.writeMu.Lock()
	defer km.writeMu.Unlock()

	km.mu.RLock()
	current, previousDefault := km.providers, km.defaultKMS
	km.mu.RUnlock()

	build := func(name string) (KMSProvider, error) {
		config, err := kmsProviderConfig(name, s.providers[name])
		if err != nil {
			return nil, err
		}
		provider, err := newManagedProvider(config)
		if err != nil {
			return nil, fmt.Errorf("failed to create KMS provider %s: %w", name, err)
		}
		return provider, nil
	}
	providers := make(map[string]KMSProvider, len(s.providers))
	if s.defaultProvider != "" {
		provider, err := build(s.defaultProvider)
		if err != nil {
			return err
		}
		providers[s.defaultProvider] = provider
	}
	for _, name := range s.names {
		if name == s.defaultProvider {
			continue
		}
		provider, err := build(name)
		if err != nil {
			glog.Errorf("%v, keeping its previous instance if any", err)
			if previous, ok := current[name]; ok {
				providers[name] = previous
			}
			continue
		}
		providers[name] = provider
	}

	buckets := make(map[string]string, len(s.buckets))
	for bucket, name := range s.buckets {
		if _, ok := providers[name]; !ok {
			glog.Errorf("KMS provider %s for bucket %s isn't loaded, skipping the mapping", name, bucket)
			continue
		}
		buckets[bucket] = name
	}

	// The explicit global provider is cleared in the same step, so it can't be set in between
	// to a provider this load then retires or releases.
	globalKMSMutex.Lock()
	km.mu.Lock()
	km.providers, km.bucketKMS, km.defaultKMS = providers, buckets, s.defaultProvider
	km.mu.Unlock()
	if km == globalKMSManager && globalKMSProvider != nil {
		retiring.Lock()
		releaseRetirement(globalKMSProvider)
		retiring.Unlock()
		globalKMSProvider = nil
	}
	globalKMSMutex.Unlock()

	switch {
	case previousDefault == "" || previousDefault == s.defaultProvider:
	case s.defaultProvider == "":
		glog.Warningf("The KMS configuration lists no providers anymore, so SSE-KMS requests fail")
	default:
		glog.Warningf("The default KMS provider changes from %s to %s", previousDefault, s.defaultProvider)
	}
	for name, provider := range current {
		if providers[name] != provider {
			retireProvider(km, name, provider)
		}
	}
	return nil
}

// SetDefaultKMSProvider sets the default KMS provider
func (km *KMSManager) SetDefaultKMSProvider(name string) error {
	km.mu.Lock()
	_, exists := km.providers[name]
	if exists {
		km.defaultKMS = name
	}
	km.mu.Unlock()

	if !exists {
		return fmt.Errorf("KMS provider %s does not exist", name)
	}

	glog.V(1).Infof("Set default KMS provider to %s", name)
	return nil
}

// SetBucketKMSProvider sets the KMS provider for a specific bucket
func (km *KMSManager) SetBucketKMSProvider(bucket, providerName string) error {
	if bucket == "" {
		return fmt.Errorf("bucket name cannot be empty")
	}

	km.mu.Lock()
	_, exists := km.providers[providerName]
	if exists {
		km.bucketKMS[bucket] = providerName
	}
	km.mu.Unlock()

	if !exists {
		return fmt.Errorf("KMS provider %s does not exist", providerName)
	}

	glog.V(2).Infof("Set KMS provider for bucket %s to %s", bucket, providerName)
	return nil
}

// GetKMSProvider returns the KMS provider for a bucket (or default if not configured)
func (km *KMSManager) GetKMSProvider(bucket string) (KMSProvider, error) {
	km.mu.RLock()
	defer km.mu.RUnlock()

	// Try bucket-specific provider first
	if bucket != "" {
		if providerName, exists := km.bucketKMS[bucket]; exists {
			if provider, exists := km.providers[providerName]; exists {
				return provider, nil
			}
		}
	}

	// Fall back to default provider
	if km.defaultKMS != "" {
		if provider, exists := km.providers[km.defaultKMS]; exists {
			return provider, nil
		}
	}

	// No provider configured
	return nil, fmt.Errorf("no KMS provider configured for bucket %s", bucket)
}

// GetKMSProviderByName returns a specific KMS provider by name
func (km *KMSManager) GetKMSProviderByName(name string) (KMSProvider, error) {
	km.mu.RLock()
	defer km.mu.RUnlock()

	provider, exists := km.providers[name]
	if !exists {
		return nil, fmt.Errorf("KMS provider %s not found", name)
	}

	return provider, nil
}

// ListKMSProviders returns all configured KMS provider names in name order
func (km *KMSManager) ListKMSProviders() []string {
	km.mu.RLock()
	defer km.mu.RUnlock()

	names := make([]string, 0, len(km.providers))
	for name := range km.providers {
		names = append(names, name)
	}
	sort.Strings(names)

	return names
}

// GetBucketKMSProvider returns the KMS provider name for a bucket
func (km *KMSManager) GetBucketKMSProvider(bucket string) string {
	km.mu.RLock()
	defer km.mu.RUnlock()

	if providerName, exists := km.bucketKMS[bucket]; exists {
		return providerName
	}

	return km.defaultKMS
}

// RemoveKMSProvider removes a KMS provider
func (km *KMSManager) RemoveKMSProvider(name string) error {
	km.writeMu.Lock()
	defer km.writeMu.Unlock()

	km.mu.Lock()
	provider, exists := km.providers[name]
	if !exists {
		km.mu.Unlock()
		return fmt.Errorf("KMS provider %s does not exist", name)
	}

	// Remove from maps
	delete(km.providers, name)

	// Remove from bucket associations
	for bucket, providerName := range km.bucketKMS {
		if providerName == name {
			delete(km.bucketKMS, bucket)
		}
	}

	// Clear default if it was this provider
	if km.defaultKMS == name {
		km.defaultKMS = ""
	}
	km.mu.Unlock()

	retireProvider(km, name, provider)
	glog.V(1).Infof("Removed KMS provider %s", name)
	return nil
}

// Close closes all KMS providers, including the ones it replaced or removed that are still
// in their grace period, and cleans up resources
func (km *KMSManager) Close() error {
	km.writeMu.Lock()
	defer km.writeMu.Unlock()

	// An explicit global provider that's one of these is cleared, so it isn't used closed.
	globalKMSMutex.Lock()
	km.mu.Lock()
	providers := km.providers
	km.providers = make(map[string]KMSProvider)
	km.bucketKMS = make(map[string]string)
	km.defaultKMS = ""
	km.mu.Unlock()
	retiring.Lock()
	retired := make(map[KMSProvider]string)
	for provider, r := range retiring.providers {
		if r.owner == km {
			if r.timer != nil {
				r.timer.Stop()
			}
			delete(retiring.providers, provider)
			retired[provider] = r.name
		}
	}
	retiring.Unlock()
	if _, closing := retired[globalKMSProvider]; closing || containsProvider(providers, globalKMSProvider) {
		globalKMSProvider = nil
	}
	globalKMSMutex.Unlock()

	var allErrors []error
	closeProvider := func(name string, provider KMSProvider) {
		if err := provider.Close(); err != nil {
			allErrors = append(allErrors, fmt.Errorf("failed to close KMS provider %s: %w", name, err))
		}
	}
	for name, provider := range providers {
		closeProvider(name, provider)
	}
	for provider, name := range retired {
		closeProvider(name, provider)
	}

	if len(allErrors) > 0 {
		return fmt.Errorf("errors closing KMS providers: %v", allErrors)
	}

	glog.V(1).Infof("KMS Manager closed")
	return nil
}

// GenerateDataKeyForBucket generates a data key using the appropriate KMS provider for a bucket
func (km *KMSManager) GenerateDataKeyForBucket(ctx context.Context, bucket, keyID string, keySpec KeySpec, encryptionContext map[string]string) (*GenerateDataKeyResponse, error) {
	provider, err := km.GetKMSProvider(bucket)
	if err != nil {
		return nil, fmt.Errorf("failed to get KMS provider for bucket %s: %w", bucket, err)
	}

	req := &GenerateDataKeyRequest{
		KeyID:             keyID,
		KeySpec:           keySpec,
		EncryptionContext: encryptionContext,
	}

	return provider.GenerateDataKey(ctx, req)
}

// DecryptForBucket decrypts a data key using the appropriate KMS provider for a bucket
func (km *KMSManager) DecryptForBucket(ctx context.Context, bucket string, ciphertextBlob []byte, encryptionContext map[string]string) (*DecryptResponse, error) {
	provider, err := km.GetKMSProvider(bucket)
	if err != nil {
		return nil, fmt.Errorf("failed to get KMS provider for bucket %s: %w", bucket, err)
	}

	req := &DecryptRequest{
		CiphertextBlob:    ciphertextBlob,
		EncryptionContext: encryptionContext,
	}

	return provider.Decrypt(ctx, req)
}

// ValidateKeyForBucket validates that a KMS key exists and is usable for a bucket
func (km *KMSManager) ValidateKeyForBucket(ctx context.Context, bucket, keyID string) error {
	provider, err := km.GetKMSProvider(bucket)
	if err != nil {
		return fmt.Errorf("failed to get KMS provider for bucket %s: %w", bucket, err)
	}

	req := &DescribeKeyRequest{KeyID: keyID}
	resp, err := provider.DescribeKey(ctx, req)
	if err != nil {
		return fmt.Errorf("failed to validate key %s for bucket %s: %w", keyID, bucket, err)
	}

	// Check key state
	if resp.KeyState != KeyStateEnabled {
		return fmt.Errorf("key %s is not enabled (state: %s)", keyID, resp.KeyState)
	}

	// Check key usage
	if resp.KeyUsage != KeyUsageEncryptDecrypt && resp.KeyUsage != KeyUsageGenerateDataKey {
		return fmt.Errorf("key %s cannot be used for encryption (usage: %s)", keyID, resp.KeyUsage)
	}

	return nil
}

// GetKMSHealth returns health status of all KMS providers
func (km *KMSManager) GetKMSHealth(ctx context.Context) map[string]error {
	// The checks run without the lock: one can wait on a remote KMS for its whole timeout,
	// and a writer queued behind it would block every request looking up a provider.
	km.mu.RLock()
	providers := make(map[string]KMSProvider, len(km.providers))
	for name, provider := range km.providers {
		providers[name] = provider
	}
	km.mu.RUnlock()

	health := make(map[string]error, len(providers))
	var mu sync.Mutex
	var wg sync.WaitGroup
	for name, provider := range providers {
		wg.Go(func() {
			err := checkHealth(ctx, provider)
			mu.Lock()
			health[name] = err
			mu.Unlock()
		})
	}
	wg.Wait()
	return health
}

// checkHealth asks for a key that doesn't exist, so NotFound means the KMS is reachable.
func checkHealth(ctx context.Context, provider KMSProvider) error {
	_, err := provider.DescribeKey(ctx, &DescribeKeyRequest{KeyID: "health-check-dummy-key"})
	var kmsErr *KMSError
	if errors.As(err, &kmsErr) && kmsErr.Code == ErrCodeNotFoundException {
		return nil
	}
	return err
}
