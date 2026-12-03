package kms

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

// ViperConfig interface extends Configuration with additional methods needed for KMS configuration
type ViperConfig interface {
	GetString(key string) string
	GetBool(key string) bool
	GetInt(key string) int
	GetStringSlice(key string) []string
	SetDefault(key string, value interface{})
	GetStringMap(key string) map[string]interface{}
	IsSet(key string) bool
}

// ConfigLoader handles loading KMS configurations from filer.toml
type ConfigLoader struct {
	viper   ViperConfig
	manager *KMSManager
}

// NewConfigLoader creates a new KMS configuration loader
func NewConfigLoader(v ViperConfig) *ConfigLoader {
	return &ConfigLoader{
		viper:   v,
		manager: GetKMSManager(),
	}
}

// LoadConfigurations loads all KMS provider configurations from filer.toml
func (loader *ConfigLoader) LoadConfigurations() error {
	// Check if KMS section exists
	if !loader.viper.IsSet("kms") {
		glog.V(1).Infof("No KMS configuration found in filer.toml")
		return nil
	}

	// Viper lowercases table names but not string values, so the values that name a provider
	// are lowercased to match.
	settings, err := parseKMSSettings(loader.viper.GetStringMap("kms"), strings.ToLower)
	if err != nil {
		return err
	}
	return loader.load(settings)
}

func (loader *ConfigLoader) load(s *kmsSettings) error {
	// S3 wraps and unwraps data keys with the default provider alone, so it comes from this
	// config and not from the manager, which still holds the providers earlier loads listed.
	if _, listed := s.providers[s.defaultProvider]; s.defaultProvider != "" && !listed {
		return fmt.Errorf("default KMS provider %s isn't listed under providers", s.defaultProvider)
	}
	if s.defaultProvider == "" && len(s.names) > 0 {
		s.defaultProvider = s.names[0]
		if len(s.names) > 1 {
			glog.Warningf("KMS default_provider isn't set, so S3 uses %s, the first provider by name. Adding a provider whose name sorts first would switch S3 to it, and objects encrypted before would be unreadable until default_provider names %s", s.defaultProvider, s.defaultProvider)
		}
	}

	// The default is loaded first, so a load that can't replace it fails before another
	// provider is replaced and closed while the global one may still point to it.
	if s.defaultProvider != "" {
		if err := loader.loadSingleKMSProvider(s.defaultProvider, s.providers[s.defaultProvider]); err != nil {
			return fmt.Errorf("failed to load default KMS provider %s: %w", s.defaultProvider, err)
		}
		glog.V(1).Infof("Loaded KMS provider: %s", s.defaultProvider)
		if err := loader.manager.SetDefaultKMSProvider(s.defaultProvider); err != nil {
			return fmt.Errorf("failed to set default KMS provider: %w", err)
		}
		if err := loader.initializeGlobalKMSProvider(s.defaultProvider); err != nil {
			glog.Warningf("Failed to initialize global KMS provider: %v", err)
		}
	}

	for _, name := range s.names {
		if name == s.defaultProvider {
			continue
		}
		if err := loader.loadSingleKMSProvider(name, s.providers[name]); err != nil {
			glog.Errorf("Failed to load KMS provider %s: %v", name, err)
			continue
		}
		glog.V(1).Infof("Loaded KMS provider: %s", name)
	}

	for bucket, name := range s.buckets {
		if err := loader.manager.SetBucketKMSProvider(bucket, name); err != nil {
			glog.Errorf("Failed to set KMS provider for bucket %s: %v", bucket, err)
			continue
		}
		glog.V(2).Infof("Set KMS provider for bucket %s to %s", bucket, name)
	}

	glog.V(1).Infof("KMS configuration loaded successfully")
	return nil
}

type kmsSettings struct {
	providers       map[string]interface{}
	names           []string
	defaultProvider string
	buckets         map[string]string
}

func parseKMSSettings(kmsConfig map[string]interface{}, providerName func(string) string) (*kmsSettings, error) {
	s := &kmsSettings{providers: make(map[string]interface{}), buckets: make(map[string]string)}

	providers, err := section(kmsConfig, "providers")
	if err != nil {
		return nil, err
	}
	for name, raw := range providers {
		if name == "" {
			glog.Errorf("Skipping a KMS provider with an empty name")
			continue
		}
		s.providers[name] = raw
		s.names = append(s.names, name)
	}
	sort.Strings(s.names)

	switch defaultProvider := kmsConfig["default_provider"].(type) {
	case nil:
	case string:
		s.defaultProvider = providerName(defaultProvider)
	default:
		return nil, fmt.Errorf("default_provider must be a string, got %T", defaultProvider)
	}
	buckets, err := section(kmsConfig, "buckets")
	if err != nil {
		return nil, err
	}
	for bucket, raw := range buckets {
		fields, ok := raw.(map[string]interface{})
		if !ok {
			glog.Errorf("Invalid KMS configuration for bucket %s, skipping the mapping", bucket)
			continue
		}
		provider, exists := fields["provider"]
		if !exists {
			continue
		}
		name, ok := provider.(string)
		if !ok {
			glog.Errorf("KMS provider for bucket %s must be a string, got %T, skipping the mapping", bucket, provider)
			continue
		}
		s.buckets[bucket] = providerName(name)
	}
	return s, nil
}

func section(config map[string]interface{}, key string) (map[string]interface{}, error) {
	switch table := config[key].(type) {
	case nil:
		return nil, nil
	case map[string]interface{}:
		return table, nil
	default:
		return nil, fmt.Errorf("invalid KMS %s configuration", key)
	}
}

func kmsProviderConfig(providerName string, raw interface{}) (*KMSConfig, error) {
	config, ok := raw.(map[string]interface{})
	if !ok {
		return nil, fmt.Errorf("invalid configuration for KMS provider %s", providerName)
	}

	// Get provider type
	providerType, exists := config["type"]
	if !exists {
		return nil, fmt.Errorf("provider type not specified for %s", providerName)
	}

	providerTypeStr, ok := providerType.(string)
	if !ok {
		return nil, fmt.Errorf("invalid provider type for %s", providerName)
	}

	// Get provider-specific configuration
	providerConfig := make(map[string]interface{})
	for key, value := range config {
		if key != "type" {
			providerConfig[key] = value
		}
	}

	// Set default cache settings if not specified
	settings := &configAdapter{config: providerConfig}
	settings.SetDefault("cache_enabled", true)
	settings.SetDefault("cache_ttl", "1h")
	settings.SetDefault("max_cache_size", DefaultDataKeyCacheSize)

	cacheEnabled, err := typed[bool](settings, "cache_enabled")
	if err != nil {
		return nil, fmt.Errorf("invalid configuration for KMS provider %s: %w", providerName, err)
	}
	ttl, err := typed[string](settings, "cache_ttl")
	if err != nil {
		return nil, fmt.Errorf("invalid configuration for KMS provider %s: %w", providerName, err)
	}
	cacheTTL, err := time.ParseDuration(ttl)
	if err != nil {
		return nil, fmt.Errorf("invalid configuration for KMS provider %s: cache_ttl: %w", providerName, err)
	}
	maxCacheSize, err := typed[int](settings, "max_cache_size")
	if err != nil {
		return nil, fmt.Errorf("invalid configuration for KMS provider %s: %w", providerName, err)
	}

	return &KMSConfig{
		Provider:     providerTypeStr,
		Config:       providerConfig,
		CacheEnabled: cacheEnabled,
		CacheTTL:     cacheTTL,
		MaxCacheSize: maxCacheSize,
	}, nil
}

// loadSingleKMSProvider loads a single KMS provider configuration
func (loader *ConfigLoader) loadSingleKMSProvider(providerName string, config interface{}) error {
	kmsConfig, err := kmsProviderConfig(providerName, config)
	if err != nil {
		return err
	}

	// Add the provider to the KMS manager
	if err := loader.manager.AddKMSProvider(providerName, kmsConfig); err != nil {
		return err
	}

	// Test the provider with a health check
	if provider, err := loader.manager.GetKMSProviderByName(providerName); err == nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := checkHealth(ctx, provider); err != nil {
			glog.Warningf("KMS provider %s health check failed: %v", providerName, err)
		}
	}

	return nil
}

// initializeGlobalKMSProvider initializes the global KMS provider for backwards compatibility
func (loader *ConfigLoader) initializeGlobalKMSProvider(defaultProviderName string) error {
	if defaultProviderName == "" {
		glog.V(2).Infof("No KMS providers configured, skipping global KMS initialization")
		return nil
	}

	// Get the provider from the manager
	provider, err := loader.manager.GetKMSProviderByName(defaultProviderName)
	if err != nil {
		return fmt.Errorf("failed to get KMS provider %s: %w", defaultProviderName, err)
	}

	// Set as global KMS provider
	SetGlobalKMSProvider(provider)
	glog.V(1).Infof("Initialized global KMS provider: %s", defaultProviderName)

	return nil
}

// ValidateConfiguration validates the KMS configuration
func (loader *ConfigLoader) ValidateConfiguration() error {
	providers := loader.manager.ListKMSProviders()
	if len(providers) == 0 {
		glog.V(1).Infof("No KMS providers configured")
		return nil
	}

	// Test connectivity to all providers
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	health := loader.manager.GetKMSHealth(ctx)
	hasHealthyProvider := false

	for providerName, err := range health {
		if err != nil {
			glog.Warningf("KMS provider %s is unhealthy: %v", providerName, err)
		} else {
			hasHealthyProvider = true
			glog.V(2).Infof("KMS provider %s is healthy", providerName)
		}
	}

	if !hasHealthyProvider {
		glog.Warningf("No healthy KMS providers found")
	}

	return nil
}

// LoadKMSFromConfig loads KMS configuration directly from parsed JSON data
func LoadKMSFromConfig(kmsConfig interface{}) error {
	kmsMap, ok := kmsConfig.(map[string]interface{})
	if !ok {
		return fmt.Errorf("invalid KMS configuration format")
	}

	settings, err := parseKMSSettings(kmsMap, func(name string) string { return name })
	if err != nil {
		return err
	}
	loader := &ConfigLoader{manager: GetKMSManager()}
	if err := loader.load(settings); err != nil {
		return err
	}
	return loader.ValidateConfiguration()
}
