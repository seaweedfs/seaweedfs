package util

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/karlseguin/ccache/v2"
	"github.com/seaweedfs/seaweedfs/weed/glog"
)

const lookupTimeout = 30 * time.Second

// DetachedLookup is the context to read a policy or a role from the filer with. A
// client that closes its side of the connection still gets the answer these give.
func DetachedLookup(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), lookupTimeout)
}

// CacheableStore defines the interface for stores that can be cached
type CacheableStore[T any] interface {
	Get(ctx context.Context, filerAddress string, key string) (T, error)
	Store(ctx context.Context, filerAddress string, key string, value T) error
	Delete(ctx context.Context, filerAddress string, key string) error
	List(ctx context.Context, filerAddress string) ([]string, error)
}

// CopyFunction defines how to deep copy cached values
type CopyFunction[T any] func(T) T

// CachedStore provides generic TTL caching for any store type
type CachedStore[T any] struct {
	baseStore CacheableStore[T]
	cache     *ccache.Cache
	listCache *ccache.Cache
	copyFunc  CopyFunction[T]
	notFound  error
	ttl       time.Duration
	listTTL   time.Duration

	// mu keeps what is read from the base store while something changes out of the cache:
	// it may be from before the change.
	mu      sync.Mutex
	changes uint64
}

// ErrUndecodable is the error of a base store for an item whose stored content
// cannot be decoded. The cached item does not stand in for it.
var ErrUndecodable = errors.New("stored content cannot be decoded")

// CachedStoreConfig holds configuration for the generic cached store
type CachedStoreConfig struct {
	TTL          time.Duration
	ListTTL      time.Duration
	MaxCacheSize int64
	// NotFound is the error of the base store for an item that does not exist
	NotFound error
}

// NewCachedStore creates a new generic cached store
func NewCachedStore[T any](
	baseStore CacheableStore[T],
	copyFunc CopyFunction[T],
	config CachedStoreConfig,
) *CachedStore[T] {
	// Apply defaults
	if config.TTL == 0 {
		config.TTL = 5 * time.Minute
	}
	if config.ListTTL == 0 {
		config.ListTTL = 1 * time.Minute
	}
	if config.MaxCacheSize == 0 {
		config.MaxCacheSize = 1000
	}

	// Create ccache instances
	pruneCount := config.MaxCacheSize >> 3
	if pruneCount <= 0 {
		pruneCount = 100
	}

	return &CachedStore[T]{
		baseStore: baseStore,
		cache:     ccache.New(ccache.Configure().MaxSize(config.MaxCacheSize).ItemsToPrune(uint32(pruneCount))),
		listCache: ccache.New(ccache.Configure().MaxSize(100).ItemsToPrune(10)),
		copyFunc:  copyFunc,
		notFound:  config.NotFound,
		ttl:       config.TTL,
		listTTL:   config.ListTTL,
	}
}

// Get retrieves an item with caching
func (c *CachedStore[T]) Get(ctx context.Context, filerAddress string, key string) (T, error) {
	// Try cache first
	item := c.cache.Get(key)
	if item != nil && !item.Expired() {
		// Cache hit - return cached item (DO NOT extend TTL)
		value := item.Value().(T)
		glog.V(4).Infof("Cache hit for key %s", key)
		return c.copyFunc(value), nil
	}

	// Cache miss - fetch from base store
	changes := c.changeCount()
	glog.V(4).Infof("Cache miss for key %s, fetching from store", key)
	value, err := c.baseStore.Get(ctx, filerAddress, key)
	if err != nil {
		if item != nil {
			if !errors.Is(err, c.notFound) && !errors.Is(err, ErrUndecodable) {
				glog.V(1).Infof("using the expired cache entry of %s, reading it again failed: %v", key, err)
				return c.copyFunc(item.Value().(T)), nil
			}
			c.cache.Delete(key)
		}
		var zero T
		return zero, err
	}

	// Cache the result with TTL
	if c.setUnchanged(c.cache, key, c.copyFunc(value), c.ttl, changes) {
		glog.V(3).Infof("Cached key %s with TTL %v", key, c.ttl)
	}
	return value, nil
}

// Store stores an item and invalidates cache
func (c *CachedStore[T]) Store(ctx context.Context, filerAddress string, key string, value T) error {
	// Store in base store
	err := c.baseStore.Store(ctx, filerAddress, key, value)
	c.invalidate(key, err)
	if err != nil {
		return err
	}

	glog.V(3).Infof("Stored and invalidated cache for key %s", key)
	return nil
}

// Delete deletes an item and invalidates cache
func (c *CachedStore[T]) Delete(ctx context.Context, filerAddress string, key string) error {
	// Delete from base store
	err := c.baseStore.Delete(ctx, filerAddress, key)
	c.invalidate(key, err)
	if err != nil {
		return err
	}

	glog.V(3).Infof("Deleted and invalidated cache for key %s", key)
	return nil
}

// List lists all items with caching
func (c *CachedStore[T]) List(ctx context.Context, filerAddress string) ([]string, error) {
	const listCacheKey = "item_list"

	// Try list cache first
	item := c.listCache.Get(listCacheKey)
	if item != nil && !item.Expired() {
		// Cache hit - return cached list (DO NOT extend TTL)
		items := item.Value().([]string)
		glog.V(4).Infof("List cache hit, returning %d items", len(items))
		return append([]string(nil), items...), nil // Return a copy
	}

	// Cache miss - fetch from base store
	changes := c.changeCount()
	glog.V(4).Infof("List cache miss, fetching from store")
	items, err := c.baseStore.List(ctx, filerAddress)
	if err != nil {
		return nil, err
	}

	// Cache the result with TTL (store a copy)
	itemsCopy := append([]string(nil), items...)
	if c.setUnchanged(c.listCache, listCacheKey, itemsCopy, c.listTTL, changes) {
		glog.V(3).Infof("Cached list with %d entries, TTL %v", len(items), c.listTTL)
	}
	return items, nil
}

func (c *CachedStore[T]) changeCount() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.changes
}

// setUnchanged caches a value whose read began at the given change count, unless
// something changed since.
func (c *CachedStore[T]) setUnchanged(cache *ccache.Cache, key string, value any, ttl time.Duration, changes uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.changes != changes {
		return false
	}
	cache.Set(key, value, ttl)
	return true
}

// invalidate follows a write of an item. After one that failed, the cached item may be
// out of date: it is read again, and used for as long as that fails.
func (c *CachedStore[T]) invalidate(key string, writeErr error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.changes++
	c.listCache.Clear()
	if writeErr == nil {
		c.cache.Delete(key)
	} else if item := c.cache.Get(key); item != nil {
		item.Extend(-time.Second)
	}
}

// ExpireCache makes the next lookup of each item read the store again. The cached
// item is used for as long as that fails.
func (c *CachedStore[T]) ExpireCache() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.changes++
	c.cache.ForEachFunc(func(_ string, item *ccache.Item) bool {
		item.Extend(-time.Second)
		return true
	})
	c.listCache.Clear()
}

// ClearCache clears all cached entries
func (c *CachedStore[T]) ClearCache() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.changes++
	c.cache.Clear()
	c.listCache.Clear()
	glog.V(2).Infof("Cleared all cache entries")
}

// GetCacheStats returns cache statistics
func (c *CachedStore[T]) GetCacheStats() map[string]interface{} {
	return map[string]interface{}{
		"itemCache": map[string]interface{}{
			"size": c.cache.ItemCount(),
			"ttl":  c.ttl.String(),
		},
		"listCache": map[string]interface{}{
			"size": c.listCache.ItemCount(),
			"ttl":  c.listTTL.String(),
		},
	}
}
