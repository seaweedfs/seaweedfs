package util

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

var errNotFound = errors.New("not found")

type mapStore struct {
	values map[string]string
	err    error
}

func (s *mapStore) Get(_ context.Context, _ string, key string) (string, error) {
	if s.err != nil {
		return "", s.err
	}
	value, found := s.values[key]
	if !found {
		return "", errNotFound
	}
	return value, nil
}

func (s *mapStore) Store(_ context.Context, _ string, key string, value string) error {
	if s.err == nil {
		s.values[key] = value
	}
	return s.err
}

func (s *mapStore) Delete(_ context.Context, _ string, key string) error {
	if s.err == nil {
		delete(s.values, key)
	}
	return s.err
}

func (s *mapStore) List(context.Context, string) ([]string, error) {
	var keys []string
	for key := range s.values {
		keys = append(keys, key)
	}
	return keys, nil
}

func newTestCachedStore(ttl time.Duration) (*CachedStore[string], *mapStore) {
	base := &mapStore{values: map[string]string{"a": "1"}}
	return NewCachedStore[string](base, func(value string) string { return value }, CachedStoreConfig{TTL: ttl, ListTTL: ttl, NotFound: errNotFound}), base
}

func TestCachedStoreReadsExpiredItemsAgain(t *testing.T) {
	ctx := context.Background()
	// A negative TTL: every item has expired when it is looked up.
	cached, base := newTestCachedStore(-time.Second)

	value, err := cached.Get(ctx, "", "a")
	require.NoError(t, err)
	require.Equal(t, "1", value)
	keys, err := cached.List(ctx, "")
	require.NoError(t, err)
	require.Equal(t, []string{"a"}, keys)

	base.values["a"] = "2"
	value, err = cached.Get(ctx, "", "a")
	require.NoError(t, err)
	require.Equal(t, "2", value)

	base.err = errors.New("unavailable")
	value, err = cached.Get(ctx, "", "a")
	require.NoError(t, err)
	require.Equal(t, "2", value, "kept while the store cannot be read")
	_, err = cached.Get(ctx, "", "b")
	require.ErrorIs(t, err, base.err)

	base.err = nil
	delete(base.values, "a")
	_, err = cached.Get(ctx, "", "a")
	require.ErrorIs(t, err, errNotFound)
	base.err = errors.New("unavailable")
	_, err = cached.Get(ctx, "", "a")
	require.ErrorIs(t, err, base.err, "a deleted item does not come back")
	base.err = nil
	keys, err = cached.List(ctx, "")
	require.NoError(t, err)
	require.Empty(t, keys)
}

// A document that was replaced with one that cannot be decoded stops applying.
func TestCachedStoreDropsUndecodableItem(t *testing.T) {
	ctx := context.Background()
	cached, base := newTestCachedStore(-time.Second)
	_, err := cached.Get(ctx, "", "a")
	require.NoError(t, err)

	base.err = fmt.Errorf("item a: %w", ErrUndecodable)
	_, err = cached.Get(ctx, "", "a")
	require.ErrorIs(t, err, ErrUndecodable)
	base.err = errors.New("unavailable")
	_, err = cached.Get(ctx, "", "a")
	require.ErrorIs(t, err, base.err, "the earlier item does not come back")
}

// A write that fails can mean that the cached item is out of date.
func TestCachedStoreFailedWriteReadsItemAgain(t *testing.T) {
	ctx := context.Background()
	for name, write := range map[string]func(*CachedStore[string]) error{
		"store":  func(cached *CachedStore[string]) error { return cached.Store(ctx, "", "a", "3") },
		"delete": func(cached *CachedStore[string]) error { return cached.Delete(ctx, "", "a") },
	} {
		t.Run(name, func(t *testing.T) {
			cached, base := newTestCachedStore(time.Hour)
			_, err := cached.Get(ctx, "", "a")
			require.NoError(t, err)

			base.values["a"] = "2"
			value, err := cached.Get(ctx, "", "a")
			require.NoError(t, err)
			require.Equal(t, "1", value, "cached")

			base.err = errors.New("unavailable")
			require.ErrorIs(t, write(cached), base.err)
			value, err = cached.Get(ctx, "", "a")
			require.NoError(t, err)
			require.Equal(t, "1", value, "kept while the store cannot be read")

			base.err = nil
			value, err = cached.Get(ctx, "", "a")
			require.NoError(t, err)
			require.Equal(t, "2", value)
		})
	}
}
