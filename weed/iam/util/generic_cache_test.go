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
	// whenRead is called once, when a read has its result and has not returned it yet.
	whenRead func()
}

func (s *mapStore) read() {
	if whenRead := s.whenRead; whenRead != nil {
		s.whenRead = nil
		whenRead()
	}
}

func (s *mapStore) Get(_ context.Context, _ string, key string) (string, error) {
	if s.err != nil {
		return "", s.err
	}
	value, found := s.values[key]
	s.read()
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
	s.read()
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

// What a read returns that was under way during a change can be from before the change.
func TestCachedStoreKeepsNoReadFromBeforeAChange(t *testing.T) {
	ctx := context.Background()
	unavailable := errors.New("unavailable")
	for name, change := range map[string]func(*testing.T, *CachedStore[string], *mapStore){
		"store": func(t *testing.T, cached *CachedStore[string], _ *mapStore) {
			require.NoError(t, cached.Store(ctx, "", "b", "2"))
			require.NoError(t, cached.Store(ctx, "", "a", "2"))
		},
		"delete": func(t *testing.T, cached *CachedStore[string], _ *mapStore) {
			require.NoError(t, cached.Delete(ctx, "", "a"))
		},
		"write that is stored and fails": func(t *testing.T, cached *CachedStore[string], base *mapStore) {
			base.values["a"], base.values["b"] = "2", "2"
			base.err = unavailable
			require.ErrorIs(t, cached.Store(ctx, "", "a", "2"), unavailable)
			base.err = nil
		},
		"delete by another server": func(_ *testing.T, cached *CachedStore[string], base *mapStore) {
			delete(base.values, "a")
			cached.ClearCache()
		},
		"update by another server": func(_ *testing.T, cached *CachedStore[string], base *mapStore) {
			base.values["a"], base.values["b"] = "2", "2"
			cached.ExpireCache()
		},
	} {
		t.Run(name, func(t *testing.T) {
			cached, base := newTestCachedStore(time.Hour)
			base.whenRead = func() { change(t, cached, base) }
			value, err := cached.Get(ctx, "", "a")
			require.NoError(t, err)
			require.Equal(t, "1", value, "the read began before the change")

			want, stored := base.values["a"]
			value, err = cached.Get(ctx, "", "a")
			if stored {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, errNotFound)
			}
			require.Equal(t, want, value)

			cached, base = newTestCachedStore(time.Hour)
			base.whenRead = func() { change(t, cached, base) }
			keys, err := cached.List(ctx, "")
			require.NoError(t, err)
			require.Equal(t, []string{"a"}, keys)
			keys, err = cached.List(ctx, "")
			require.NoError(t, err)
			require.Len(t, keys, len(base.values))
		})
	}
}
