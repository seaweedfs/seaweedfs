package filer

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/assert"
)

// configuredTestStore is a store that filers open by its configuration, all of
// them the same one: configuredTest.
type configuredTestStore struct{ *stubFilerStore }

var configuredTest struct {
	name  string
	store *stubFilerStore
	// beforeIdWrite runs before a filer writes the id of the store, afterIdRead
	// once one has found it.
	beforeIdWrite, afterIdRead func()
}

func (s *configuredTestStore) GetName() string { return configuredTest.name }

func (s *configuredTestStore) Initialize(util.Configuration, string) error {
	s.stubFilerStore = configuredTest.store
	return nil
}

func (s *configuredTestStore) KvGet(ctx context.Context, key []byte) ([]byte, error) {
	value, err := s.stubFilerStore.KvGet(ctx, key)
	if string(key) == FilerStoreId && err == nil && configuredTest.afterIdRead != nil {
		configuredTest.afterIdRead()
	}
	return value, err
}

func (s *configuredTestStore) KvPut(ctx context.Context, key []byte, value []byte) error {
	if string(key) == FilerStoreId && configuredTest.beforeIdWrite != nil {
		configuredTest.beforeIdWrite()
	}
	return s.stubFilerStore.KvPut(ctx, key, value)
}

// configureTestStore makes LoadConfiguration open a new store under this name.
func configureTestStore(t *testing.T, name string) {
	stores, config := Stores, util.GetViper()
	t.Cleanup(func() {
		Stores = stores
		config.Set(name+".enabled", false)
		configuredTest.beforeIdWrite, configuredTest.afterIdRead = nil, nil
	})
	Stores = []FilerStore{&configuredTestStore{}}
	config.Set(name+".enabled", true)
	configuredTest.name, configuredTest.store = name, newStubFilerStore()
}

// newUnconfiguredFiler is a filer whose store LoadConfiguration is to open. It
// starts nothing that outlives the test, as a synctest bubble needs.
func newUnconfiguredFiler(t *testing.T) *Filer {
	f := newTestFiler(t, nil, nil)
	t.Cleanup(func() { close(f.deletionQuit) })
	return f
}

// Two filers find no id on an empty store and each write one. A third starts in
// between and finds the first of the two, which the second replaces.
func TestFilersStartedTogetherUseOneStoreId(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		configureTestStore(t, "mysql")
		bothFoundNone, firstFound := make(chan struct{}), make(chan struct{})
		var writers atomic.Int32
		configuredTest.beforeIdWrite = func() {
			if writers.Add(1) == 1 {
				<-bothFoundNone
			} else {
				close(bothFoundNone)
				<-firstFound
			}
		}
		configuredTest.afterIdRead = sync.OnceFunc(func() { close(firstFound) })

		var filers [3]*Filer
		var started sync.WaitGroup
		for i := range filers {
			filers[i] = newUnconfiguredFiler(t)
			started.Go(func() {
				if i == 2 {
					<-bothFoundNone
					synctest.Wait() // until the first id is written
				}
				filers[i].LoadConfiguration(util.GetViper())
			})
		}
		started.Wait()

		stored := int32(util.BytesToUint32(configuredTest.store.kv[FilerStoreId]))
		for _, f := range filers {
			assert.Equal(t, stored, f.Signature)
		}
	})
}

// Only an empty store that others can share is waited for, and one from before
// stores had a group: filers of two groups can start on it together.
func TestStoreIsWaitedForOnlyWhenEmptyOrWithoutGroup(t *testing.T) {
	for _, tc := range []struct {
		store, entry string
		hasGroup     bool
		want         time.Duration
	}{
		{"mysql", "", true, storeSignatureSettleTime},
		{"mysql", "/buckets", true, 0},
		{"mysql", "/buckets", false, storeSignatureSettleTime},
		{"leveldb2", "", true, 0},
		{"leveldb2", "/buckets", false, 0},
	} {
		synctest.Test(t, func(t *testing.T) {
			configureTestStore(t, tc.store)
			configuredTest.store.kv[FilerStoreId] = []byte{0, 0, 0, 7}
			if tc.entry != "" {
				configuredTest.store.entries[tc.entry] = &Entry{FullPath: util.FullPath(tc.entry)}
			}
			f := newUnconfiguredFiler(t)
			if tc.hasGroup {
				configuredTest.store.kv[FilerStoreGroup] = FilerStoreGroupValue(f.MasterClient.FilerGroup)
			}
			start := time.Now()
			f.LoadConfiguration(util.GetViper())
			assert.Equal(t, tc.want, time.Since(start), "%s with %q, group %t", tc.store, tc.entry, tc.hasGroup)
			assert.Equal(t, int32(7), f.Signature)
		})
	}
}
