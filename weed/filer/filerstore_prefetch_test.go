package filer

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

type prefetchingTestStore struct {
	FilerStore
	read [][]util.FullPath
}

func (s *prefetchingTestStore) PrefetchEntries(_ context.Context, paths []util.FullPath) error {
	s.read = append(s.read, slices.Clone(paths))
	return errors.New("the lookups find out")
}

// Only what the transaction's store holds is read ahead, and only if that spares a request.
func TestPrefetchIsForTheStoreOfTheTransaction(t *testing.T) {
	store, other := &prefetchingTestStore{FilerStore: newStubFilerStore()}, &prefetchingTestStore{FilerStore: newStubFilerStore()}
	wrapper := NewFilerStoreWrapper(store)
	wrapper.AddPathSpecificStore("/other/", "other", other)
	f := &Filer{Store: wrapper}
	inTransaction := context.WithValue(context.Background(), storeTransactionKey{}, true)

	f.PrefetchEntries(context.Background(), "/a", "/b")
	f.PrefetchEntries(inTransaction, "/a", "/")
	f.PrefetchEntries(inTransaction, "/a", "/other/b")
	if len(store.read) > 0 {
		t.Errorf("read ahead: %v, want nothing", store.read)
	}
	f.PrefetchEntries(inTransaction, "/a", "/other/b", "/c", "/")
	if len(store.read) != 1 || !slices.Equal(store.read[0], []util.FullPath{"/a", "/c"}) {
		t.Errorf("read ahead: %v, want /a and /c at once", store.read)
	}
	if len(other.read) > 0 {
		t.Errorf("read ahead from the other store: %v", other.read)
	}
	(&Filer{Store: NewFilerStoreWrapper(newStubFilerStore())}).PrefetchEntries(inTransaction, "/a", "/b") // has no such call
}

type unreachableTestStore struct {
	FilerStore
}

func (s *unreachableTestStore) PrefetchEntries(ctx context.Context, _ []util.FullPath) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestPrefetchGivesUpOnAStoreThatDoesNotAnswer(t *testing.T) {
	f := &Filer{Store: NewFilerStoreWrapper(&unreachableTestStore{FilerStore: newStubFilerStore()})}
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.PrefetchEntries(context.WithValue(context.Background(), storeTransactionKey{}, true), "/a", "/b")
	}()
	select {
	case <-done:
	case <-time.After(10 * prefetchTimeout):
		t.Fatal("still waiting for the store")
	}
}
