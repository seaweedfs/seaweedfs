package filer

import (
	"context"
	"testing"
)

// An entry/KV transaction can be conflict checked even when bulk folder
// deletion escapes it, as on FoundationDB. Keep these capabilities distinct.
type entryConflictTestStore struct {
	FilerStore
	enabled bool
}

func (s *entryConflictTestStore) RefusesConflictingCommits() bool { return s.enabled }

func TestEntryConflictCapabilityFollowsStoreRouting(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		store := &entryConflictTestStore{FilerStore: newStubFilerStore(), enabled: enabled}
		wrapper := NewFilerStoreWrapper(store)
		wrapper.AddPathSpecificStore("/other/", "other", &entryConflictTestStore{FilerStore: newStubFilerStore(), enabled: true})
		f := &Filer{Store: wrapper}
		if got := f.RefusesConflictingCommits(context.Background(), "/default/file"); got != enabled {
			t.Fatalf("default store capability = %v, want %v", got, enabled)
		}
		if f.RefusesConflictingCommits(context.Background(), "/other/file") {
			t.Fatal("a path-specific store is not covered by the default store's transaction")
		}
		ctx := context.WithValue(context.Background(), storeTransactionKey{}, true)
		if f.TransactionCovers(ctx, "/default/file") {
			t.Fatal("entry conflict detection must not imply isolation of bulk operations")
		}
	}
	if NewFilerStoreWrapper(newStubFilerStore()).refusesConflictingCommits(context.Background(), "/file") {
		t.Fatal("a store without the optional capability must remain unwrapped")
	}
}

type onRequestConflictTestStore struct {
	FilerStore
	enabled bool
}

func (s *onRequestConflictTestStore) RefusesConflictsOnRequest() bool { return s.enabled }

// A store that refuses conflicts only on request does so for a transaction
// whose context asks, and only for the entries it holds.
func TestOnRequestConflictCapabilityNeedsTheRequest(t *testing.T) {
	asked := WithConflictsRefused(context.Background())
	for _, enabled := range []bool{false, true} {
		wrapper := NewFilerStoreWrapper(&onRequestConflictTestStore{FilerStore: newStubFilerStore(), enabled: enabled})
		wrapper.AddPathSpecificStore("/other/", "other", &onRequestConflictTestStore{FilerStore: newStubFilerStore(), enabled: true})
		f := &Filer{Store: wrapper}
		if got := f.RefusesConflictingCommits(asked, "/default/file"); got != enabled {
			t.Fatalf("asked: capability = %v, want %v", got, enabled)
		}
		if f.RefusesConflictingCommits(context.Background(), "/default/file") {
			t.Fatal("a transaction that does not ask keeps the store's usual isolation")
		}
		if f.RefusesConflictingCommits(asked, "/other/file") {
			t.Fatal("a path-specific store is not covered by the default store's transaction")
		}
	}
}
