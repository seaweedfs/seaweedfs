package filer

import (
	"context"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"

	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// namedStubStore is a stub store under a name of its own that answers scans and
// recursive listings too.
type namedStubStore struct {
	*stubFilerStore
	name string
}

func (s *namedStubStore) GetName() string { return s.name }

func (s *namedStubStore) ScanEntries(context.Context, util.FullPath, func(context.Context, *Entry) error) error {
	return nil
}

func (s *namedStubStore) ListRecursivePrefixedEntries(context.Context, util.FullPath, util.FullPath, string, int64, ListEachEntryFunc) (util.FullPath, error) {
	return "", nil
}

// storeRequestsMade returns how many requests of a type to a store were counted
// and how many were timed.
func storeRequestsMade(t *testing.T, store, requestType string) (counted, timed int) {
	t.Helper()
	var m dto.Metric
	if err := stats.FilerStoreHistogram.WithLabelValues(store, requestType).(prometheus.Histogram).Write(&m); err != nil {
		t.Fatalf("read the %s duration histogram of %s: %v", requestType, store, err)
	}
	return int(testutil.ToFloat64(stats.FilerStoreCounter.WithLabelValues(store, requestType))), int(m.GetHistogram().GetSampleCount())
}

// Each request counts once under its own type, for the store that serves it.
func TestStoreRequestsCountedByTypeAndStore(t *testing.T) {
	ctx := context.Background()
	const here, elsewhere = "requests-default", "requests-specific"
	alone := NewFilerStoreWrapper(&namedStubStore{newStubFilerStore(), here})
	split := NewFilerStoreWrapper(&namedStubStore{newStubFilerStore(), here})
	split.AddPathSpecificStore("/specific", "specific", &namedStubStore{newStubFilerStore(), elsewhere})
	each := func(*Entry) (bool, error) { return true, nil }

	for _, tc := range []struct {
		requestType string
		// oneStore: declined, or not by path, with path-specific stores
		oneStore bool
		request  func(fsw *FilerStoreWrapper, dir util.FullPath) error
	}{
		{"insert", false, func(fsw *FilerStoreWrapper, dir util.FullPath) error {
			return fsw.InsertEntry(ctx, &Entry{FullPath: dir.Child("a")})
		}},
		{"insert", false, func(fsw *FilerStoreWrapper, dir util.FullPath) error {
			return fsw.InsertEntryKnownAbsent(ctx, &Entry{FullPath: dir.Child("b")})
		}},
		{"update", false, func(fsw *FilerStoreWrapper, dir util.FullPath) error {
			return fsw.UpdateEntry(ctx, &Entry{FullPath: dir.Child("a")})
		}},
		{"find", false, func(fsw *FilerStoreWrapper, dir util.FullPath) error {
			_, err := fsw.FindEntry(ctx, dir.Child("a"))
			return err
		}},
		{"delete", false, func(fsw *FilerStoreWrapper, dir util.FullPath) error {
			return fsw.DeleteEntry(ctx, dir.Child("a"))
		}},
		{"delete", false, func(fsw *FilerStoreWrapper, dir util.FullPath) error {
			return fsw.DeleteOneEntry(ctx, &Entry{FullPath: dir.Child("b")})
		}},
		{"list", false, func(fsw *FilerStoreWrapper, dir util.FullPath) error {
			_, err := fsw.ListDirectoryEntries(ctx, dir, "", true, 10, each)
			return err
		}},
		{"prefixList", false, func(fsw *FilerStoreWrapper, dir util.FullPath) error {
			_, err := fsw.ListDirectoryPrefixedEntries(ctx, dir, "", true, 10, "a", each)
			return err
		}},
		{"deleteFolderChildren", false, func(fsw *FilerStoreWrapper, dir util.FullPath) error {
			return fsw.DeleteFolderChildren(ctx, dir)
		}},
		{"scan", true, func(fsw *FilerStoreWrapper, dir util.FullPath) error {
			return fsw.ScanEntries(ctx, dir, func(context.Context, *Entry) error { return nil })
		}},
		{"recursiveList", true, func(fsw *FilerStoreWrapper, dir util.FullPath) error {
			_, err := fsw.ListRecursivePrefixedEntries(ctx, dir, "", "", 10, each)
			return err
		}},
		{"kvPut", true, func(fsw *FilerStoreWrapper, _ util.FullPath) error {
			return fsw.KvPut(ctx, []byte("k"), []byte("v"))
		}},
		{"kvGet", true, func(fsw *FilerStoreWrapper, _ util.FullPath) error {
			_, err := fsw.KvGet(ctx, []byte("k"))
			return err
		}},
		{"kvBatchGet", true, func(fsw *FilerStoreWrapper, _ util.FullPath) error {
			_, err := fsw.KvBatchGet(ctx, [][]byte{[]byte("k")})
			return err
		}},
		{"kvDelete", true, func(fsw *FilerStoreWrapper, _ util.FullPath) error {
			return fsw.KvDelete(ctx, []byte("k"))
		}},
	} {
		check := func(fsw *FilerStoreWrapper, dir util.FullPath, store, other string) {
			t.Helper()
			counted, timed := storeRequestsMade(t, store, tc.requestType)
			otherCounted, otherTimed := storeRequestsMade(t, other, tc.requestType)
			if err := tc.request(fsw, dir); err != nil {
				t.Fatalf("%s in %s: %v", tc.requestType, dir, err)
			}
			if c, d := storeRequestsMade(t, store, tc.requestType); c != counted+1 || d != timed+1 {
				t.Errorf("%s in %s: %s has %d counted and %d timed more, want one each", tc.requestType, dir, store, c-counted, d-timed)
			}
			if c, d := storeRequestsMade(t, other, tc.requestType); c != otherCounted || d != otherTimed {
				t.Errorf("%s in %s: counted for %s", tc.requestType, dir, other)
			}
		}
		if tc.oneStore {
			check(alone, "/dir", here, elsewhere)
			continue
		}
		check(split, "/dir", here, elsewhere)
		check(split, "/specific/dir", elsewhere, here)
		check(split, "/dir2", here, elsewhere)
	}
}

// The metrics of a store are found by their labels once, also with several
// stores asking for theirs at the same time.
func TestStoreRequestsKeepTheMetrics(t *testing.T) {
	requests := storeRequests{requestType: "find"}
	stores := []FilerStore{
		&namedStubStore{newStubFilerStore(), "requests-kept-1"},
		&namedStubStore{newStubFilerStore(), "requests-kept-2"},
	}
	var counted, timed [2]int
	for i, store := range stores {
		counted[i], timed[i] = storeRequestsMade(t, store.GetName(), "find")
	}
	const goroutines, rounds = 8, 500
	var wg sync.WaitGroup
	for range goroutines {
		wg.Go(func() {
			for i := range rounds {
				requests.begin(stores[i%len(stores)]).end()
			}
		})
	}
	wg.Wait()
	for i, store := range stores {
		c, d := storeRequestsMade(t, store.GetName(), "find")
		if c, d = c-counted[i], d-timed[i]; c != goroutines*rounds/2 || d != c {
			t.Errorf("%s: %d counted and %d timed, want %d each", store.GetName(), c, d, goroutines*rounds/2)
		}
	}
	if first, second := requests.of("requests-kept-1"), requests.of("requests-kept-2"); first != requests.of("requests-kept-1") || second != requests.of("requests-kept-2") {
		t.Error("the metrics were looked up again")
	}
}
