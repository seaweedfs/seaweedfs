package filer

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"

	"github.com/seaweedfs/seaweedfs/weed/stats"
)

// KV requests go to the store like entry requests do, so they are counted and
// timed like them.
func TestFilerStoreWrapperCountsKvRequests(t *testing.T) {
	store := newStubFilerStore()
	wrapper := NewFilerStoreWrapper(store)
	ctx := context.Background()

	requests := func(requestType string) float64 {
		return testutil.ToFloat64(stats.FilerStoreCounter.WithLabelValues(store.GetName(), requestType))
	}
	timed := func(requestType string) uint64 {
		var m dto.Metric
		if err := stats.FilerStoreHistogram.WithLabelValues(store.GetName(), requestType).(prometheus.Histogram).Write(&m); err != nil {
			t.Fatalf("read the %s duration histogram: %v", requestType, err)
		}
		return m.GetHistogram().GetSampleCount()
	}
	before, timedBefore := make(map[string]float64), make(map[string]uint64)
	for _, requestType := range []string{"kvPut", "kvGet", "kvBatchGet", "kvDelete"} {
		before[requestType], timedBefore[requestType] = requests(requestType), timed(requestType)
	}

	if err := wrapper.KvPut(ctx, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("KvPut: %v", err)
	}
	if _, err := wrapper.KvGet(ctx, []byte("k")); err != nil {
		t.Fatalf("KvGet: %v", err)
	}
	// a miss is a request to the store too
	if _, err := wrapper.KvGet(ctx, []byte("absent")); err != ErrKvNotFound {
		t.Fatalf("KvGet of an absent key: %v, want ErrKvNotFound", err)
	}
	if _, err := wrapper.KvBatchGet(ctx, [][]byte{[]byte("k"), []byte("absent")}); err != nil {
		t.Fatalf("KvBatchGet: %v", err)
	}
	if err := wrapper.KvDelete(ctx, []byte("k")); err != nil {
		t.Fatalf("KvDelete: %v", err)
	}

	for requestType, want := range map[string]float64{"kvPut": 1, "kvGet": 2, "kvBatchGet": 1, "kvDelete": 1} {
		if got := requests(requestType) - before[requestType]; got != want {
			t.Errorf("%s requests counted: %v, want %v", requestType, got, want)
		}
		if got := timed(requestType) - timedBefore[requestType]; got != uint64(want) {
			t.Errorf("%s requests timed: %v, want %v", requestType, got, want)
		}
	}

	// a request refused for a cancelled context never reaches the store
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := wrapper.KvPut(cancelled, []byte("k"), []byte("v")); err == nil {
		t.Fatal("KvPut with a cancelled context succeeded")
	}
	if got := requests("kvPut") - before["kvPut"]; got != 1 {
		t.Errorf("kvPut requests after a refused one: %v, want 1", got)
	}
}
