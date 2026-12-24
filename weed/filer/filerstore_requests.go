package filer

import (
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/seaweedfs/seaweedfs/weed/stats"
)

// The requests a FilerStoreWrapper makes to its stores, by the type they are
// counted under.
var (
	insertRequests               = storeRequests{requestType: "insert"}
	updateRequests               = storeRequests{requestType: "update"}
	findRequests                 = storeRequests{requestType: "find"}
	deleteRequests               = storeRequests{requestType: "delete"}
	deleteFolderChildrenRequests = storeRequests{requestType: "deleteFolderChildren"}
	listRequests                 = storeRequests{requestType: "list"}
	prefixListRequests           = storeRequests{requestType: "prefixList"}
	scanRequests                 = storeRequests{requestType: "scan"}
	recursiveListRequests        = storeRequests{requestType: "recursiveList"}
	kvPutRequests                = storeRequests{requestType: "kvPut"}
	kvGetRequests                = storeRequests{requestType: "kvGet"}
	kvBatchGetRequests           = storeRequests{requestType: "kvBatchGet"}
	kvDeleteRequests             = storeRequests{requestType: "kvDelete"}
)

// storeRequests counts and times the requests of one type. It finds the metrics
// of a store by their labels once and keeps them: found for each request, they
// nearly double the time it takes here, and a mount asks its metadata cache
// twice for each name it looks up.
type storeRequests struct {
	requestType string
	metrics     atomic.Pointer[storeRequestMetrics]
}

// storeRequestMetrics are the metrics of one store; next are those of another.
type storeRequestMetrics struct {
	store    string
	total    prometheus.Counter
	duration prometheus.Observer
	next     *storeRequestMetrics
}

// begin counts a request to store. The end of what it returns records how long
// the request took.
func (r *storeRequests) begin(store FilerStore) storeRequest {
	metrics := r.of(store.GetName())
	metrics.total.Inc()
	return storeRequest{duration: metrics.duration, start: time.Now()}
}

func (r *storeRequests) of(store string) *storeRequestMetrics {
	first := r.metrics.Load()
	for metrics := first; metrics != nil; metrics = metrics.next {
		if metrics.store == store {
			return metrics
		}
	}
	metrics := &storeRequestMetrics{
		store:    store,
		total:    stats.FilerStoreCounter.WithLabelValues(store, r.requestType),
		duration: stats.FilerStoreHistogram.WithLabelValues(store, r.requestType),
		next:     first,
	}
	// Lost to a concurrent request, they are found by their labels once more.
	r.metrics.CompareAndSwap(first, metrics)
	return metrics
}

type storeRequest struct {
	duration prometheus.Observer
	start    time.Time
}

func (r storeRequest) end() {
	r.duration.Observe(time.Since(r.start).Seconds())
}
