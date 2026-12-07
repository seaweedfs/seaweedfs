package s3tables

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
)

// BenchmarkBucketReads times the reads that decide on the bucket entry alone
// against the in-memory filer. The rtt cases add a fixed delay to every filer
// lookup to stand in for a filer on another host; they model no measured
// deployment. lookups/op is an exact count and does not depend on the machine.
func BenchmarkBucketReads(b *testing.B) {
	fs := s3tablestest.Start(b)
	bucketMeta, err := json.Marshal(tableBucketMetadata{Name: renameTestBucket, OwnerAccountID: DefaultAccountID})
	if err != nil {
		b.Fatal(err)
	}
	fs.Put(TablesPath, renameTestBucket, map[string][]byte{
		ExtendedKeyTableBucket: []byte("{}"),
		ExtendedKeyMetadata:    bucketMeta,
		ExtendedKeyPolicy:      []byte(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:*","Resource":"*"}]}`),
		ExtendedKeyTags:        []byte(`{"team":"data"}`),
	})
	m := NewManager()
	m.SetTrusted(true)
	arn, err := BuildBucketARN(DefaultRegion, DefaultAccountID, renameTestBucket)
	if err != nil {
		b.Fatal(err)
	}

	var lookups, delay atomic.Int64
	fs.OnLookup = func(string, string) {
		lookups.Add(1)
		if d := time.Duration(delay.Load()); d > 0 {
			// spin: time.Sleep overshoots a delay this short several times over
			for start := time.Now(); time.Since(start) < d; {
			}
		}
	}
	b.Cleanup(func() { fs.OnLookup = nil })

	requests := []struct {
		operation string
		input     interface{}
	}{
		{"GetTableBucketPolicy", &GetTableBucketPolicyRequest{TableBucketARN: arn}},
		{"GetTableBucketMaintenanceConfiguration", &GetTableBucketMaintenanceConfigurationRequest{TableBucketARN: arn}},
		{"ListTagsForResource", &ListTagsForResourceRequest{ResourceARN: arn}},
		{"ListNamespaces", &ListNamespacesRequest{TableBucketARN: arn}},
		{"ListTables", &ListTablesRequest{TableBucketARN: arn}},
	}
	for _, req := range requests {
		body, err := json.Marshal(req.input)
		if err != nil {
			b.Fatal(err)
		}
		for _, rtt := range []time.Duration{0, 200 * time.Microsecond} {
			b.Run(fmt.Sprintf("%s/rtt=%s", req.operation, rtt), func(b *testing.B) {
				delay.Store(int64(rtt))
				defer delay.Store(0)
				lookups.Store(0)
				ops := 0
				b.ReportAllocs()
				for b.Loop() {
					r, err := newManagerRequest(assignedCtx(), req.operation, body, "admin")
					if err != nil {
						b.Fatal(err)
					}
					w := httptest.NewRecorder()
					m.handler.HandleRequest(w, r, NewManagerClient(fs.Client))
					if w.Code != http.StatusOK {
						b.Fatalf("%s = %d %s", req.operation, w.Code, w.Body.String())
					}
					ops++
				}
				b.ReportMetric(float64(lookups.Load())/float64(ops), "lookups/op")
			})
		}
	}
}
