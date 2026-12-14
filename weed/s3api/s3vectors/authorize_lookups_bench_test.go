package s3vectors

import (
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
)

// BenchmarkVectorBucketReads times the requests that read only the bucket
// entry against the in-memory filer. The rtt cases add a fixed delay to every
// filer lookup to stand in for a filer on another host; they model no measured
// deployment. lookups/op is an exact count and does not depend on the machine.
func BenchmarkVectorBucketReads(b *testing.B) {
	fs := s3tablestest.Start(b)
	s := NewServer(s3tables.NewManagerClient(fs.Client), allowAllAuth{}, newFakeVectors(0))
	if w := postJSONAs(b, "", s.handleCreateVectorBucket, &CreateVectorBucketRequest{VectorBucketName: "vec-bucket"}); w.Code != http.StatusOK {
		b.Fatalf("create bucket: %d %s", w.Code, w.Body.String())
	}
	const policy = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3vectors:*","Resource":"*"}]}`
	if w := postJSONAs(b, "", s.handlePutVectorBucketPolicy, &PutVectorBucketPolicyRequest{VectorBucketName: "vec-bucket", Policy: policy}); w.Code != http.StatusOK {
		b.Fatalf("put policy: %d %s", w.Code, w.Body.String())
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
		name    string
		handler http.HandlerFunc
		input   interface{}
	}{
		{"GetVectorBucket", s.handleGetVectorBucket, &GetVectorBucketRequest{VectorBucketName: "vec-bucket"}},
		{"GetVectorBucketPolicy", s.handleGetVectorBucketPolicy, &GetVectorBucketPolicyRequest{VectorBucketName: "vec-bucket"}},
	}
	for _, req := range requests {
		for _, rtt := range []time.Duration{0, 200 * time.Microsecond} {
			b.Run(fmt.Sprintf("%s/rtt=%s", req.name, rtt), func(b *testing.B) {
				delay.Store(int64(rtt))
				defer delay.Store(0)
				lookups.Store(0)
				ops := 0
				b.ReportAllocs()
				for b.Loop() {
					if w := postJSONAs(b, "", req.handler, req.input); w.Code != http.StatusOK {
						b.Fatalf("%s = %d %s", req.name, w.Code, w.Body.String())
					}
					ops++
				}
				b.ReportMetric(float64(lookups.Load())/float64(ops), "lookups/op")
			})
		}
	}
}
