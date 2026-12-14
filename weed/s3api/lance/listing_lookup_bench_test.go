package lance

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
)

// These benchmarks measure the listings against the in-memory filer, whose
// lookups cost no network round trip. The rtt cases add a fixed delay to every
// filer lookup to stand in for one; they model a filer on another host, not
// any measured deployment. lookups/op and versions/op are exact counts and do
// not depend on the machine.

// simulatedFilerRTT is the delay the rtt cases add to each filer lookup.
const simulatedFilerRTT = 200 * time.Microsecond

type benchHarness struct {
	router   *mux.Router
	filer    *s3tablestest.MemFiler
	lookups  atomic.Int64
	versions atomic.Int64
	delay    atomic.Int64 // nanoseconds added to each lookup
}

// newBenchHarness seeds tablesPerBucket Lance tables in namespace ns of each
// named bucket, each holding data (a _versions/ manifest), so every listing,
// include_declared=false included, lists them all.
func newBenchHarness(b *testing.B, buckets []string, tablesPerBucket int) *benchHarness {
	b.Helper()
	filer := s3tablestest.Start(b)
	server := NewServer(s3tables.NewManagerClient(filer.Client), openAuthenticator{})
	server.SetS3Endpoint("http://127.0.0.1:8333")
	server.SetS3Region(s3tables.DefaultRegion)
	router := mux.NewRouter().SkipClean(true)
	server.RegisterRoutes(router)
	h := &benchHarness{router: router, filer: filer}

	admin := s3tables.NewManager()
	admin.SetTrusted(true)
	for _, bucket := range buckets {
		var resp s3tables.CreateTableBucketResponse
		if err := admin.Execute(b.Context(), s3tables.NewManagerClient(filer.Client), "CreateTableBucket",
			&s3tables.CreateTableBucketRequest{Name: bucket, Format: s3tables.FormatLance}, &resp, ""); err != nil {
			b.Fatalf("create table bucket %s: %v", bucket, err)
		}
		h.mustDo(b, http.MethodPost, "/v1/namespace/"+bucket+"$ns/create", `{}`)
		for i := range tablesPerBucket {
			name := fmt.Sprintf("t%04d", i)
			h.mustDo(b, http.MethodPost, "/v1/table/"+bucket+"$ns$"+name+"/declare", `{}`)
			dir := "/buckets/" + bucket + "/ns/" + name
			if filer.Get(path.Dir(dir), name) == nil {
				filer.Put(path.Dir(dir), name, nil)
			}
			filer.Put(dir, versionsDir, nil)
			filer.PutFile(dir+"/"+versionsDir, "1.manifest", time.Now())
		}
	}

	filer.OnLookup = func(dir, name string) {
		h.lookups.Add(1)
		if name == versionsDir {
			h.versions.Add(1)
		}
		if d := time.Duration(h.delay.Load()); d > 0 {
			// spin: time.Sleep overshoots a delay this short several times over
			for start := time.Now(); time.Since(start) < d; {
			}
		}
	}
	return h
}

func (h *benchHarness) mustDo(b *testing.B, method, target, body string) *httptest.ResponseRecorder {
	b.Helper()
	recorder := httptest.NewRecorder()
	h.router.ServeHTTP(recorder, httptest.NewRequest(method, target, strings.NewReader(body)))
	if recorder.Code != http.StatusOK {
		b.Fatalf("%s %s = %d (%s)", method, target, recorder.Code, recorder.Body.String())
	}
	return recorder
}

// run times GET target and reports the filer lookups each request made.
func (h *benchHarness) run(b *testing.B, target string, wantTables int, rtt time.Duration) {
	b.Helper()
	// one request outside the timer, to check the listing is the one meant
	if got := strings.Count(h.mustDo(b, http.MethodGet, target, "").Body.String(), "$ns$t"); got != wantTables {
		b.Fatalf("GET %s listed %d tables, want %d", target, got, wantTables)
	}
	h.delay.Store(int64(rtt))
	defer h.delay.Store(0)
	h.lookups.Store(0)
	h.versions.Store(0)
	ops := 0
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		h.mustDo(b, http.MethodGet, target, "")
		ops++
	}
	b.StopTimer()
	b.ReportMetric(float64(h.lookups.Load())/float64(ops), "lookups/op")
	b.ReportMetric(float64(h.versions.Load())/float64(ops), "versions/op")
}

func BenchmarkLanceListTables(b *testing.B) {
	for _, tables := range []int{10, 100, 500} {
		h := newBenchHarness(b, []string{"analytics"}, tables)
		for _, rtt := range []time.Duration{0, simulatedFilerRTT} {
			if rtt > 0 && tables > 100 {
				continue // 500 tables at 200µs a lookup is too slow to repeat usefully
			}
			for _, query := range []string{"", "?include_declared=false"} {
				label := "default"
				if query != "" {
					label = "include_declared=false"
				}
				b.Run(fmt.Sprintf("tables=%d/rtt=%s/%s", tables, rtt, label), func(b *testing.B) {
					h.run(b, "/v1/namespace/analytics$ns/table/list"+query, tables, rtt)
				})
			}
		}
	}
}

func BenchmarkLanceListAllTables(b *testing.B) {
	buckets := []string{"analytics", "metrics"}
	for _, perBucket := range []int{5, 50, 250} {
		h := newBenchHarness(b, buckets, perBucket)
		total := perBucket * len(buckets)
		for _, rtt := range []time.Duration{0, simulatedFilerRTT} {
			if rtt > 0 && total > 100 {
				continue
			}
			b.Run(fmt.Sprintf("tables=%d/rtt=%s", total, rtt), func(b *testing.B) {
				h.run(b, "/v1/table", total, rtt)
			})
		}
	}
}
