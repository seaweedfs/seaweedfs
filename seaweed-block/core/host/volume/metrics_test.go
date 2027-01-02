package volume

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/engine"
	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/storage/memorywal"
	"github.com/seaweedfs/seaweed-block/internal/promtext"
	"github.com/seaweedfs/seaweed-block/internal/testutil/promtest"
)

// openVolumeSource is a provider with one open volume whose locks are held: a
// question that needs them panics (atomicOnlyHoldSource).
type openVolumeSource struct {
	atomicOnlyHoldSource
	backend *durable.StorageBackend
}

func (s openVolumeSource) Backend(id string) *durable.StorageBackend {
	if id != s.backend.Identity().VolumeID {
		return nil
	}
	return s.backend
}

// scrape gets path as Prometheus does.
func scrape(t *testing.T, s *StatusServer, path string) map[string]float64 {
	t.Helper()
	r := httptest.NewRequest("GET", path, nil)
	r.RemoteAddr = "127.0.0.1:9000"
	w := httptest.NewRecorder()
	s.handleMetrics(w, r)
	if w.Code != http.StatusOK || w.Header().Get("Content-Type") != "text/plain; version=0.0.4; charset=utf-8" {
		t.Fatalf("GET %s: %d %s: %s", path, w.Code, w.Header().Get("Content-Type"), w.Body)
	}
	return promtest.Read(t, w.Body)
}

func TestMetricsTellTheIOOfTheVolume(t *testing.T) {
	view := NewAdapterProjectionView(stubProjector{p: engine.ReplicaProjection{Mode: engine.ModeHealthy, Epoch: 1, EndpointVersion: 1}}, "v1", "r1", stubProbe{})
	b := durable.NewStorageBackend(memorywal.NewStore(16, 4096), view, frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1})
	b.SetOperational(true, "test")
	s := NewStatusServer(view)
	if got := scrape(t, s, "/metrics"); len(got) != 0 {
		t.Errorf("before the volume is open: %v", got)
	}
	s.SetDurableStatusSource(openVolumeSource{backend: b, atomicOnlyHoldSource: atomicOnlyHoldSource{holdMetricsSource{holds: map[string]storage.WALHoldStatus{"v1": {Commands: 3}}}}})

	ctx := context.Background()
	if _, err := b.Write(ctx, 0, make([]byte, 8192)); err != nil {
		t.Fatal(err)
	}
	if err := b.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	b.SetOperational(false, "test")
	if _, err := b.Read(ctx, 0, make([]byte, 4096)); err == nil {
		t.Fatal("a volume that is not ready answered a read")
	}

	got := scrape(t, s, "/metrics")
	for series, want := range map[string]float64{
		`swblock_io_duration_seconds_count{volume="v1",op="write"}`:            1,
		`swblock_io_duration_seconds_bucket{volume="v1",op="write",le="+Inf"}`: 1,
		`swblock_io_duration_seconds_count{volume="v1",op="flush"}`:            1,
		`swblock_io_duration_seconds_count{volume="v1",op="read"}`:             0,
		`swblock_io_bytes_total{volume="v1",op="write"}`:                       8192,
		`swblock_io_bytes_total{volume="v1",op="read"}`:                        0,
		`swblock_io_errors_total{volume="v1",op="read",class="retryable"}`:     1,
		`swblock_io_errors_total{volume="v1",op="read",class="permanent"}`:     0,
		`swblock_io_errors_total{volume="v1",op="write",class="retryable"}`:    0,
		`swblock_io_in_progress{volume="v1",op="read"}`:                        0,
		`swblock_wal_hold_commands_total{volume="v1"}`:                         3,
		`swblock_wal_reclaim_degraded{volume="v1"}`:                            0,
	} {
		if v, ok := got[series]; !ok || v != want {
			t.Errorf("%s = %v (there: %v), want %v", series, v, ok, want)
		}
	}
	if took := got[`swblock_io_duration_seconds_sum{volume="v1",op="write"}`]; took <= 0 || took > 60 {
		t.Errorf("the write took %v seconds", took)
	}
	for series := range got {
		if strings.Contains(series, `"discard"`) {
			t.Errorf("%s: the volume takes no discards", series)
		}
	}
	if named := scrape(t, s, "/metrics?volume=v1"); len(named) != len(got) {
		t.Errorf("%d lines with the volume named, %d without", len(named), len(got))
	}
}

func TestEachIOCounterHasItsOwnSeries(t *testing.T) {
	op := func(n uint64) durable.IOOpStatus {
		o := durable.IOOpStatus{Bytes: n + 1, Retryable: n + 2, Permanent: n + 3, InProgress: n + 4}
		o.Latency.Buckets[20], o.Latency.SumNanos = n, n*1e9
		return o
	}
	discard := op(40)
	var m promtext.Writer
	writeIOMetrics(&m, "v1", durable.IOStatus{Read: op(10), Write: op(20), Flush: op(30), Discard: &discard})
	got := promtest.Read(t, &m)
	for name, first := range map[string]float64{"read": 10, "write": 20, "flush": 30, "discard": 40} {
		labels := `{volume="v1",op="` + name + `"`
		want := map[string]float64{
			"swblock_io_duration_seconds_count" + labels + "}":         first,
			"swblock_io_duration_seconds_sum" + labels + "}":           first,
			"swblock_io_errors_total" + labels + `,class="retryable"}`: first + 2,
			"swblock_io_errors_total" + labels + `,class="permanent"}`: first + 3,
			"swblock_io_in_progress" + labels + "}":                    first + 4,
		}
		bytes := "swblock_io_bytes_total" + labels + "}"
		if name == "read" || name == "write" {
			want[bytes] = first + 1
		} else if _, there := got[bytes]; there {
			t.Errorf("%s: a %s moves no bytes of the guest", bytes, name)
		}
		for series, v := range want {
			if got[series] != v {
				t.Errorf("%s = %v, want %v", series, got[series], v)
			}
		}
	}
}
