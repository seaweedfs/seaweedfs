package weed_server

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/stats"
)

// metricTypes returns the values of the label "type" that a metric has.
func metricTypes(t *testing.T, c prometheus.Collector) (types []string) {
	t.Helper()
	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(c)
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		for _, metric := range family.Metric {
			i := slices.IndexFunc(metric.Label, func(l *dto.LabelPair) bool { return l.GetName() == "type" })
			types = append(types, metric.Label[i].GetValue())
		}
	}
	return types
}

func TestUnknownMethodIsNoMetricLabel(t *testing.T) {
	fs := &FilerServer{filer: &filer.Filer{DirBucketsPath: "/buckets"}, option: &FilerOption{}, filerGuard: security.NewGuard(nil, "", 0, "", 0, "", "")}
	vs := &VolumeServer{}
	for i, handler := range []http.HandlerFunc{fs.filerHandler, fs.readonlyFilerHandler, vs.privateStoreHandler, vs.publicReadOnlyHandler} {
		handler(httptest.NewRecorder(), httptest.NewRequest("BREW"+string(rune('0'+i)), "/a", nil))
		handler(httptest.NewRecorder(), httptest.NewRequest(http.MethodOptions, "/a", nil))
	}
	for name, metric := range map[string]prometheus.Collector{
		"filer in flight":  stats.FilerInFlightRequestsGauge,
		"filer requests":   stats.FilerRequestCounter,
		"filer duration":   stats.FilerRequestHistogram,
		"volume in flight": stats.VolumeServerInFlightRequestsGauge,
		"volume requests":  stats.VolumeServerRequestCounter,
		"volume duration":  stats.VolumeServerRequestHistogram,
	} {
		types := metricTypes(t, metric)
		for _, want := range []string{"INVALID", http.MethodOptions} {
			if !slices.Contains(types, want) {
				t.Errorf("%s: no %s in %v", name, want, types)
			}
		}
		if i := slices.IndexFunc(types, func(s string) bool { return len(s) > 4 && s[:4] == "BREW" }); i >= 0 {
			t.Errorf("%s: %s is a label", name, types[i])
		}
	}
}
