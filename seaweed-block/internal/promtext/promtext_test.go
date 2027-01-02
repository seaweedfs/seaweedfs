package promtext

import (
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/iolatency"
)

func TestValuesAreWrittenInTheTextFormat(t *testing.T) {
	var w Writer
	w.Metric("a_total", Counter, "Things counted.")
	w.Value("a_total", 12345678901)
	w.Value("a_total", 0.000032768, "volume", `v"1\`+"\n", "op", "read")
	w.Flag("b", true, "volume", "v1")
	w.Flag("b", false, "volume", "v2")
	want := `# HELP a_total Things counted.
# TYPE a_total counter
a_total 12345678901
a_total{volume="v\"1\\\n",op="read"} 0.000032768
b{volume="v1"} 1
b{volume="v2"} 0
`
	if got := w.String(); got != want {
		t.Fatalf("got\n%s\nwant\n%s", got, want)
	}
}

func TestLatencyIsACumulativeHistogramInSeconds(t *testing.T) {
	var h iolatency.Histogram
	h.Observe(time.Microsecond)      // below the first bound
	h.Observe(40 * time.Microsecond) // 2^15 ns < it <= 2^16 ns
	h.Observe(time.Minute)           // above the last bound
	var w Writer
	w.Latency("d_seconds", h.Snapshot(), "op", "read")
	lines := strings.Split(strings.TrimSpace(w.String()), "\n")
	for _, want := range []string{
		`d_seconds_bucket{op="read",le="0.000032767"} 1`,
		`d_seconds_bucket{op="read",le="0.000065535"} 2`,
		`d_seconds_bucket{op="read",le="4.294967295"} 2`,
		`d_seconds_bucket{op="read",le="+Inf"} 3`,
		`d_seconds_sum{op="read"} 60.000041`,
		`d_seconds_count{op="read"} 3`,
	} {
		found := false
		for _, line := range lines {
			found = found || line == want
		}
		if !found {
			t.Errorf("no line %s in\n%s", want, w.String())
		}
	}
	if len(lines) != 18+3 {
		t.Errorf("%d lines, want 18 bounds, +Inf, the sum and the count", len(lines))
	}
}

// le includes the bound: a time that is exactly one is in its bucket, and a
// nanosecond more is not.
func TestALatencyAtABoundIsInItsBucket(t *testing.T) {
	var h iolatency.Histogram
	h.Observe(1<<16 - 1)
	h.Observe(1 << 16)
	var w Writer
	w.Latency("d_seconds", h.Snapshot())
	for _, want := range []string{
		`d_seconds_bucket{le="0.000032767"} 0`,
		`d_seconds_bucket{le="0.000065535"} 1`,
		`d_seconds_bucket{le="0.000131071"} 2`,
	} {
		if !strings.Contains(w.String(), want+"\n") {
			t.Errorf("no line %s in\n%s", want, w.String())
		}
	}
}
