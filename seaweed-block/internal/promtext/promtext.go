// Package promtext writes metrics in the text format of Prometheus (0.0.4).
package promtext

import (
	"bytes"
	"strconv"
	"strings"

	"github.com/seaweedfs/seaweed-block/core/iolatency"
)

// ContentType is the media type of the text a Writer collects.
const ContentType = "text/plain; version=0.0.4; charset=utf-8"

// The types of a metric.
const (
	Counter   = "counter"
	Gauge     = "gauge"
	Histogram = "histogram"
)

// Writer collects the text of one scrape.
type Writer struct{ bytes.Buffer }

// Metric starts a metric: every line of name follows it.
func (w *Writer) Metric(name, kind, help string) {
	w.WriteString("# HELP " + name + " " + help + "\n# TYPE " + name + " " + kind + "\n")
}

var labelValue = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

// Value writes one line of a metric. labels are pairs of a name and a value.
func (w *Writer) Value(name string, value float64, labels ...string) {
	w.WriteString(name)
	for i := 0; i+1 < len(labels); i += 2 {
		if i == 0 {
			w.WriteByte('{')
		} else {
			w.WriteByte(',')
		}
		w.WriteString(labels[i] + `="` + labelValue.Replace(labels[i+1]) + `"`)
	}
	if len(labels) > 1 {
		w.WriteByte('}')
	}
	w.WriteString(" " + strconv.FormatFloat(value, 'f', -1, 64) + "\n")
}

// Flag writes 1 for true and 0 for false.
func (w *Writer) Flag(name string, on bool, labels ...string) {
	v := 0.0
	if on {
		v = 1
	}
	w.Value(name, v, labels...)
}

// The bounds that Latency reports are from 33 µs to 4.3 s, each the longest time
// that Observe puts in its bucket: a nanosecond less than a power of two. What is faster or slower than all of them is in the first or
// only in the last bucket.
const firstBound, lastBound = 15, 32

// Latency writes the lines of a histogram in seconds.
func (w *Writer) Latency(name string, d iolatency.Distribution, labels ...string) {
	bucket := append(append(make([]string, 0, len(labels)+2), labels...), "le", "")
	le := &bucket[len(bucket)-1]
	var n uint64
	for i, samples := range d.Buckets {
		n += samples
		if i >= firstBound && i <= lastBound {
			*le = strconv.FormatFloat(float64(uint64(1)<<i-1)/1e9, 'f', -1, 64)
			w.Value(name+"_bucket", float64(n), bucket...)
		}
	}
	*le = "+Inf"
	w.Value(name+"_bucket", float64(n), bucket...)
	w.Value(name+"_sum", float64(d.SumNanos)/1e9, labels...)
	w.Value(name+"_count", float64(n), labels...)
}
