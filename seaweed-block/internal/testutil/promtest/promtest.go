// Package promtest reads the metrics that a test scrapes.
package promtest

import (
	"bufio"
	"io"
	"strconv"
	"strings"
	"testing"
)

// Read returns the value of each series in the text of a scrape. Every line has
// to belong to the metric above it, and no metric and no series may come twice.
func Read(t testing.TB, text io.Reader) map[string]float64 {
	t.Helper()
	series, metrics, name, kind := map[string]float64{}, map[string]bool{}, "", ""
	lines := bufio.NewScanner(text)
	for lines.Scan() {
		line := lines.Text()
		if help, ok := strings.CutPrefix(line, "# HELP "); ok {
			name, _, _ = strings.Cut(help, " ")
			if metrics[name] {
				t.Errorf("metric %s comes twice", name)
			}
			metrics[name], kind = true, ""
			continue
		}
		if typ, ok := strings.CutPrefix(line, "# TYPE "+name+" "); ok {
			kind = typ
			continue
		}
		end := strings.LastIndexByte(line, ' ')
		if end < 0 {
			t.Errorf("line %q has no value", line)
			continue
		}
		id := line[:end]
		of, _, _ := strings.Cut(id, "{")
		if kind == "histogram" {
			of = strings.TrimSuffix(strings.TrimSuffix(strings.TrimSuffix(of, "_bucket"), "_sum"), "_count")
		}
		v, err := strconv.ParseFloat(line[end+1:], 64)
		if _, twice := series[id]; err != nil || of != name || kind == "" || twice {
			t.Errorf("line %q under metric %q of type %q (twice: %v): %v", line, name, kind, twice, err)
		}
		series[id] = v
	}
	if err := lines.Err(); err != nil {
		t.Error(err)
	}
	return series
}
