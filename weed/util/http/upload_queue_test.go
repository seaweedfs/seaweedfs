package http

import (
	"testing"
	"time"
)

func TestParseUploadQueueExcess(t *testing.T) {
	for v, want := range map[string]time.Duration{
		"":         0,
		"soon":     0,
		"-1":       0,
		"0":        0,
		"NaN":      0,
		"1.500":    1500 * time.Millisecond,
		"119.999":  119999 * time.Millisecond,
		"1e9":      uploadQueueExcessMax,
		"+Inf":     uploadQueueExcessMax,
		"6.000000": 6 * time.Second,
	} {
		if got := ParseUploadQueueExcess(v); got != want {
			t.Errorf("ParseUploadQueueExcess(%q) = %v, want %v", v, got, want)
		}
	}
}

func TestUploadQueueExcessRoundTrip(t *testing.T) {
	for _, d := range []time.Duration{time.Millisecond, 2500 * time.Millisecond, 90 * time.Second} {
		if got := ParseUploadQueueExcess(FormatUploadQueueExcess(d)); got != d {
			t.Errorf("round trip of %v = %v", d, got)
		}
	}
}
