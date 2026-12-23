package http

import (
	"testing"
	"time"
)

func TestParseReplicaBehind(t *testing.T) {
	for v, want := range map[string]time.Duration{
		"":                                 0,
		"behind":                           0,
		"behind;wait":                      0,
		"behind;wait=":                     0,
		"behind;wait=soon":                 0,
		"behind;wait=-1":                   0,
		"behind;wait=0":                    0,
		"behind;wait=NaN":                  0,
		"1.500":                            0,
		"failed":                           0,
		"failed;wait=3":                    0,
		"behindhand;wait=3":                0,
		"behind;await=3":                   0,
		"behind;wait=1.500":                1500 * time.Millisecond,
		"behind; wait=1.500":               1500 * time.Millisecond,
		"behind;disk=/data1;wait=2.350":    2350 * time.Millisecond,
		"behind;wait=2.350;later;other=xx": 2350 * time.Millisecond,
		"behind;wait=119.999":              119999 * time.Millisecond,
		"behind;wait=1e9":                  replicaBehindMax,
		"behind;wait=+Inf":                 replicaBehindMax,
	} {
		if got := ParseReplicaBehind(v); got != want {
			t.Errorf("ParseReplicaBehind(%q) = %v, want %v", v, got, want)
		}
	}
}

func TestReplicaBehindRoundTrip(t *testing.T) {
	if got, want := FormatReplicaBehind(2350*time.Millisecond), "behind;wait=2.350"; got != want {
		t.Errorf("FormatReplicaBehind = %q, want %q", got, want)
	}
	for _, d := range []time.Duration{time.Millisecond, 2500 * time.Millisecond, 90 * time.Second} {
		if got := ParseReplicaBehind(FormatReplicaBehind(d)); got != d {
			t.Errorf("round trip of %v = %v", d, got)
		}
	}
}
