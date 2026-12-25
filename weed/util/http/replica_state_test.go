package http

import (
	"strings"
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
		"behind;wait=1000000000":           replicaBehindMax,
		"behind;wait=1e9":                  0,
		"behind;wait=" + strings.Repeat("9", 400):        replicaBehindMax,
		"behind;wait=+Inf":                               0,
		"behind;wait=0x10":                               0,
		`failed;node="10.0.0.1:8080"`:                    0,
		`failed;node="10.0.0.1:8080", behind;wait=2.350`: 2350 * time.Millisecond,
		`behind;wait=2.350,failed;node="10.0.0.1:8080"`:  2350 * time.Millisecond,
		`failed;node="a,behind;wait=9"`:                  0,
		`failed;node="a\",behind;wait=9"`:                0,
		`behind;why="a;wait=9";wait=3`:                   3 * time.Second,
		`failed;node="unterminated, behind;wait=9`:       0,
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
