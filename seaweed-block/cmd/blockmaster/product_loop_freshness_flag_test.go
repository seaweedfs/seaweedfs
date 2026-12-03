package main

import (
	"strings"
	"testing"
)

// blockmaster refuses a product-loop interval of more than half the
// freshness window (every tick would read as the master's own pause, and a
// dead primary would never be replaced), typed, before it starts. Half the
// window exactly, the shipped interval and a disabled loop start.
func TestBlockmasterRefusesALoopIntervalAboveHalfTheFreshnessWindow(t *testing.T) {
	refused := []string{"--lifecycle-product-loop-interval=20s", "--freshness-window=30s"}
	_, err := parseFlags(append([]string{"--authority-store", t.TempDir()}, refused...))
	if err == nil || !strings.Contains(err.Error(), "--lifecycle-product-loop-interval 20s is more than half of --freshness-window 30s") {
		t.Fatalf("interval 20 s with window 30 s: %v; want the refusal naming both", err)
	}
	for _, ok := range [][]string{
		{"--lifecycle-product-loop-interval=15s", "--freshness-window=30s"}, // half exactly
		{"--lifecycle-product-loop-interval=100ms"},                         // the shipped interval, default window
		{}, // the loop off (default)
		{"--lifecycle-product-loop-interval=30s", "--freshness-window=60s"},
	} {
		if _, err := parseFlags(append([]string{"--authority-store", t.TempDir()}, ok...)); err != nil {
			t.Fatalf("%v: %v; want accepted", ok, err)
		}
	}
}
