package storage

import (
	"math"
	"testing"
)

// With COWSpillUnlimited (a named volume) the configured ceiling (default
// 1 GiB) is dropped and the copy window has no ceiling at all: the check at
// each growth alone decides room. The sampled free/2 - 1 GiB (at least 0)
// is staging's target only, never a cause; no probe: no target either.
func TestCOWSpillUnlimited_IsTheProbeAlone(t *testing.T) {
	var free int64
	l := &chunkLayerImpl{cfg: ChunkLayerConfig{COWSpillLimit: defaultCOWSpillLimit, COWSpillUnlimited: true,
		COWSpillFree: func() (int64, error) { return free, nil }}}
	for _, c := range []struct{ free, stage int64 }{
		{10 << 30, 4 << 30},   // above the 1 GiB default: the probe alone
		{100 << 30, 49 << 30}, // no ceiling
		{2 << 30, 0},          // within the reserve: no staging target, still no window ceiling
		{3 << 30, 512 << 20},  // 1.5 GiB - 1 GiB
	} {
		free = c.free
		if got := l.cowSpillLimit(); got.bytes != c.stage || got.window != math.MaxInt64 || got.cause != nil {
			t.Fatalf("free %d: %+v; want staging target %d, window ceiling none, no cause", c.free, got, c.stage)
		}
	}
	l.cfg.COWSpillFree = nil
	if got := l.cowSpillLimit(); got.bytes != math.MaxInt64 || got.window != math.MaxInt64 || got.cause != nil {
		t.Fatalf("no probe: cap %+v; want none (MaxInt64)", got)
	}
	l.cfg.COWSpillUnlimited = false
	if got := l.cowSpillLimit(); got.bytes != defaultCOWSpillLimit || got.window != defaultCOWSpillLimit {
		t.Fatalf("not unlimited, no probe: cap %+v; want the configured 1 GiB", got)
	}
}
