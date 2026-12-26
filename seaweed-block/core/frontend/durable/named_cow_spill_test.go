package durable

import (
	"testing"
)

// One place decides a volume's cut side-file ceiling: a set limit holds for
// every volume; otherwise a named (born) volume has none and any other
// volume the configured value (0: the storage default).
func TestNamedCOWSpill_OnePlaceDecides(t *testing.T) {
	for _, tc := range []struct {
		cfg       ProviderConfig
		born      bool
		limit     int64
		unlimited bool
		source    string
	}{
		{ProviderConfig{}, true, 0, true, CutTimerNamedDefault},
		{ProviderConfig{}, false, 0, false, CutTimerDefault},
		{ProviderConfig{ChunkCOWSpillLimit: 1 << 30}, true, 0, true, CutTimerNamedDefault}, // the limiter's default value, not given: no ceiling for named
		{ProviderConfig{ChunkCOWSpillLimit: 1 << 30}, false, 1 << 30, false, CutTimerDefault},
		{ProviderConfig{ChunkCOWSpillLimit: 2 << 30, ChunkCOWSpillLimitSet: true}, true, 2 << 30, false, CutTimerFromFlag},
	} {
		limit, unlimited, source := (&DurableProvider{cfg: tc.cfg}).cowSpillFor(tc.born)
		if limit != tc.limit || unlimited != tc.unlimited || source != tc.source {
			t.Fatalf("cfg %+v born %t: limit %d unlimited %t from %q; want %d %t %q", tc.cfg.ChunkCOWSpillLimit, tc.born, limit, unlimited, source, tc.limit, tc.unlimited, tc.source)
		}
	}
}
