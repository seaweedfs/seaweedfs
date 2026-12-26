package main

import (
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// A NAMED VOLUME HAS THE CUT TIMER
// ON BY DEFAULT, AT 5 MINUTES. THE DEFAULT IS THE PROVIDER's (cutTimerFor,
// one place); the process hands it what the operator gave and whether it was
// given, nothing else. THE EFFECTIVE STATUS says which: with no
// --chunk-capture-interval a named volume's status is 5 minutes from
// "named-default"; with an explicit 0 it is 0 from "flag" (off, by the
// operator's own word); with a value, that value from "flag".
func TestANamedVolumesCutTimerIsTheProvidersDefaultUnlessTheFlagIsGiven(t *testing.T) {
	for name, c := range map[string]struct {
		extra  []string
		given  bool
		flag   time.Duration
		timer  time.Duration
		source string
	}{
		"no flag":       {nil, false, 0, 5 * time.Minute, durable.CutTimerNamedDefault},
		"an explicit 0": {[]string{"--chunk-capture-interval=0"}, true, 0, 0, durable.CutTimerFromFlag},
		"a value":       {[]string{"--chunk-capture-interval=10m"}, true, 10 * time.Minute, 10 * time.Minute, durable.CutTimerFromFlag},
	} {
		f, err := parseFlags(namedArgs(t, c.extra...))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if f.chunk.captureInterval != c.flag || f.chunk.captureIntervalSet != c.given {
			t.Errorf("%s: the process hands the provider interval %s, given %t; want %s, %t (the default is not the process's to set)", name, f.chunk.captureInterval, f.chunk.captureIntervalSet, c.flag, c.given)
		}
		// The two fields as the run function hands them to the provider.
		tb := newStopTableWith(t, func(cfg *durable.ProviderConfig) {
			cfg.ChunkCaptureInterval, cfg.ChunkCaptureIntervalSet = f.chunk.captureInterval, f.chunk.captureIntervalSet
		})
		var cs *durable.ChunkStatus
		for _, st := range tb.p.DurableStatuses() {
			if st.VolumeID == "n1" {
				cs = st.Chunk
			}
		}
		if cs == nil || cs.CutTimerNs != int64(c.timer) || cs.CutTimerSource != c.source {
			t.Errorf("%s: the named volume's status: %+v; want the cut timer %s from %q", name, cs, c.timer, c.source)
		}
	}
}
