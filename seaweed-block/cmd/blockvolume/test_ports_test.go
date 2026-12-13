package main_test

import "github.com/seaweedfs/seaweed-block/internal/weedtest"

// The harness's ports come from internal/weedtest, which every
// process-level harness on a host shares: outside the ephemeral range,
// sliced per CI shard and claimed host-wide.

func claimHostPort(p int) bool                 { return weedtest.Claim(p) }
func releaseHostPort(p int)                    { weedtest.Release(p) }
func testPortSpan(lo, hi int) (int, int)       { return weedtest.Span(lo, hi) }
func weedPairRange(ephemeralLo int) (int, int) { return weedtest.WeedPairRange(ephemeralLo) }
func ephemeralPorts() (int, int)               { return weedtest.EphemeralRange() }
