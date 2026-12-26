//go:build freshmark

package main

import (
	"log"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// applyBuildTagHold: in a freshmark build (test-only, never released), the
// provider writes the power-loss harness's mark at the point
// SWBLOCK_FRESHMARK_AT names (see core/frontend/durable/hold_freshmark.go).
func applyBuildTagHold(dp *durable.DurableProvider) {
	log.Printf("blockvolume: TEST-ONLY build (freshmark)")
	dp.MarkBeforeFreshRetireForTest()
}
