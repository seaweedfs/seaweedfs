//go:build chunkstore_integration

package chunkstore

import "testing"

// TestIntegration_FilerContract_Weed runs the filer contract suite
// (contract_suite_test.go) on a real filer: one cluster for the suite, each
// cell in its own directory, and a separate tiny store (-max 2 volumes of
// 1 MB) for the capacity cell. The weed binary is CHUNKSTORE_WEED; without it
// the suite skips. Apply-after-deadline needs a fault proxy in front of the
// filer and is not available on this target yet (the cells skip).
func TestIntegration_FilerContract_Weed(t *testing.T) {
	c := startWeed(t) // skips without CHUNKSTORE_WEED
	cl := c.client(t, "/swblock/vols/contract")
	runContractSuite(t, func(*testing.T) contractTarget {
		return contractTarget{
			name:  "weed",
			filer: cl,
			cond:  cl,
			blobs: cl,
			capped: func(t *testing.T) Blobs {
				full := startWeedSized(t, "", 1, 2)
				return full.client(t, "/swblock/vols/contract-full")
			},
		}
	})
}
