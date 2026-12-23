//go:build chunkstore_integration

package chunkstore

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/weedtest"
)

// startSharedStoreWeed starts a cluster whose filers, one per element of
// groups in the filer group it names, keep their entries in one TiKV store,
// under a key prefix of this cluster's own. CHUNKSTORE_TIKV_PD is that TiKV's
// PD address (without it the test skips), and CHUNKSTORE_WEED has to be a weed
// built with -tags tikv.
func startSharedStoreWeed(t *testing.T, groups ...string) *weedCluster {
	t.Helper()
	pd := os.Getenv("CHUNKSTORE_TIKV_PD")
	if pd == "" {
		t.Skip("CHUNKSTORE_TIKV_PD not set")
	}
	return startWeedOptions(t, "", weedtest.Options{SizeMB: 256, Max: 32, Filers: groups,
		FilerStore: fmt.Sprintf("[tikv]\nenabled = true\npdaddrs = %q\nkeyPrefix = \"swt%016x\"\n", pd, rand.Uint64())})
}

// Three filers of one group on one store stand in for one filer. The start
// check passes for each of them, and the filer contract holds when every call
// goes to another filer than the call before it: what one filer wrote, or
// applied after its caller gave up, is what the next one reads, lists and
// checks a condition against.
func TestIntegration_SeveralFilersOnOneStoreKeepTheContract(t *testing.T) {
	c := startSharedStoreWeed(t, "", "", "")
	for _, filer := range c.FilerGRPCs {
		cl := clientOf(t, filer, "")
		allListed(t, cl, len(c.FilerGRPCs))
		if err := cl.CheckSingleFiler(context.Background()); err != nil {
			t.Fatalf("the start check at %s: %v", filer, err)
		}
	}
	proxy := startDeadlineProxy(t, c.FilerGRPCs...)
	cl := clientOf(t, proxy.addr, "/swblock/vols/contract")
	runContractSuite(t, func(*testing.T) contractTarget {
		return contractTarget{name: "weed", filer: cl, cond: cl, blobs: cl, applyAfterDeadline: proxy.arm, appliedAt: proxy.lastApplied}
	})
}

// Writers of one entry on three filers have one winner as they do on one filer:
// in one group, whose filers hand a conditional write to the one that owns the
// entry, and in a group each, where no filer knows of another and the store
// alone decides.
func TestIntegration_ConcurrentConditionalWritesOnSeveralFilersOneWinner(t *testing.T) {
	t.Run("one group", func(t *testing.T) {
		concurrentConditionalWritesHaveOneWinner(t, startSharedStoreWeed(t, "", "", ""))
	})
	t.Run("a group each", func(t *testing.T) {
		concurrentConditionalWritesHaveOneWinner(t, startSharedStoreWeed(t, "a", "b", "c"))
	})
}

// allListed waits until the filer's master lists want filers in its group (a
// filer registers some seconds after it serves).
func allListed(t *testing.T, c *SWFS, want int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cfg, err := readFilerConfiguration(ctx, c.cfg.FilerGRPC, nil)
	if err != nil {
		t.Fatal(err)
	}
	master, err := grpcAddress(cfg.GetMasters()[0])
	if err != nil {
		t.Fatal(err)
	}
	for {
		nodes, err := listFilers(ctx, master, cfg.GetFilerGroup(), nil)
		if len(slices.Compact(slices.Sorted(slices.Values(nodes)))) == want {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("master %s lists %v (%v); want %d filers", master, nodes, err, want)
		case <-time.After(500 * time.Millisecond):
		}
	}
}
