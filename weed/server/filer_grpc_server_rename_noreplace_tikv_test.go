//go:build tikv

package weed_server

import (
	"testing"

	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/txnkv"

	filer_tikv "github.com/seaweedfs/seaweedfs/weed/filer/tikv"
)

// On TiKV the store decides between two filers' renames onto one name: its
// transactions are optimistic, both write the target, and the later commit
// meets a write conflict, so that rename runs again and finds the target. The
// filers run on the TiKV store over an in-process TiKV.
func TestNoReplaceRenamesThroughTwoFilersOnTikv(t *testing.T) {
	for _, rpc := range noReplaceRenames {
		for _, withCreates := range []bool{false, true} {
			name := rpc.name
			if withCreates {
				name += " against exclusive creates"
			}
			t.Run(name, func(t *testing.T) {
				client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
				if err != nil {
					t.Fatalf("mock tikv: %v", err)
				}
				testutils.BootstrapWithSingleStore(cluster)
				kvStore, err := tikv.NewTestTiKVStore(client, pdClient, nil, nil, 0)
				if err != nil {
					t.Fatalf("mock tikv store: %v", err)
				}
				store := filer_tikv.NewStoreForTesting(&txnkv.Client{KVStore: kvStore})
				t.Cleanup(store.Shutdown)
				c, _ := twoFilersSharing(t, store)

				checkNoReplaceRenamesLetOneThrough(t, c, store, 10, rpc, withCreates)
			})
		}
	}
}
