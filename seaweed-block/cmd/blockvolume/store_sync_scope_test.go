package main

import "testing"

// The scope of the store sync requirement: the named holder's store client requires the
// store's sync; a legacy volume's does not (its cuts upload as before, under
// any rule).
func TestStoreSyncIsRequiredForTheNamedHolderOnly(t *testing.T) {
	c := chunkFlags{filer: "127.0.0.1:1", path: defaultChunkPath, collection: "swblock", replication: "000"}
	if got := storeConfigFor(c, true); !got.RequireStoreSync || got.AssignPath != defaultChunkPath {
		t.Fatalf("the named holder's store client: require %t, assign path %q; want required under %q", got.RequireStoreSync, got.AssignPath, defaultChunkPath)
	}
	if got := storeConfigFor(c, false); got.RequireStoreSync {
		t.Fatal("a legacy volume's store client requires the store's sync; want it unchanged")
	}
}
