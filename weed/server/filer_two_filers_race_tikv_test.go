//go:build tikv

package weed_server

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/txnkv"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	filer_tikv "github.com/seaweedfs/seaweedfs/weed/filer/tikv"
)

// newMockTiKVStore is the TiKV store on the client library's in-process TiKV,
// whose optimistic transactions refuse a conflicting commit as TiKV's do.
func newMockTiKVStore(t *testing.T) filer.FilerStore {
	t.Helper()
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
	return store
}

// Two filers on one TiKV store: a rename, an unlink, a write or a link of a
// file through one filer against another through the other filer loses no
// data. No name that is left reads a chunk the filers deleted, a file renamed
// twice at once ends under one name, a write that succeeded is read under the
// file's other name, and a hard link record never counts fewer names than are
// left.
func TestTwoFilersOnTiKVLoseNoData(t *testing.T) {
	runTwoFilerRaces(t, newMockTiKVStore, true)
}

// The names of one file unlinked at once through one filer: each unlink takes
// its link off the file's record in the transaction that deletes the name, and
// the filer runs them one after the other (holdLinkRecord) instead of letting
// them meet at the commit. All succeed, and the one that deletes the last name
// deletes the record and the chunk.
func TestUnlinksOfAllNamesOfAFileThroughOneFilerOnTiKV(t *testing.T) {
	swapNotificationQueue(t, &captureQueue{})
	h := newRacingFilers(t, newMockTiKVStore(t))
	r := h.newRound(&filerRace{name: "unlink-all", linked: true})
	ctx := context.Background()
	names := []string{"x", "y"}
	for i := 0; i < 6; i++ {
		name := fmt.Sprintf("n%d", i)
		if err := r.link(ctx, h.a, "x", name); err != nil {
			t.Fatalf("link x to %s: %v", name, err)
		}
		names = append(names, name)
	}

	errs := make([]error, len(names))
	var wg sync.WaitGroup
	for i, name := range names {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = r.unlink(ctx, h.a, name)
		}()
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Errorf("unlink %s: %v", names[i], err)
		}
	}
	h.drainDeletions()
	if !h.deleted[r.c1] {
		t.Errorf("the file's chunk %s was not deleted with its last name: deleted %v", r.c1, h.deleted)
	}
	if _, err := h.a.filer.Store.KvGet(ctx, r.linkId); !errors.Is(err, filer.ErrKvNotFound) {
		t.Errorf("link record after the last name was deleted: %v, want it gone", err)
	}
}

// A transaction of TiKV does not see what another filer commits after it began.
func TestCreateDuringARenameThroughAnotherFilerOnTiKV(t *testing.T) {
	testCreateDuringARenameThroughAnotherFiler(t, newMockTiKVStore, false)
}
