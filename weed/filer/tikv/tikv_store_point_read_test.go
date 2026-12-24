//go:build tikv

package tikv

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/tikv"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// timestampCounter counts the timestamps the store asks PD for.
type timestampCounter struct {
	oracle.Oracle
	asked atomic.Int64
}

func (c *timestampCounter) GetTimestamp(ctx context.Context, opt *oracle.Option) (uint64, error) {
	c.asked.Add(1)
	return c.Oracle.GetTimestamp(ctx, opt)
}

func TestReadsOfOneKeyAskForNoTimestamp(t *testing.T) {
	store, _ := newReadCountingStore(t)
	counter := &timestampCounter{Oracle: store.client.GetOracle()}
	store.client.SetOracle(counter)
	ctx := context.Background()
	if err := store.InsertEntry(ctx, testFile("/d/stored", 7)); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if err := store.KvPut(ctx, []byte("stored-key"), []byte("value")); err != nil {
		t.Fatalf("kv put: %v", err)
	}
	written := counter.asked.Load()
	if written == 0 {
		t.Fatal("two writes were seen to ask for no timestamp, want some")
	}

	if entry, err := store.FindEntry(ctx, "/d/stored"); err != nil || entry.FileSize != 7 {
		t.Errorf("find: %+v, %v", entry, err)
	}
	if _, err := store.FindEntry(ctx, "/d/missing"); err != filer_pb.ErrNotFound {
		t.Errorf("find missing: %v, want not found", err)
	}
	if value, err := store.KvGet(ctx, []byte("stored-key")); err != nil || string(value) != "value" {
		t.Errorf("kv get: %q, %v", value, err)
	}
	if _, err := store.KvGet(ctx, []byte("missing-key")); !errors.Is(err, filer.ErrKvNotFound) {
		t.Errorf("kv get missing: %v, want not found", err)
	}
	if asked := counter.asked.Load() - written; asked != 0 {
		t.Errorf("four reads asked for %d timestamps, want none", asked)
	}
}

// A transaction locks all its keys, commits the first and then the others. A
// read that meets a lock returns what was stored before as long as the first
// key is not committed, and what the transaction wrote from then on. It waits
// for neither.
func TestReadsOfAKeyATransactionHasLocked(t *testing.T) {
	store, _ := newReadCountingStore(t)
	ctx := context.Background()
	paths := []util.FullPath{"/d/first", "/d/second"}
	readBoth := func(when string, want uint64) {
		t.Helper()
		// the locks last for 3 s
		readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		for _, path := range paths {
			if entry, err := store.FindEntry(readCtx, path); err != nil {
				t.Errorf("find %s %s: %v", path, when, err)
			} else if entry.FileSize != want {
				t.Errorf("find %s %s: size %d, want %d", path, when, entry.FileSize, want)
			}
		}
	}

	for _, path := range paths {
		if err := store.InsertEntry(ctx, testFile(string(path), 1)); err != nil {
			t.Fatalf("insert %s: %v", path, err)
		}
	}
	txn, err := tikv.StoreProbe{KVStore: store.client.KVStore}.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	for _, path := range paths {
		value, err := testFile(string(path), 2).EncodeAttributesAndChunks()
		if err != nil {
			t.Fatalf("encode %s: %v", path, err)
		}
		if err := txn.Set(store.generateKey(path.DirAndName()), value); err != nil {
			t.Fatalf("set %s: %v", path, err)
		}
	}
	committer, err := txn.NewCommitter(0)
	if err != nil {
		t.Fatalf("committer: %v", err)
	}
	if err := committer.PrewriteAllMutations(ctx); err != nil {
		t.Fatalf("prewrite: %v", err)
	}
	readBoth("before the commit", 1)

	commitTS, err := store.client.GetOracle().GetTimestamp(ctx, &oracle.Option{TxnScope: oracle.GlobalTxnScope})
	if err != nil {
		t.Fatalf("timestamp: %v", err)
	}
	committer.SetCommitTS(commitTS)
	if err := committer.CommitMutations(ctx); err != nil {
		t.Fatalf("commit the first key: %v", err)
	}
	readBoth("after the commit of the first key", 2)
}
