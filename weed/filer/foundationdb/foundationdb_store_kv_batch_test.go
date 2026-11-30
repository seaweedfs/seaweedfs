//go:build foundationdb

package foundationdb

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"
)

func TestKvBatchGetReadsTheKeysHeld(t *testing.T) {
	clusterFile := getTestClusterFile()
	if _, err := os.Stat(clusterFile); os.IsNotExist(err) {
		t.Skip("FoundationDB cluster file not found, skipping")
	}
	store := &FoundationDBStore{}
	if err := store.initialize(clusterFile, 740); err != nil {
		t.Skipf("Failed to initialize FoundationDB store: %v", err)
	}
	defer store.Shutdown()
	ctx := context.Background()

	prefix := fmt.Sprintf("kvbatch-%d-", time.Now().UnixNano())
	var keys [][]byte
	for i := 0; i < 50; i++ {
		key := []byte(fmt.Sprintf("%s%02d", prefix, i))
		keys = append(keys, key)
		if i%3 != 0 {
			if err := store.KvPut(ctx, key, []byte(fmt.Sprintf("value-%d", i))); err != nil {
				t.Fatal(err)
			}
		}
	}
	check := func(values map[string][]byte, rewritten string) {
		t.Helper()
		for i := 0; i < 50; i++ {
			value, found := values[fmt.Sprintf("%s%02d", prefix, i)]
			want := fmt.Sprintf("value-%d", i)
			if i == 1 && rewritten != "" {
				want = rewritten
			}
			if i%3 == 0 {
				if found {
					t.Fatalf("key %d was never written but read %q", i, value)
				}
			} else if string(value) != want {
				t.Fatalf("key %d: %q, want %q", i, value, want)
			}
		}
	}

	values, err := store.KvBatchGet(ctx, keys)
	if err != nil {
		t.Fatal(err)
	}
	check(values, "")

	txCtx, err := store.BeginTransaction(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer store.RollbackTransaction(txCtx)
	if err := store.KvPut(txCtx, keys[1], []byte("in transaction")); err != nil {
		t.Fatal(err)
	}
	if values, err = store.KvBatchGet(txCtx, keys); err != nil {
		t.Fatal(err)
	}
	check(values, "in transaction")
}
