package redis2

import (
	"context"
	"fmt"
	"testing"
)

func TestKvBatchGetReadsTheKeysHeld(t *testing.T) {
	store, dir := newTestStore(t, "kvbatch:")
	ctx := context.Background()
	held := []byte(string(dir) + "/held")
	missing := []byte(string(dir) + "/missing")
	t.Cleanup(func() { _ = store.KvDelete(ctx, held) })
	if err := store.KvPut(ctx, held, []byte("value")); err != nil {
		t.Fatal(err)
	}

	values, err := store.KvBatchGet(ctx, [][]byte{held, missing, held})
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprintf("%q", values); got != fmt.Sprintf("%q", map[string][]byte{string(held): []byte("value")}) {
		t.Fatalf("values = %s", got)
	}
}
