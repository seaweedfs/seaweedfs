//go:build tarantool

package tarantool

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"
)

func TestKvBatchGetReadsTheKeysHeld(t *testing.T) {
	if os.Getenv("RUN_TARANTOOL_TESTS") != "1" {
		t.Skip("Tarantool tests are disabled. Set RUN_TARANTOOL_TESTS=1 to enable.")
	}
	store := &TarantoolStore{}
	if err := store.initialize([]string{"127.0.0.1:3303"}, "client", "client", 5*time.Second); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	ctx := context.Background()

	prefix := fmt.Sprintf("kvbatch-%d-", time.Now().UnixNano())
	var keys [][]byte
	for i := 0; i < 30; i++ {
		key := []byte(fmt.Sprintf("%s%02d", prefix, i))
		keys = append(keys, key)
		if i%3 != 0 {
			if err := store.KvPut(ctx, key, []byte(fmt.Sprintf("value-%d", i))); err != nil {
				t.Fatal(err)
			}
			defer store.KvDelete(ctx, key)
		}
	}
	values, err := store.KvBatchGet(ctx, keys)
	if err != nil {
		t.Fatal(err)
	}
	if len(values) != 20 {
		t.Fatalf("%d values, want 20", len(values))
	}
	for i := 0; i < 30; i++ {
		value, found := values[fmt.Sprintf("%s%02d", prefix, i)]
		if i%3 == 0 {
			if found {
				t.Fatalf("key %d was never written but read %q", i, value)
			}
		} else if want := fmt.Sprintf("value-%d", i); string(value) != want {
			t.Fatalf("key %d: %q, want %q", i, value, want)
		}
	}
}
