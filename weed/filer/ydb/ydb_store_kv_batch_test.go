//go:build ydb

package ydb

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"testing"
)

func TestKvBatchGetReadsTheKeysHeld(t *testing.T) {
	dsn := os.Getenv("YDB_DSN")
	if dsn == "" {
		t.Skip("set YDB_DSN to a YDB database to run, e.g. grpc://localhost:2136/?database=local")
	}
	store := &YdbStore{}
	if err := store.initialize("/buckets", dsn, "seaweedfs", true, 10, 50, true, 200, true, 5, 1000, 2000); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	ctx := context.Background()

	var keys [][]byte
	want := map[string][]byte{}
	for i := 0; i < 300; i++ {
		key := make([]byte, 17)
		rand.Read(key)
		keys = append(keys, key)
		if i%3 != 0 {
			want[string(key)] = []byte(fmt.Sprintf("value-%d", i))
			if err := store.KvPut(ctx, key, want[string(key)]); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := store.KvPut(ctx, []byte("short"), []byte("s")); err != nil {
		t.Fatal(err)
	}
	want["short"] = []byte("s")
	want["short\x00"] = []byte("s")
	keys = append(keys, []byte("short"), []byte("short\x00"))

	values, err := store.KvBatchGet(ctx, keys)
	if err != nil {
		t.Fatal(err)
	}
	if len(values) != len(want) {
		t.Fatalf("%d values, want %d", len(values), len(want))
	}
	for key, value := range want {
		if string(values[key]) != string(value) {
			t.Fatalf("key %x: %q, want %q", key, values[key], value)
		}
	}
}
