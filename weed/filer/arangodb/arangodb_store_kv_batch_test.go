package arangodb

import (
	"context"
	"crypto/rand"
	"fmt"
	"testing"
)

func TestKvBatchGetReadsTheKeysHeld(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	var keys [][]byte
	want := map[string][]byte{}
	for i := 0; i < 30; i++ {
		key := make([]byte, 16)
		rand.Read(key)
		keys = append(keys, key)
		if i%3 != 0 {
			want[string(key)] = []byte(fmt.Sprintf("value-%d", i))
			if err := store.KvPut(ctx, key, want[string(key)]); err != nil {
				t.Fatal(err)
			}
		}
	}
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
