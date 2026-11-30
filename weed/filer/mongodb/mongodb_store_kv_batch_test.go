package mongodb

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"testing"
	"time"
)

func TestKvBatchGetReadsTheKeysHeld(t *testing.T) {
	uri := os.Getenv("MONGODB_URI")
	if uri == "" {
		t.Skip("set MONGODB_URI to a MongoDB server to run")
	}
	store := &MongodbStore{database: "seaweedfs_test", collectionName: fmt.Sprintf("kvbatch%d", time.Now().UnixNano())}
	if err := store.connection(uri, 4, false, "", "", "", "", "", false); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	defer store.connect.Database(store.database).Collection(store.collectionName).Drop(ctx)

	var keys [][]byte
	want := map[string][]byte{}
	for i := 0; i < 50; i++ {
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
