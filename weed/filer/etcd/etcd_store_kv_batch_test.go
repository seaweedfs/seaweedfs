package etcd

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"
)

func TestKvBatchGetReadsTheKeysHeld(t *testing.T) {
	addr := os.Getenv("ETCD_ADDR")
	if addr == "" {
		t.Skip("set ETCD_ADDR to an etcd server to run")
	}
	store := &EtcdStore{etcdKeyPrefix: fmt.Sprintf("kvbatch%d/", time.Now().UnixNano()), timeout: 3 * time.Second}
	if err := store.initialize(addr, "", "", 3*time.Second, nil); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	ctx := context.Background()

	var keys [][]byte
	for i := 0; i < 300; i++ {
		key := []byte(fmt.Sprintf("hardlink-%04d", i))
		keys = append(keys, key)
		if i%3 != 0 {
			if err := store.KvPut(ctx, key, []byte(fmt.Sprintf("value-%d", i))); err != nil {
				t.Fatal(err)
			}
		}
	}
	values, err := store.KvBatchGet(ctx, keys)
	if err != nil {
		t.Fatal(err)
	}
	if len(values) != 200 {
		t.Fatalf("%d values, want 200", len(values))
	}
	for i := 0; i < 300; i++ {
		value, found := values[fmt.Sprintf("hardlink-%04d", i)]
		if i%3 == 0 {
			if found {
				t.Fatalf("key %d was never written but read %q", i, value)
			}
		} else if want := fmt.Sprintf("value-%d", i); string(value) != want {
			t.Fatalf("key %d: %q, want %q", i, value, want)
		}
	}

	rev, err := store.client.Get(ctx, store.etcdKeyPrefix+"hardlink-0001")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.KvPut(ctx, keys[1], []byte("newer")); err != nil {
		t.Fatal(err)
	}
	values, err = store.KvBatchGet(context.WithValue(ctx, scanRevisionKey{}, rev.Header.Revision), keys[1:3])
	if err != nil {
		t.Fatal(err)
	}
	if string(values["hardlink-0001"]) != "value-1" {
		t.Fatalf("read %q at the scan revision, want value-1", values["hardlink-0001"])
	}
}
