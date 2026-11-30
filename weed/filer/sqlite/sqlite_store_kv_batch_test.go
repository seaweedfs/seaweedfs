//go:build (linux || darwin || windows) && sqlite

package sqlite

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
)

func TestKvBatchGetReadsTheKeysHeld(t *testing.T) {
	store := &SqliteStore{}
	if err := store.initialize(filepath.Join(t.TempDir(), "filer.db"), createTableSql, upsertQuerySql); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	ctx := context.Background()

	var keys [][]byte
	for i := 0; i < 600; i++ {
		key := []byte(fmt.Sprintf("hardlink-%08d", i))
		keys = append(keys, key)
		if i%3 == 0 {
			continue
		}
		if err := store.KvPut(ctx, key, []byte(fmt.Sprintf("value-%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.KvPut(ctx, []byte("short"), []byte("s")); err != nil {
		t.Fatal(err)
	}
	keys = append(keys, []byte("short"), []byte("short\x00"), []byte("missing"))

	values, err := store.KvBatchGet(ctx, keys)
	if err != nil {
		t.Fatal(err)
	}
	if len(values) != 402 {
		t.Fatalf("%d values, want 402", len(values))
	}
	for i := 0; i < 600; i++ {
		value, found := values[fmt.Sprintf("hardlink-%08d", i)]
		if i%3 == 0 {
			if found {
				t.Fatalf("key %d was never written but read %q", i, value)
			}
		} else if want := fmt.Sprintf("value-%d", i); string(value) != want {
			t.Fatalf("key %d: %q, want %q", i, value, want)
		}
	}
	if string(values["short"]) != "s" || string(values["short\x00"]) != "s" {
		t.Fatalf("short keys: %q %q", values["short"], values["short\x00"])
	}
}
