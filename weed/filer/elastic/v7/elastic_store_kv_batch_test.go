//go:build elastic

package elastic

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"testing"

	elastic "github.com/olivere/elastic/v7"
)

func TestKvBatchGetReadsWhatKvGetReads(t *testing.T) {
	url := os.Getenv("ELASTIC_URL")
	if url == "" {
		t.Skip("set ELASTIC_URL to an Elasticsearch server to run")
	}
	store := &ElasticStore{}
	if err := store.initialize([]elastic.ClientOptionFunc{elastic.SetURL(url), elastic.SetSniff(false)}); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	keys := [][]byte{[]byte("plain-key")}
	for i := 0; i < 20; i++ {
		key := make([]byte, 17)
		rand.Read(key)
		keys = append(keys, key)
	}
	for i, key := range keys {
		if i%3 != 2 {
			if err := store.KvPut(ctx, key, []byte(fmt.Sprintf("value-%d", i))); err != nil {
				t.Fatal(err)
			}
		}
	}
	values, err := store.KvBatchGet(ctx, keys)
	if err != nil {
		t.Fatal(err)
	}
	for i, key := range keys {
		value, kvErr := store.KvGet(ctx, key)
		if got, found := values[string(key)]; string(got) != string(value) || found != (kvErr == nil) {
			t.Fatalf("key %d: batch read %q (found %v), KvGet read %q (%v)", i, got, found, value, kvErr)
		}
	}
	if string(values["plain-key"]) != "value-0" {
		t.Fatalf("plain-key: %q", values["plain-key"])
	}
}
