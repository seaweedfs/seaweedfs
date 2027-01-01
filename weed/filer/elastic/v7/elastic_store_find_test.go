//go:build elastic

package elastic

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	elastic "github.com/olivere/elastic/v7"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// storeAnswering returns a store whose cluster answers every request with
// status and body.
func storeAnswering(t *testing.T, status int, body string) *ElasticStore {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		fmt.Fprint(w, body)
	}))
	t.Cleanup(server.Close)
	client, err := elastic.NewClient(elastic.SetURL(server.URL), elastic.SetSniff(false), elastic.SetHealthcheck(false))
	if err != nil {
		t.Fatal(err)
	}
	return &ElasticStore{client: client}
}

func TestFindEntryReportsAFailedReadAsAnError(t *testing.T) {
	store := storeAnswering(t, http.StatusServiceUnavailable, `{"error":{"type":"cluster_block_exception","reason":"blocked"},"status":503}`)

	_, err := store.FindEntry(context.Background(), util.FullPath("/buckets/b/kept.bin"))
	if err == nil {
		t.Fatal("find succeeded although the cluster failed the read")
	}
	if errors.Is(err, filer_pb.ErrNotFound) {
		t.Fatalf("a failed read was reported as a missing entry: %v", err)
	}
}

func TestFindEntryReportsAMissingEntryAsNotFound(t *testing.T) {
	for name, body := range map[string]string{
		"missing document": `{"_index":".seaweedfs_buckets","_type":"_doc","_id":"x","found":false}`,
		"missing index":    `{"error":{"type":"index_not_found_exception","reason":"no such index"},"status":404}`,
	} {
		t.Run(name, func(t *testing.T) {
			store := storeAnswering(t, http.StatusNotFound, body)

			_, err := store.FindEntry(context.Background(), util.FullPath("/buckets/b/gone.bin"))
			if !errors.Is(err, filer_pb.ErrNotFound) {
				t.Fatalf("find = %v, want filer_pb.ErrNotFound", err)
			}
		})
	}
}

func TestListingMakesNoIndex(t *testing.T) {
	var asked []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked = append(asked, r.Method+" "+r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, `{"error":{"type":"index_not_found_exception","reason":"no such index"},"status":404}`)
	}))
	t.Cleanup(server.Close)
	client, err := elastic.NewClient(elastic.SetURL(server.URL), elastic.SetSniff(false), elastic.SetHealthcheck(false))
	if err != nil {
		t.Fatal(err)
	}
	store := &ElasticStore{client: client}

	if _, err := store.ListDirectoryEntries(context.Background(), "/unknown", "", false, 10, func(*filer.Entry) (bool, error) {
		t.Error("listed an entry")
		return false, nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(asked) != 1 || asked[0] != "POST /.seaweedfs_unknown/_refresh" {
		t.Fatalf("the listing asked for %v", asked)
	}
}

func TestKvGetReportsAValueItCannotDecodeAsAnError(t *testing.T) {
	store := storeAnswering(t, http.StatusOK, `{"_index":".seaweedfs_kv_entries","_type":"_doc","_id":"k","found":true,"_source":"not an object"}`)

	_, err := store.KvGet(context.Background(), []byte("k"))
	if err == nil {
		t.Fatal("KvGet succeeded on a value it cannot decode")
	}
	if errors.Is(err, filer.ErrKvNotFound) {
		t.Fatalf("a value that cannot be decoded was reported as missing: %v", err)
	}
}

func TestDeleteEntryKeepsATopLevelDirectoryItCannotRead(t *testing.T) {
	deleted := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodDelete {
			deleted = true
			fmt.Fprint(w, `{"result":"deleted"}`)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprint(w, `{"error":{"type":"cluster_block_exception","reason":"blocked"},"status":503}`)
	}))
	t.Cleanup(server.Close)
	client, err := elastic.NewClient(elastic.SetURL(server.URL), elastic.SetSniff(false), elastic.SetHealthcheck(false))
	if err != nil {
		t.Fatal(err)
	}
	store := &ElasticStore{client: client}

	if err := store.DeleteEntry(context.Background(), util.FullPath("/topdir")); err == nil {
		t.Fatal("delete succeeded although the directory could not be read")
	}
	if deleted {
		t.Fatal("the entry was deleted without its index")
	}
}
