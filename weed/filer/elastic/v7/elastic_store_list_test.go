//go:build elastic

package elastic

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	jsoniter "github.com/json-iterator/go"
	elastic "github.com/olivere/elastic/v7"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A listing asks for each page once, also one that starts with an included name
// and one with a page of documents that cannot be decoded.
func TestListingAdvancesPageByPage(t *testing.T) {
	type doc struct {
		Id     string          `json:"_id"`
		Source json.RawMessage `json:"_source"`
	}
	var docs []doc
	var want []string
	for i := 0; i < 9; i++ {
		p := util.FullPath(fmt.Sprintf("/dir/f%d", i))
		source, err := jsoniter.Marshal(&ESEntry{Entry: &filer.Entry{FullPath: p}})
		if err != nil {
			t.Fatal(err)
		}
		docs = append(docs, doc{Id: util.Md5String([]byte(p)), Source: source})
	}
	slices.SortFunc(docs, func(a, b doc) int { return strings.Compare(b.Id, a.Id) })
	for i := range docs {
		if i == 2 || i == 3 {
			docs[i].Source = json.RawMessage(`"not an object"`)
			continue
		}
		esEntry := &ESEntry{}
		if err := jsoniter.Unmarshal(docs[i].Source, esEntry); err != nil {
			t.Fatal(err)
		}
		want = append(want, esEntry.Entry.Name())
	}

	asked := map[string]bool{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/_count"):
			fmt.Fprintf(w, `{"count":%d}`, len(docs))
		case strings.HasSuffix(r.URL.Path, "/_search"):
			body, _ := io.ReadAll(r.Body)
			if asked[string(body)] {
				http.Error(w, `{"error":{"type":"asked_twice"},"status":400}`, http.StatusBadRequest)
				return
			}
			asked[string(body)] = true
			var search struct {
				After []string `json:"search_after"`
				Size  int      `json:"size"`
			}
			json.Unmarshal(body, &search)
			page := docs
			if len(search.After) > 0 {
				page = page[slices.IndexFunc(page, func(d doc) bool { return d.Id == search.After[0] })+1:]
			}
			hits, _ := json.Marshal(page[:min(len(page), search.Size)])
			fmt.Fprintf(w, `{"hits":{"hits":%s}}`, hits)
		default:
			fmt.Fprint(w, `{}`)
		}
	}))
	t.Cleanup(server.Close)
	client, err := elastic.NewClient(elastic.SetURL(server.URL), elastic.SetSniff(false), elastic.SetHealthcheck(false))
	if err != nil {
		t.Fatal(err)
	}
	store := &ElasticStore{client: client, maxPageSize: 2}

	for _, inclusive := range []bool{false, true} {
		clear(asked)
		var got []string
		if _, err := store.ListDirectoryEntries(context.Background(), "/dir", "", inclusive, math.MaxInt32, func(entry *filer.Entry) (bool, error) {
			got = append(got, entry.Name())
			return true, nil
		}); err != nil {
			t.Fatalf("inclusive %v: %v", inclusive, err)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("inclusive %v: listed %v, want %v", inclusive, got, want)
		}
	}
}

// The start name of a listing is a child of the directory, of the root as well.
func TestListingStartsAfterTheChildOfItsDirectory(t *testing.T) {
	var after string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/_search") {
			var search struct {
				After []string `json:"search_after"`
			}
			json.NewDecoder(r.Body).Decode(&search)
			after = strings.Join(search.After, ",")
			fmt.Fprint(w, `{"hits":{"hits":[]}}`)
			return
		}
		fmt.Fprint(w, `{}`)
	}))
	t.Cleanup(server.Close)
	client, err := elastic.NewClient(elastic.SetURL(server.URL), elastic.SetSniff(false), elastic.SetHealthcheck(false))
	if err != nil {
		t.Fatal(err)
	}
	store := &ElasticStore{client: client, maxPageSize: 2}

	for dir, child := range map[util.FullPath]string{"/": "/f", "/dir": "/dir/f", "/dir/": "/dir//f"} {
		if _, err := store.ListDirectoryEntries(context.Background(), dir, "f", false, 10, func(*filer.Entry) (bool, error) {
			return true, nil
		}); err != nil {
			t.Fatalf("list %q: %v", dir, err)
		}
		if want := util.Md5String([]byte(child)); after != want {
			t.Errorf("list %q continues after id %s, want %s of %q", dir, after, want, child)
		}
	}
}
