package main_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
)

// filerWalkCount walks root by the filer's JSON listing (fetch answers one
// page: HTTP status and body) and counts the entries match takes. Only a
// listing counts: a page must answer 200, decode, name the listed directory
// as its Path and hold only entries below it; a page that says there is more
// must move its cursor. Anything else is an error, never an empty page, so a
// filer error answer cannot read as "no objects".
func filerWalkCount(fetch func(dir, last string) (int, []byte, error), root string, match func(fullPath string, dir bool) bool) (int, error) {
	var walk func(dir string) (int, error)
	walk = func(dir string) (int, error) {
		n, last := 0, ""
		for {
			code, body, err := fetch(dir, last)
			if err != nil {
				return 0, fmt.Errorf("filer list %s after %q: %v", dir, last, err)
			}
			if code != http.StatusOK {
				return 0, fmt.Errorf("filer list %s after %q: status %d: %.200s", dir, last, code, body)
			}
			var page struct {
				Path    *string
				Entries []struct {
					FullPath string
					Mode     uint32
				}
				ShouldDisplayLoadMore bool
				LastFileName          string
			}
			if err := json.Unmarshal(body, &page); err != nil {
				return 0, fmt.Errorf("filer list %s after %q: %v: %.200s", dir, last, err, body)
			}
			if page.Path == nil || strings.TrimSuffix(*page.Path, "/") != strings.TrimSuffix(dir, "/") {
				return 0, fmt.Errorf("filer list %s after %q: not a listing of it: %.200s", dir, last, body)
			}
			for _, e := range page.Entries {
				if !strings.HasPrefix(e.FullPath, strings.TrimSuffix(dir, "/")+"/") {
					return 0, fmt.Errorf("filer list %s: entry %q is not below it", dir, e.FullPath)
				}
				isDir := e.Mode&uint32(os.ModeDir) != 0
				if match(e.FullPath, isDir) {
					n++
				}
				if isDir {
					m, err := walk(e.FullPath)
					if err != nil {
						return 0, err
					}
					n += m
				}
			}
			if !page.ShouldDisplayLoadMore {
				return n, nil
			}
			if page.LastFileName == "" || page.LastFileName == last {
				return 0, fmt.Errorf("filer list %s: more entries but the cursor %q does not move from %q", dir, page.LastFileName, last)
			}
			last = page.LastFileName
		}
	}
	return walk(root)
}

// fakeFiler answers listings from pages[dir][last]; a status other than 200
// is sent once per (dir, last) and then the listing.
type fakeFiler struct {
	pages map[string]map[string]string
	fail  map[string]int // dir+"|"+last -> status to send first
	asks  int
}

func (f *fakeFiler) fetch(dir, last string) (int, []byte, error) {
	f.asks++
	if f.asks > 100 { // a walk that does not end reads as an error, not a hang
		return 0, nil, fmt.Errorf("fake filer: %d asks", f.asks)
	}
	if code, ok := f.fail[dir+"|"+last]; ok {
		delete(f.fail, dir+"|"+last)
		return code, []byte(`{"error":"filer: service unavailable"}`), nil
	}
	body, ok := f.pages[dir][last]
	if !ok {
		return http.StatusNotFound, nil, nil
	}
	return http.StatusOK, []byte(body), nil
}

func TestFilerWalkCountsOnlyListings(t *testing.T) {
	const root = "/c"
	file := func(p string) string { return fmt.Sprintf(`{"FullPath":%q,"Mode":420}`, p) }
	dir := func(p string) string { return fmt.Sprintf(`{"FullPath":%q,"Mode":%d}`, p, uint32(os.ModeDir)|0o755) }
	page := func(p string, more bool, last string, es ...string) string {
		return fmt.Sprintf(`{"Path":%q,"Entries":[%s],"ShouldDisplayLoadMore":%t,"LastFileName":%q}`, p, strings.Join(es, ","), more, last)
	}
	good := func() *fakeFiler {
		return &fakeFiler{pages: map[string]map[string]string{
			root:           {"": page(root, false, "", dir(root+"/pool"))},
			root + "/pool": {"": page(root+"/pool", true, "a", file(root+"/pool/a")), "a": page(root+"/pool", false, "", file(root+"/pool/b"))},
		}, fail: map[string]int{}}
	}
	all := func(string, bool) bool { return true }
	files := func(_ string, d bool) bool { return !d }
	if n, err := filerWalkCount(good().fetch, root, files); err != nil || n != 2 {
		t.Fatalf("a good paged listing: %d %v; want 2 files", n, err)
	}

	// The review's case: an error answer before the cut, then a good listing
	// after it. The error must stop the walk, not read as zero objects, so
	// the existing chunks are never counted as new.
	f := good()
	f.fail[root+"/pool|"] = http.StatusServiceUnavailable
	if n, err := filerWalkCount(f.fetch, root, files); err == nil {
		t.Fatalf("a 503 page read as a listing: %d objects", n)
	} else if !strings.Contains(err.Error(), "status 503") {
		t.Fatalf("a 503 page: %v", err)
	}
	if n, err := filerWalkCount(f.fetch, root, files); err != nil || n != 2 {
		t.Fatalf("the good listing after the error: %d %v; want 2", n, err)
	}

	for _, c := range []struct {
		name string
		edit func(f *fakeFiler)
		want string
	}{
		{"a 200 error body (no Path)", func(f *fakeFiler) { f.pages[root+"/pool"][""] = `{"error":"x"}` }, "not a listing"},
		{"a listing of another directory", func(f *fakeFiler) { f.pages[root+"/pool"][""] = page(root+"/seg", false, "", file(root+"/seg/a")) }, "not a listing"},
		{"an entry not below the directory", func(f *fakeFiler) { f.pages[root+"/pool"][""] = page(root+"/pool", false, "", file("/elsewhere/a")) }, "not below"},
		{"not JSON", func(f *fakeFiler) { f.pages[root+"/pool"][""] = `<html>` }, "invalid character"},
		{"more with no cursor", func(f *fakeFiler) { f.pages[root+"/pool"][""] = page(root+"/pool", true, "", file(root+"/pool/a")) }, "does not move"},
		{"more with a cursor that does not move", func(f *fakeFiler) { f.pages[root+"/pool"]["a"] = page(root+"/pool", true, "a", file(root+"/pool/b")) }, "does not move"},
		{"a listed directory that is gone", func(f *fakeFiler) { delete(f.pages, root+"/pool") }, "status 404"},
	} {
		f := good()
		c.edit(f)
		if n, err := filerWalkCount(f.fetch, root, all); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %d %v; want an error with %q", c.name, n, err, c.want)
		}
	}
}
