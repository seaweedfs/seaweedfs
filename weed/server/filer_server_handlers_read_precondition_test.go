package weed_server

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func TestCheckPreconditionsETagLists(t *testing.T) {
	entry := &filer.Entry{Attr: filer.Attr{Mtime: time.Unix(1700000000, 0), Md5: []byte{0xb1, 0x94}}}
	const etag = `"b194"`

	tests := []struct {
		header string
		values []string
		want   int
	}{
		{"If-None-Match", []string{etag}, http.StatusNotModified},
		{"If-None-Match", []string{`*`}, http.StatusNotModified},
		{"If-None-Match", []string{`W/` + etag}, http.StatusNotModified},
		{"If-None-Match", []string{`"x", ` + etag}, http.StatusNotModified},
		{"If-None-Match", []string{`"x"`, etag}, http.StatusNotModified},
		{"If-None-Match", []string{`"x"`}, http.StatusOK},
		{"If-None-Match", []string{`"b194,old"`}, http.StatusOK},
		{"If-Match", []string{etag}, http.StatusOK},
		{"If-Match", []string{`*`}, http.StatusOK},
		{"If-Match", []string{`"x", ` + etag}, http.StatusOK},
		{"If-Match", []string{`"x"`, etag}, http.StatusOK},
		{"If-Match", []string{`W/` + etag}, http.StatusPreconditionFailed},
		{"If-Match", []string{`"x"`}, http.StatusPreconditionFailed},
		{"If-Match", []string{`"b194,old"`}, http.StatusPreconditionFailed},
	}
	for _, tt := range tests {
		r := httptest.NewRequest(http.MethodGet, "/d/f.txt", nil)
		for _, v := range tt.values {
			r.Header.Add(tt.header, v)
		}
		w := httptest.NewRecorder()
		got := http.StatusOK
		if checkPreconditions(w, r, entry) {
			got = w.Code
		}
		if got != tt.want {
			t.Errorf("%s: %q -> %d, want %d", tt.header, tt.values, got, tt.want)
		}
	}
}

func TestCheckPreconditionsPresentButEmptyHeaders(t *testing.T) {
	entry := &filer.Entry{Attr: filer.Attr{Mtime: time.Unix(1700000000, 0), Md5: []byte{0xb1, 0x94}}}
	before := time.Unix(1700000000-60, 0).UTC().Format(http.TimeFormat)
	after := time.Unix(1700000000+60, 0).UTC().Format(http.TimeFormat)

	// An empty If-Match line is still an If-Match: it matches nothing, and
	// If-Unmodified-Since stays ignored.
	r := httptest.NewRequest(http.MethodGet, "/d/f.txt", nil)
	r.Header.Set("If-Match", "")
	r.Header.Set("If-Unmodified-Since", after)
	if w := httptest.NewRecorder(); !checkPreconditions(w, r, entry) || w.Code != http.StatusPreconditionFailed {
		t.Errorf("empty If-Match -> %d, want 412", w.Code)
	}

	// An empty If-None-Match line matches nothing and suppresses
	// If-Modified-Since, so the request proceeds.
	r = httptest.NewRequest(http.MethodGet, "/d/f.txt", nil)
	r.Header.Set("If-None-Match", "")
	r.Header.Set("If-Modified-Since", after)
	if checkPreconditions(httptest.NewRecorder(), r, entry) {
		t.Error("empty If-None-Match with matching If-Modified-Since -> 304, want 200")
	}

	r = httptest.NewRequest(http.MethodGet, "/d/f.txt", nil)
	r.Header.Set("If-Modified-Since", before)
	if checkPreconditions(httptest.NewRecorder(), r, entry) {
		t.Error("old If-Modified-Since alone -> 304, want 200")
	}
}

func TestCheckPreconditionsIgnoresEmptyETagListElements(t *testing.T) {
	entry := &filer.Entry{
		Attr:   filer.Attr{Mtime: time.Unix(1700000000, 0)},
		Remote: &filer_pb.RemoteEntry{RemoteSize: 1},
	}

	tests := []struct {
		header string
		values []string
		want   int
	}{
		{"If-None-Match", []string{`"x",`}, http.StatusOK},
		{"If-None-Match", []string{`"x",,"y"`}, http.StatusOK},
		{"If-None-Match", []string{`""`}, http.StatusNotModified},
		{"If-None-Match", []string{`W/""`}, http.StatusNotModified},
		{"If-Match", []string{`"x",`}, http.StatusPreconditionFailed},
		{"If-Match", []string{`""`}, http.StatusOK},
	}
	for _, tt := range tests {
		r := httptest.NewRequest(http.MethodGet, "/d/f.txt", nil)
		for _, v := range tt.values {
			r.Header.Add(tt.header, v)
		}
		w := httptest.NewRecorder()
		got := http.StatusOK
		if checkPreconditions(w, r, entry) {
			got = w.Code
		}
		if got != tt.want {
			t.Errorf("%s: %q -> %d, want %d", tt.header, tt.values, got, tt.want)
		}
	}
}

// Last-Modified has whole seconds, and a client sends back what it was told.
func TestCheckPreconditionsDateOfAnMtimeWithNanoseconds(t *testing.T) {
	entry := &filer.Entry{Attr: filer.Attr{Mtime: time.Unix(1700000000, 123456789), Md5: []byte{0xb1, 0x94}}}
	for header, want := range map[string]int{
		"If-Modified-Since":   http.StatusNotModified,
		"If-Unmodified-Since": http.StatusOK,
	} {
		r := httptest.NewRequest(http.MethodGet, "/d/f.txt", nil)
		r.Header.Set(header, entry.Mtime.UTC().Format(http.TimeFormat))
		w := httptest.NewRecorder()
		checkPreconditions(w, r, entry)
		if w.Code != want {
			t.Errorf("%s: the Last-Modified of the file -> %d, want %d", header, w.Code, want)
		}
	}
}

func TestNotModifiedHasTheCachingHeadersOfTheFile(t *testing.T) {
	entry := &filer.Entry{
		Attr:     filer.Attr{Mtime: time.Unix(1700000000, 123456789), Md5: []byte{0xb1, 0x94}},
		Extended: map[string][]byte{"Cache-Control": []byte("max-age=60"), "Expires": []byte("Thu, 01 Jan 2032 00:00:00 GMT"), "Seaweed-Color": []byte("red")},
	}
	for header, value := range map[string]string{
		"If-Modified-Since": entry.Mtime.UTC().Format(http.TimeFormat),
		"If-None-Match":     `"b194"`,
	} {
		for query, wantCacheControl := range map[string]string{"": "max-age=60", "?Response-Cache-Control=no-store": "no-store"} {
			r := httptest.NewRequest(http.MethodGet, "/d/f.txt"+query, nil)
			r.Header.Set(header, value)
			w := httptest.NewRecorder()
			if !checkPreconditions(w, r, entry) || w.Code != http.StatusNotModified {
				t.Fatalf("%s: got %d, want 304", header, w.Code)
			}
			if got := w.Header().Get("Cache-Control"); got != wantCacheControl {
				t.Errorf("%s%s: Cache-Control %q, want %q", header, query, got, wantCacheControl)
			}
			if got := w.Header().Get("Expires"); got != string(entry.Extended["Expires"]) {
				t.Errorf("%s%s: Expires %q", header, query, got)
			}
			if got := w.Header().Get("Seaweed-Color"); got != "" {
				t.Errorf("%s%s: a 304 has Seaweed-Color %q", header, query, got)
			}
		}
	}

	r := httptest.NewRequest(http.MethodGet, "/d/f.txt", nil)
	r.Header.Set("If-Match", `"other"`)
	w := httptest.NewRecorder()
	if checkPreconditions(w, r, entry); w.Code != http.StatusPreconditionFailed || w.Header().Get("Cache-Control") != "" {
		t.Errorf("If-Match: got %d with Cache-Control %q, want 412 without one", w.Code, w.Header().Get("Cache-Control"))
	}
}
